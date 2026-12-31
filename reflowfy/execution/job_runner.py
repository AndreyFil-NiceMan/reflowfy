"""Shared v2 per-job execution core.

A single source of truth for how one job's records flow from a (narrowed)
source through transformations to a resolved destination. Used by:

- ``reflowfy/worker/executor.py`` (distributed/local-dispatcher worker),
- ``reflowfy/cli/commands/test.py`` (``reflowfy test``).

Each caller owns its own concerns around this core (slice planning via
:func:`plan_slices`, sending, stats, presentation), but the fetch →
normalize → transform → resolve-destination sequence lives here so the
test/preview paths cannot drift from what the worker actually runs.
"""

import asyncio
import copy
import time
import uuid
from dataclasses import dataclass, field
from typing import (
    Any,
    Awaitable,
    Callable,
    Dict,
    Iterator,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    TypeVar,
    cast,
)

from reflowfy.core.async_utils import (
    await_user_code,
    call_hook,
    run_coroutine_sync,
    run_in_thread,
)
from reflowfy.core.authoring_checks import (
    HookResultError,
    refuse_none,
    refuse_unplannable,
    refuse_unusable,
)
from reflowfy.core.execution_context import (
    ExecutionContext,
    build_flat_runtime_params_from_metadata,
)
from reflowfy.core.exceptions import (
    RecordValidationError,
    SkipJob,
    TransformationError,
    failure_type,
    pipeline_step,
)
from reflowfy.core.literal import literal, literal_params, own_records, unmark_records
from reflowfy.core.moments import with_objects, without_objects
from reflowfy.core.pipeline_starts import PipelineStartError
from reflowfy.core.planning import PlannedJob
from reflowfy.core.runtime_params import FRAMEWORK_KEYS, PUSHED_RECORDS
from reflowfy.core.push_pipeline import PushPipeline
from reflowfy.core.record_validation import describe_invalid, find_invalid_records
from reflowfy.core.retry import retry_async
from reflowfy.core.spans import open_step
from reflowfy.core.secrets import mask_error_text, mask_url_passwords_in_text
from reflowfy.core.start_buffer import (
    ORIGIN_DEFINE_DESTINATION,
    attempt_scope,
    StartBuffer,
    collect_starts,
    current_buffer,
    origin_scope,
)
from reflowfy.core.serialization import to_json_safe
from reflowfy.destinations.fan_out import as_destination
from reflowfy.destinations.record import RecordDestination
from reflowfy.execution.transformation_runner import (
    AppliedStep,
    add_pass,
    apply_transformations_iteratively_async,
    per_record_steps,
)
from reflowfy.observability.logging import get_logger
from reflowfy.sources.base import AsyncSource, BaseSource, materialize_fetch
from reflowfy.sources.static import StaticSource
from reflowfy.sources.step_fetch import job_fetches, main_source
from reflowfy.core.record_steps import (
    StepMode,
    count_skip_reason,
    skip_log_extra,
    top_skip_reasons,
)

logger = get_logger("execution.job_runner")

_T = TypeVar("_T")

RECORD_TYPE_STEP = "record_type"
"""Name of the :class:`AppliedStep` that reports the ``record_type`` check."""

ROUTE_MODE = StepMode.ROUTE
"""``AppliedStep.mode`` of a ``@destination(per_record=True)`` choosing each record's destination.

Not a transformation: reported as a step so its time and skipped records show up
wherever a transformation's do."""


def check_record_type(pipeline: Any, records: List[Any]) -> Tuple[List[Any], AppliedStep]:
    """Check fetched ``records`` against ``pipeline.record_type``.

    Returns the records to transform and an :class:`AppliedStep` (mode
    ``"validate"``) for the check, so its duration and any skipped records are
    reported exactly like a transformation's. Invalid records fail the job
    (:class:`RecordValidationError`) unless ``on_invalid_record = "skip"``, which
    drops them with reasons such as ``invalid data.amount: missing``.
    """

    record_type = pipeline.record_type
    start = time.time()
    invalid = find_invalid_records(record_type, records)
    kept = records
    skip_reasons: Optional[Dict[str, int]] = None
    if invalid:
        message = describe_invalid(invalid, len(records), record_type)
        if getattr(pipeline, "on_invalid_record", "fail") != "skip":
            raise RecordValidationError(message, invalid, len(records))
        skip_reasons = {}
        for reason in invalid.values():
            count_skip_reason(skip_reasons, f"invalid {reason}")
        kept = [record for i, record in enumerate(records) if i not in invalid]
    step = AppliedStep(
        name=RECORD_TYPE_STEP,
        duration=time.time() - start,
        records_in=len(records),
        records_out=len(kept),
        mode=StepMode.VALIDATE,
        skip_reasons=skip_reasons,
    )
    return kept, step


def log_job_dropped(log: Any, reason: str, extra: Optional[Mapping[str, Any]] = None) -> None:
    """The ``job_dropped`` line for a job a pipeline dropped with ``SkipJob``: one
    wording for the worker and ``reflowfy test`` (each passes its own logger).
    ``extra`` is the ``SkipJob``'s own (``SkipJob("why", extra={...})``)."""
    log.info(
        "Job dropped by pipeline (%s)",
        reason,
        extra=skip_log_extra(extra, {"event": "job_dropped", "skip_reason": reason}),
    )


def log_skipped_records(log: Any, step: AppliedStep) -> None:
    """The ``records_skipped`` line for a step that dropped records, if it did.

    Reasons stay in the message: as a field their keys would be unbounded mapping
    names in the log index.
    """
    if not step.records_skipped:
        return
    log.info(
        "%s skipped %d records (%s)",
        step.name,
        step.records_skipped,
        top_skip_reasons(step.skip_reasons or {}),
        extra={
            "event": "records_skipped",
            "transformation": step.name,
            "records_skipped": step.records_skipped,
        },
    )


def log_failed_records(log: Any, step: AppliedStep) -> None:
    """A ``record_failed`` line for each record a step failed on and set aside."""
    for kept in step.kept:
        log.warning(
            "%s; the job goes on without it",
            mask_error_text(str(kept.error)),
            extra={
                "event": "record_failed",
                "transformation": step.name,
                "record_index": kept.position,
                "record_key": kept.error.culprit_key,
                "error_type": failure_type(kept.error),
            },
        )


def job(records: List[Any], **params: Any) -> PlannedJob:
    """One job carrying ``records``, plus the params that job alone should see.

    ``define_jobs`` decides what a job is; this is how it says what a job is
    *about*. The params are merged into that job's ``runtime_params``, so
    transformations and ``define_destination`` can read them — the way the
    built-in PushPipeline plan passes ``pushed_records``. Without it a
    custom plan's jobs all share the execution's params and cannot tell each
    other apart.

    Example:
        >>> def define_jobs(self, params):
        ...     for entity in params.get("records", []):
        ...         yield job(fetch_rows(entity["id"]), entity_id=entity["id"])
    """
    return PlannedJob(records, params)


def preview_runtime_params(pipeline_name: str, params: Dict[str, Any]) -> Dict[str, Any]:
    """The flat runtime_params a local run starts from: ``params`` plus the reserved keys.

    For the callers that run a pipeline outside the manager (``reflowfy test`` and
    ``reflowfy.testing``), which have no execution row to take the IDs from. Every
    reserved key a worker's job has is set (one batch, a first attempt), so a hook
    that reads one behaves the same here as on a worker.
    """
    context = ExecutionContext(
        execution_id=str(uuid.uuid4()),
        pipeline_name=pipeline_name,
        runtime_params=params,
        batch_number=1,
        total_batches=1,
    )
    return build_flat_runtime_params_from_metadata(context.to_dict())


def plan_slices(jobs: Any, runtime_params: Dict[str, Any]) -> Iterator[PlannedJob]:
    r"""Yield one :class:`PlannedJob` per job of a plan (what ``define_jobs`` returned).

    - A source is split with :meth:`BaseSource.split` (one job per narrowed source);
      a duck-typed source with no ``split`` is one job.
    - A :class:`PlannedJob` (from :func:`job` or a PushPipeline's plan) keeps its params
      on every job its source splits into; a list of records as its source is one
      job carrying them.
    - Any other iterable is the plan itself: each element is one job, a list of
      records (wrapped in a :class:`StaticSource` so it travels in the job payload),
      a source or a :class:`PlannedJob`. A generator is consumed lazily, so a
      ``define_jobs`` that ``yield``\ s plans an unbounded number of jobs in constant
      memory; the caller writes each job out as it arrives.
    """
    if isinstance(jobs, PlannedJob):
        _check_job_params(jobs, runtime_params)
        source: Any = jobs.source
        if isinstance(source, list):
            source = StaticSource(cast(List[Any], source))
        # Split with the job's own params too, as its fetch gets them: a template naming one
        # (`{{ pushed_records[0] }}`) failed as undefined, though the worker had it.
        for planned in plan_slices(source, {**runtime_params, **jobs.params}):
            yield PlannedJob(planned.source, jobs.params)
        return

    refuse_unplannable("define_jobs", jobs)
    split = getattr(jobs, "split", None)
    if split is not None:
        retry = getattr(jobs, "retry", None)
        for narrowed in split(runtime_params):
            # A slice is a new instance: it keeps the retry set on the source it came from.
            if retry is not None and getattr(narrowed, "retry", None) is None:
                narrowed.retry = retry
            yield PlannedJob(narrowed)
        return

    if not hasattr(jobs, "__iter__"):
        # Duck-typed or custom source with no split() — one job, the source itself.
        yield PlannedJob(jobs)
        return

    for item in jobs:
        if isinstance(item, (BaseSource, PlannedJob)):
            yield from plan_slices(item, runtime_params)
        elif isinstance(item, list):
            # Empty chunk = no job, consistent with StaticSource.split().
            if item:
                # ponytail: records ride in the job payload; chunks approaching
                # Kafka's 1MB limit need a custom BaseSource that re-fetches.
                yield PlannedJob(StaticSource(cast(List[Any], item)))
        else:
            raise TypeError(
                "define_jobs returned an iterable, so each element must be one job: "
                f"a list of records or a BaseSource, got {type(item).__name__}. "
                "Wrap records with chunk(records, size=N), or put them in a list "
                "of one element for a single job."
            )


def _check_job_params(planned: PlannedJob, runtime_params: Dict[str, Any]) -> None:
    """Refuse a job param the framework writes itself: the worker replaced it, unsaid.

    The execution's own value handed on (``job(rows, **{**params, "tenant": t})``) is no
    claim to set it.
    """
    taken = sorted(
        key
        for key in FRAMEWORK_KEYS & planned.params.keys()
        if key not in runtime_params or planned.params[key] != runtime_params[key]
    )
    if taken:
        raise ValueError(
            f"a job's params set {', '.join(map(repr, taken))}, which reflowfy sets on every job "
            "over that value; give the param of job(...) another name"
        )


def _set_pushed_records(pipeline: Any, records: List[Any], runtime_params: Dict[str, Any]) -> None:
    """Give a default-mode PushPipeline's hooks ``runtime_params["pushed_records"]``.

    Without ``define_source`` the job's pushed records travel once, as its data, so the
    job carries no ``pushed_records`` param; it is filled in here from what the job
    fetched — a deep copy, so it stays the job's share as pushed while transformations
    change the records. A ``define_source`` pipeline already has it; one that
    overrides ``define_jobs`` gets only what its own ``job(...)`` calls attach.
    """
    if (
        isinstance(pipeline, PushPipeline)
        # A define_jobs override plans its own jobs: their records are what it built,
        # not pushed records (it can pass pushed_records itself with job(...)).
        and cast(Any, pipeline).plans_pushed_records()
        and PUSHED_RECORDS not in runtime_params
    ):
        runtime_params[PUSHED_RECORDS] = copy.deepcopy(records)


def _as_records(raw: List[Any]) -> List[Any]:
    """JSON-safe, and marked as data: a record's value put into the query of a source a
    transformation builds must not run as a template."""
    return literal(to_json_safe(raw))


async def fetch_records(source: Any, runtime_params: Dict[str, Any]) -> List[Any]:
    """One job's records from its source, as a JSON-safe list.

    An :class:`AsyncSource` is awaited on this loop; any other source's ``fetch`` runs
    in a thread, and what it returned — a list, or a generator — is consumed there.
    Normalizing runs in a thread either way: a large slice must not stall the loop.

    A source with a ``retry`` (:class:`RetryConfig`) has its fetch — consuming what
    it returned included, since a generator fails while it is read — called again
    when it raises a retryable error.
    """
    retry = getattr(source, "retry", None)
    step = f"source:{type(source).__name__}"
    if isinstance(source, AsyncSource):

        async def fetch_async() -> List[Any]:
            fetched = await await_user_code(source.fetch_async(runtime_params))
            return materialize_fetch(fetched, source)

        raw = await retry_async(fetch_async, retry, step=step)
        return await asyncio.to_thread(_as_records, raw)

    def fetch() -> List[Any]:
        return materialize_fetch(source.fetch(runtime_params), source)

    raw = await retry_async(lambda: run_in_thread(fetch), retry, step=step)
    return await asyncio.to_thread(_as_records, raw)


def run_job_records(
    source: Any,
    pipeline: Any,
    runtime_params: Dict[str, Any],
    limit: Optional[int] = None,
) -> Tuple[List[Any], List[Any], List[AppliedStep], Any]:
    """Synchronous form of :func:`run_job_records_async`, for the local/preview callers.

    One event loop per call, so every async step of one job shares it.
    """
    return run_coroutine_sync(run_job_records_async(source, pipeline, runtime_params, limit))


def _records_asked() -> int:
    """How many start requests the job made that push records to a child run."""
    starts = current_buffer()
    asked = starts.requests if starts is not None else []
    return sum(request.records is not None for request in asked)


async def resolve_destination_async(
    pipeline: Any,
    records: List[Any],
    runtime_params: Dict[str, Any],
    *,
    sending: Optional[List[Any]] = None,
) -> Tuple[List[Any], Any, Optional[AppliedStep]]:
    """``define_destination`` for ``records``, and each record's destination chosen.

    Returns ``(records, destination, route)``: a ``@destination(per_record=True)`` (or a
    list, made a :func:`fan_out`) routes the records now, before dedup and the send (a
    skipped record must not be claimed, and dedup hashes where each goes), and ``route``
    is that step (None for any other destination); ``records`` are those still to send.
    The worker also calls it for the records a parked job has left.

    ``sending``: those of ``records`` this delivery sends (default: all). The hook sees every
    record; only these are routed, so none is routed, skipped or counted twice.
    """
    if sending is None:
        sending = records
    name = getattr(pipeline, "name", "<unknown>")
    # Starts it asks for are tagged, so the worker can drop them if it calls it again.
    with pipeline_step("define_destination", name), origin_scope(ORIGIN_DEFINE_DESTINATION):
        # A list is several destinations: fan_out(...) sends every record to each.
        produced = await call_hook(pipeline.define_destination, records, runtime_params)
        if records:  # with nothing to send, `if records: return …` is a fair hook
            refuse_none(pipeline.define_destination, produced)
        destination = as_destination(produced)
        if destination is not None:
            refuse_unusable(
                pipeline.define_destination,
                destination,
                callable(getattr(destination, "send_with_retry", None)),
                "a destination such as kafka_destination(...), or a list of them",
            )
    if not isinstance(destination, RecordDestination) or not sending:
        return sending, destination, None
    start = time.time()
    with open_step(f"route {destination.name}", records_in=len(sending)) as routing:
        routed = await destination.route(sending, runtime_params)
        routing.set(
            records_out=len(routed.records),
            records_skipped=len(sending) - len(routed.records),
            destinations=len(destination.destinations),
            concurrency=destination.reported_concurrency(),
        )
    step = AppliedStep(
        name=destination.name,
        duration=time.time() - start,
        records_in=len(sending),
        records_out=len(routed.records),
        mode=ROUTE_MODE,
        concurrency=destination.reported_concurrency(),
        skip_reasons=routed.skip_reasons or None,
    )
    return routed.records, destination, step


async def resolve_again_async(
    pipeline: Any, kept: List[Any], runtime_params: Dict[str, Any], depth: int
) -> Tuple[List[Any], Any, Optional[AppliedStep], StartBuffer]:
    """:func:`resolve_destination_async` for the records dedup left of a job, whose hook saw
    them all: what it returns, and the pipelines asked for meanwhile, apart from the job's
    own (the caller decides which of the two stay). ``depth``: the job's run's."""
    asked = StartBuffer(depth)
    with collect_starts(buffer=asked), job_fetches():
        routed, destination, route = await resolve_destination_async(
            pipeline, literal(kept), runtime_params, sending=kept
        )
    return routed, destination, route, asked


class _StepsChanged(Exception):
    """A slice ran other steps than the whole job would have, and nothing is sent yet."""


@dataclass
class JobSlices:
    """A rate-limited job transformed one slice at a time, as it is sent.

    A job its record rate limit holds back is sent over many deliveries. Transforming all
    of it first meant keeping the output somewhere until its turn came (the job row): 200
    ids that a transformation turns into 5 MB each were 1 GB in PostgreSQL. Sliced, only
    the records as fetched are kept, and each delivery transforms the ``size`` it sends.
    """

    size: int
    #: ``whole_job(destination, transformed, window)``: the job must be transformed whole
    #: after all, seeing what the records of ``window`` became.
    whole_job: Callable[[Any, List[Any], List[Any]], bool]
    #: ``can_save(records, params)``: whether the job row can hold the records as fetched.
    can_save: Callable[[List[Any], Dict[str, Any]], bool]
    active: bool = False
    #: Nothing is sent yet: a slice whose steps differ starts the job over, whole.
    can_start_over: bool = False
    #: The steps every slice must run (None: the pipeline chose to be sliced, unchecked).
    steps: Optional[List[str]] = None
    #: The records as fetched (and checked), read by position. Never handed to user code:
    #: a step may change a record in place, and the job keeps these for its later slices.
    read: Optional[Callable[[int, int], Awaitable[List[Any]]]] = None
    records: List[Any] = field(default_factory=lambda: cast(List[Any], []))
    total: int = 0
    #: Position in the records as fetched: the next slice starts here.
    taken: int = 0
    #: The runtime params before any transformation: every slice starts from these.
    params: Dict[str, Any] = field(default_factory=lambda: cast(Dict[str, Any], {}))

    async def begin(
        self, pipeline: Any, records: List[Any], runtime_params: Dict[str, Any]
    ) -> bool:
        """Slice the job if it is longer than a slice and its steps allow it."""
        choice = getattr(pipeline, "transform_per_slice", None)
        if choice is False or len(records) <= self.size:
            return False
        try:
            saved = without_objects(pipeline, runtime_params)
        except ValueError:  # the source's fetch wrote something else in a declared date
            return False
        if not await asyncio.to_thread(self.can_save, records, saved):
            return False
        if choice is not True:
            self.steps = await per_record_steps(pipeline, records, runtime_params, self.size)
            if self.steps is None:
                return False

        async def read(start: int, stop: int) -> List[Any]:
            return records[start:stop]

        self.read, self.records, self.total = read, records, len(records)
        self.params = copy.deepcopy(runtime_params)
        self.active, self.can_start_over = True, choice is not True
        return True

    def check_steps(self, applied: List[AppliedStep]) -> None:
        """A step's change to the params can bring in more steps (a batch one, or for one
        slice only): never let the job's records go through different ones."""
        ran = [step.name for step in applied]
        if self.steps is None or ran == self.steps:
            return
        if self.can_start_over:
            raise _StepsChanged
        raise TransformationError(
            transformation_name=(ran or self.steps)[-1],
            message=(
                f"this slice of the job ran {ran}, its earlier slices ran {self.steps}. Set "
                "transform_per_slice = False on the pipeline to transform the whole job first"
            ),
        )


def _copy(value: _T) -> _T:
    """A deep copy; a shallow one when a step put something in it that has none (a client)."""
    try:
        return copy.deepcopy(value)
    except Exception:
        return copy.copy(value)


async def _run_slice(
    pipeline: Any,
    slices: JobSlices,
    runtime_params: Dict[str, Any],
    applied: List[AppliedStep],
) -> Tuple[List[Any], List[Any], Any]:
    """Transform the job's next slice and resolve its destination.

    Goes on to the next slice while the transformations drop every record of one, so a
    job is not handed back with nothing sent. Returns the records taken, those to send
    and their destination (None when the job's last records were all dropped after others
    were sent); steps are added to ``applied`` as they run.
    """
    assert slices.read is not None
    first = slices.taken == 0
    before = len(applied)  # what ran before the job's steps (its record_type check)
    taken: List[Any] = []
    # The steps of the passes before this one, and this one's.
    earlier: List[AppliedStep] = []
    ran: List[AppliedStep] = []

    async def steps_on(window: List[Any], start: int) -> Tuple[List[Any], List[AppliedStep]]:
        """The steps on a copy of the job's records from ``start`` on; what they report of a
        record names its place in the job."""
        given = await asyncio.to_thread(copy.deepcopy, window)
        try:
            transformed, steps = await apply_transformations_iteratively_async(
                pipeline, given, runtime_params
            )
        except SkipJob as drop:
            drop.applied_steps = [step.moved(start) for step in drop.applied_steps]
            raise
        return transformed, [step.moved(start) for step in steps]

    async def transform(stop: int) -> Tuple[List[Any], List[Any]]:
        nonlocal earlier, ran
        assert slices.read is not None
        window = await slices.read(slices.taken, stop)
        transformed, steps = await steps_on(window, slices.taken)
        slices.check_steps(steps)
        earlier, ran = applied[before:], list(steps)
        applied[before:] = add_pass(earlier, ran)
        slices.taken += len(window)
        taken.extend(window)
        return window, await asyncio.to_thread(own_records, transformed)

    async def ask_for_the_job(
        begin: int, records: List[Any]
    ) -> Tuple[List[Any], Any, Optional[AppliedStep]]:
        """The destination when ``define_destination`` answered ``SkipJob`` for this slice
        alone ("none of these is urgent"), part of the job being sent: it is asked about every
        record, as in a job sent at once. They are transformed again for it, not kept."""
        assert slices.read is not None

        async def again(start: int, stop: int) -> List[Any]:
            assert slices.read is not None
            out, _ = await steps_on(await slices.read(start, stop), start)
            return await asyncio.to_thread(own_records, out)

        with collect_starts(starts.depth):  # what the steps ask for is asked by their slice
            head = await again(0, begin) if begin else []
            tail = await again(slices.taken, slices.total) if slices.taken < slices.total else []
        routed, destination, route = await resolve_destination_async(
            pipeline, head + records + tail, runtime_params, sending=records
        )
        # A router's own requests are for this slice's records.
        if any(r.origin == ORIGIN_DEFINE_DESTINATION for r in starts.requests):
            await destination.close()
            raise PipelineStartError(
                "define_destination dropped a slice of the job and, asked about the whole job, "
                "called start_pipeline: the run would start once per slice. Set "
                "transform_per_slice = False on the pipeline, or call it from a transformation"
            )
        return routed, destination, route

    while True:
        begin = slices.taken
        runtime_params.clear()
        runtime_params.update(copy.deepcopy(slices.params))
        window, transformed = await transform(min(slices.taken + slices.size, slices.total))
        more = slices.taken < slices.total
        if not transformed and more:
            continue
        if not transformed and not first:
            return taken, [], None
        # Its own buffer: the whole job's define_destination replaces this slice's.
        job_starts = current_buffer()
        starts = StartBuffer(job_starts.depth if job_starts else 0, job_starts)
        # The hook and a router may change both, and may be called again for the whole job.
        clean: List[Any] = []
        params: Dict[str, Any] = {}
        if more or begin:
            clean, params = await asyncio.to_thread(
                lambda: (_copy(transformed), _copy(runtime_params))
            )
        routed: List[Any] = []
        destination: Any = None
        route: Optional[AppliedStep] = None
        try:
            with collect_starts(buffer=starts):
                routed, destination, route = await resolve_destination_async(
                    pipeline, transformed, runtime_params
                )
            if await asyncio.to_thread(slices.whole_job, destination, routed, window):
                slices.active = False
        except SkipJob:
            if not more and not begin:
                raise  # it saw the whole job
            if first and more:
                slices.active = False  # nothing is sent yet: the job is transformed whole
            else:
                runtime_params.clear()
                runtime_params.update(params)
                starts = StartBuffer(starts.depth, job_starts)
                with collect_starts(buffer=starts):
                    routed, destination, route = await ask_for_the_job(begin, clean)
        if more and not slices.active:
            if destination is not None:
                await destination.close()
            runtime_params.clear()
            runtime_params.update(params)  # as the first call found them
            _, rest = await transform(slices.total)
            routed, destination, route = await resolve_destination_async(
                pipeline, clean + rest, runtime_params
            )
        elif job_starts is not None:
            job_starts.extend(starts.requests)
        if route is not None:
            ran.append(route)
            applied[before:] = add_pass(earlier, ran)
        if routed or slices.taken >= slices.total:
            return taken, routed, destination
        await destination.close()


def note_job_dropped(pipeline: Any, exc: SkipJob, runtime_params: Dict[str, Any]) -> None:
    """Keep why a job was dropped on ``runtime_params`` (a per-job dict), where the caller
    finds it for the job's stats and metrics. Without the passwords of URLs, as a skipped
    record's reason: it is stored, printed and saved in fixtures."""
    reason = mask_url_passwords_in_text(str(exc)) or "no reason given"
    runtime_params["skip_reason"] = reason
    if exc.extra:
        runtime_params["skip_extra"] = exc.extra
    name = getattr(pipeline, "name", "<unknown>")
    logger.debug(
        "Pipeline '%s': job dropped (%s)",
        name,
        reason,
        extra={"event": "skipjob_raised", "pipeline_name": name, "skip_reason": reason},
    )


def _refuse_all_kept(applied: List[AppliedStep], records: List[Any]) -> None:
    """Fail the job with its first error when its steps set every record aside: there is
    nothing to send without them, whatever a later step made of that."""
    kept = [record for step in applied for record in step.kept]
    if kept and len(kept) == len(records):
        raise kept[0].error


def _dropped(
    pipeline: Any, exc: SkipJob, steps: List[AppliedStep], runtime_params: Dict[str, Any]
) -> Tuple[List[Any], List[Any], List[AppliedStep], Any]:
    """What a job dropped with ``SkipJob`` returns: the shape of an empty slice, which
    every caller already treats as a no-op (no destination write, no failure).

    Steps that ran before the drop (and the records they skipped) are still reported: a
    SkipRecord followed by a SkipJob must show both.
    """
    note_job_dropped(pipeline, exc, runtime_params)
    return [], [], steps + exc.applied_steps, None


def places_of(part: Sequence[Any], records: Sequence[Any]) -> List[int]:
    """Where in ``records`` each record of ``part`` is: the same objects, some left out.

    Read in order, not looked up by ``id()``: equal numbers are one object to Python, and a
    record repeated further on was taken for its last copy (what is between was not sent).
    """
    places: List[int] = []
    at = 0
    for record in part:
        while records[at] is not record:
            at += 1
        places.append(at)
        at += 1
    return places


async def resume_whole_job_async(
    pipeline: Any,
    upcoming: List[Any],
    sent: int,
    runtime_params: Dict[str, Any],
    all_records: Callable[[], Awaitable[List[Any]]],
) -> Tuple[List[Any], List[Any], List[AppliedStep], Any]:
    """:func:`run_job_records_async` for the next records of a job transformed whole.

    ``define_destination`` is asked again for them alone. It may answer ``SkipJob`` ("none of
    these is urgent") although it chose a destination when it saw the whole job, part of which
    is sent by now: it is then asked with ``all_records``. Still ``SkipJob``: the job fails,
    since completed it would look sent. The hook changed its mind, or the record it chose
    for was left out by the router, and is not among the saved ones.
    """
    try:
        routed, destination, route = await resolve_destination_async(
            pipeline, upcoming, runtime_params
        )
    except SkipJob:
        records = await all_records()
        upcoming = records[sent : sent + len(upcoming)]
        try:
            routed, destination, route = await resolve_destination_async(
                pipeline, records, runtime_params, sending=upcoming
            )
        except SkipJob as exc:
            raise HookResultError(
                f"define_destination dropped a job it had chosen a destination for (SkipJob: "
                f"{exc}): {len(records) - sent} of its {len(records)} records are not sent. A "
                "job sent in slices asks it again, without the records a router skipped",
                pipeline.define_destination,
            ) from exc
    return upcoming, routed, [route] if route is not None else [], destination


def read_params(pipeline: Any, params: Dict[str, Any]) -> Dict[str, Any]:
    """The params of a job message or row as the hooks get them: neither keeps the marks of
    :func:`literal_params`, nor a declared date as an object."""
    return with_objects(pipeline, literal_params(pipeline, params))


async def resume_job_slice_async(
    pipeline: Any, slices: JobSlices, runtime_params: Dict[str, Any]
) -> Tuple[List[Any], List[Any], List[AppliedStep], Any]:
    """:func:`run_job_records_async` for the next slice of a job already fetched."""
    applied: List[AppliedStep] = []
    # As read from the job row (the slice's records: ``slices.read``).
    slices.params = await asyncio.to_thread(read_params, pipeline, slices.params)
    try:
        with job_fetches(), attempt_scope():
            taken, routed, destination = await _run_slice(pipeline, slices, runtime_params, applied)
    except SkipJob as exc:
        return _dropped(pipeline, exc, applied, runtime_params)
    await asyncio.to_thread(unmark_records, routed)
    return taken, routed, applied, destination


async def run_job_records_async(
    source: Any,
    pipeline: Any,
    runtime_params: Dict[str, Any],
    limit: Optional[int] = None,
    *,
    routing_window: Optional[Tuple[int, List[Any]]] = None,
    slices: Optional[JobSlices] = None,
) -> Tuple[List[Any], List[Any], List[AppliedStep], Any]:
    """Run the v2 per-job core for one (already-narrowed) source.

    Fetches the source's records, normalizes them to JSON-safe form (so
    ``datetime`` and other non-JSON-native values match what a destination's
    ``json.dumps`` receives), applies the pipeline's transformations
    dynamically, and resolves the destination against the transformed
    records.

    Synchronous user code (the fetch, sync transformations, ``define_destination``)
    runs in a thread and async transformations are awaited, so the caller's event
    loop stays free: on the worker, a blocked loop starves the Kafka heartbeat and
    the broker evicts the worker mid-job.

    The worker never passes ``limit`` (it processes the whole slice the
    manager assigned). The ``reflowfy test`` / local-preview callers pass a
    ``limit`` to cap the sample, truncating fetched records before
    transformation so the preview stays cheap and faithful.

    Does NOT send — the caller owns sending, stats, and presentation.

    A ``define_destination`` that returns a list gets a :func:`fan_out` of it, routed
    like any ``@destination(per_record=True)`` (so the caller always gets one destination).

    Returns ``(records, transformed_records, applied, destination)`` where
    ``applied`` is the list of :class:`AppliedStep` from the
    transformation runner. A job dropped with ``SkipJob`` returns
    ``([], [], applied, None)``: ``applied`` holds the steps that ran before the
    drop, so records they skipped are still reported.

    With ``slices`` (the worker, under a record rate limit) only the job's first slice
    is transformed when the job can be sliced: ``slices.active`` says so afterwards.
    """
    runtime_params.update(await asyncio.to_thread(read_params, pipeline, runtime_params))
    with job_fetches():
        return await _run_job(source, pipeline, runtime_params, limit, routing_window, slices)


async def _run_job(
    source: Any,
    pipeline: Any,
    runtime_params: Dict[str, Any],
    limit: Optional[int],
    routing_window: Optional[Tuple[int, List[Any]]],
    slices: Optional[JobSlices],
) -> Tuple[List[Any], List[Any], List[AppliedStep], Any]:
    """:func:`run_job_records_async`, inside the job's :func:`job_fetches`."""
    name = getattr(pipeline, "name", "<unknown>")
    steps: List[AppliedStep] = []  # what ran so far, reported even if the job is dropped
    checked: List[Any] = []
    try:
        with (
            open_step("source.fetch", source=type(source).__name__) as fetched,
            pipeline_step("source fetch", name),
            main_source(source),
        ):
            records = await fetch_records(source, runtime_params)
            fetched.set(records_out=len(records))
        if limit is not None:
            records = records[:limit]
        if not records:
            # Empty slice (e.g. Elastic sliced-scroll hash-partitions unevenly, so a
            # slice can match zero docs). Nothing to transform; skip so transformations
            # aren't invoked on []. Every caller already treats empty records as a no-op.
            return records, [], [], None
        _set_pushed_records(pipeline, records, runtime_params)
        checked = records
        checks: List[AppliedStep] = []
        if getattr(pipeline, "record_type", None) is not None:
            with open_step("record_type.validate", records_in=len(records)) as validated:
                checked, check = await run_in_thread(check_record_type, pipeline, records)
                validated.set(records_out=len(checked), records_skipped=check.records_skipped)
            checks.append(check)
        steps = checks
        checks_run = list(checks)
        if slices is not None and await slices.begin(pipeline, checked, runtime_params):
            try:
                with attempt_scope():
                    _, routed, destination = await _run_slice(
                        pipeline, slices, runtime_params, steps
                    )
                await asyncio.to_thread(unmark_records, routed)
                return records, routed, steps, destination
            except _StepsChanged:
                steps.clear()
                steps.extend(checks_run)
                slices.active = False
                runtime_params.clear()
                runtime_params.update(slices.params)
        transformed_records, applied = await apply_transformations_iteratively_async(
            pipeline, checked, runtime_params
        )
        applied = checks + applied
        steps = applied
        _refuse_all_kept(applied, checked)
        transformed_records = await asyncio.to_thread(own_records, transformed_records)
        if routing_window is not None:
            size, remainder = routing_window
            remainder.extend(transformed_records[size:])
            transformed_records = transformed_records[:size]
        asked = _records_asked()
        transformed_records, destination, route = await resolve_destination_async(
            pipeline, transformed_records, runtime_params
        )
        if routing_window is not None and routing_window[1] and _records_asked() > asked:
            raise PipelineStartError(
                "start_pipeline in define_destination (or a per-record destination) would "
                "start its run with the records of the job's first window only: with "
                "record_rate_windowed_routing = True, call it from a transformation"
            )
        if route is not None:
            applied.append(route)
    except SkipJob as exc:
        _refuse_all_kept(steps + exc.applied_steps, checked)
        return _dropped(pipeline, exc, steps, runtime_params)
    await asyncio.to_thread(unmark_records, transformed_records)
    return records, transformed_records, applied, destination
