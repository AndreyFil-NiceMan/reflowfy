"""Iterative transformation resolution and application.

`define_transformations` is re-evaluated after every applied transformation so
that runtime_params mutated by one transformation can reveal transformations
that should run later. See
docs/superpowers/specs/2026-06-09-dynamic-transformation-resolution-design.md.

The loop is async so a transformation can await (an ``AsyncTransformation``, or
a ``RecordTransformation`` running its records concurrently) on the worker's
event loop. Synchronous user code — plain ``apply``, ``define_transformations`` —
runs in a thread, so it never stalls that loop (and with it the Kafka heartbeat).
"""

import asyncio
import copy
import time
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import replace
from datetime import date, timedelta
from typing import (
    Any,
    Callable,
    Dict,
    Generator,
    List,
    NamedTuple,
    Optional,
    Protocol,
    Sequence,
    Tuple,
    Type,
    cast,
)

from reflowfy.core.abstract_pipeline import overrides
from reflowfy.core.async_utils import LoopWatch, await_user_code, call_hook, run_in_thread
from reflowfy.core.authoring_checks import refuse_none
from reflowfy.core.exceptions import SkipJob, SkipRecord
from reflowfy.core.record_steps import (
    MAX_KEPT_PER_JOB,
    StepMode,
    count_skip_reason,
    record_name,
    wrapped_key_hint,
)
from reflowfy.core.record_validation import describe_invalid, find_invalid_records
from reflowfy.core.retry import RetryConfig, copied, input_per_attempt, retry_async
from reflowfy.core.runtime_params import PUSHED_RECORDS, RECORDS_PARAM
from reflowfy.core.spans import open_step
from reflowfy.core.start_buffer import (
    ORIGIN_DEFINE_TRANSFORMATIONS,
    collect_starts,
    origin_scope,
    tracking_records,
)
from reflowfy.execution.kept_records import LATE, TOO_MANY, UNTRACED, KeptRecord, Lineage
from reflowfy.observability.logging import get_logger
from reflowfy.sources.step_fetch import asking, remembering
from reflowfy.transformations.output_type import step_output_type
from reflowfy.transformations.base import (
    AsyncTransformation,
    DecoratedTransformation,
    RecordContractError,
    RecordFailure,
    RecordResults,
    RecordTransformation,
    SyncRecordTransformation,
    as_transformations,
)
from reflowfy.core.exceptions import StepOutputError, TransformationError

logger = get_logger("execution.transformation_runner")

DEFAULT_MAX_STEPS = 1000


SKIPPED_MODE = StepMode.SKIPPED
"""``AppliedStep.mode`` of a step ``should_apply_transformation`` declined."""


def step_name(transformation: Any) -> str:
    """A step's name for reports and errors; ``<unknown>`` for an object without one."""
    return str(getattr(transformation, "name", "<unknown>"))


class AppliedStep(NamedTuple):
    """One applied transformation: what it was, how long it took, what it did.

    ``records_in``/``records_out`` are the counts either side of ``apply``, so a
    step that silently empties the batch is visible rather than inferred. Field
    order keeps ``name`` and ``duration`` first; callers should prefer attribute
    access (``step.name``) over positional unpacking.
    """

    name: str
    duration: float
    records_in: int
    records_out: int
    mode: str = StepMode.SYNC
    """How the step ran: one of :class:`StepMode`.

    ``skipped``: the pipeline's ``should_apply_transformation`` declined it, so it did
    not run (``records_in == records_out``; ``duration`` is the hook's time)."""
    concurrency: Optional[int] = None
    """Records in flight at once, for a ``"per_record"`` step."""
    skip_reasons: Optional[Dict[str, int]] = None
    """``SkipRecord`` reason -> records dropped for it, for a ``"per_record"`` step."""
    blocked_seconds: Optional[float] = None
    """How long an ``async def`` step held the event loop, when that was worth a warning."""
    kept: Tuple[KeptRecord, ...] = ()
    """The fetched records this step failed on and set aside (``on_error="keep"``)."""
    records_failed: int = 0
    """How many those are; without the records once the job's row is read back."""

    def moved(self, by: int, places: Optional[Sequence[int]] = None) -> "AppliedStep":
        """The step of a slice that starts at record ``by`` of its job. ``places``: where each
        of the job's records was fetched, when the ``record_type`` check left some out."""
        if not self.kept or not (by or places):
            return self
        at = [record.position + by for record in self.kept]
        if places:
            at = [places[position] for position in at]
        kept = tuple(replace(r, position=p) for r, p in zip(self.kept, at, strict=True))
        return self._replace(kept=kept)

    @property
    def records_skipped(self) -> int:
        """Records this step dropped with ``SkipRecord``."""
        return sum((self.skip_reasons or {}).values())

    @property
    def delta(self) -> int:
        """Records added (positive) or dropped (negative) by this step."""
        return self.records_out - self.records_in


class StepWatcher(Protocol):
    """Follows the steps of the jobs run inside :func:`watching_steps` (``reflowfy.testing``)."""

    def resolving(self) -> None:
        """``define_transformations`` is about to be called."""

    def chosen(self, chain: List[Any]) -> Any:
        """The last of ``chain`` runs next, after the others; returns the step to run for it."""

    def running(self, runtime_params: Dict[str, Any]) -> None:
        """The step begins."""

    def ran(
        self,
        records: List[Any],
        runtime_params: Dict[str, Any],
        origins: Optional[List[int]],
    ) -> Optional[List[int]]:
        """The step gave ``records``, which came from the job's records ``origins`` (None: not
        known). Returns those of a step that stands in for another, else ``origins``."""


_step_watcher: ContextVar[Optional[StepWatcher]] = ContextVar("reflowfy_step_watcher", default=None)


@contextmanager
def watching_steps(watcher: Optional[StepWatcher]) -> Generator[None, None, None]:
    """Tell ``watcher`` about each step of the jobs run inside."""
    token = _step_watcher.set(watcher)
    try:
        yield
    finally:
        _step_watcher.reset(token)


def add_pass(total: List[AppliedStep], ran: List[AppliedStep]) -> List[AppliedStep]:
    """``total`` with another pass of the same chain over more records added: one entry per
    step. A step listed twice in the chain stays two; one the other pass did not have (or
    declined, or ran another way) is an entry of its own, after the step it followed."""
    merged = list(total)
    place = 0
    for step in ran:
        same = (
            i
            for i, known in enumerate(merged[place:], place)
            if (known.name, known.mode) == (step.name, step.mode)
        )
        at = next(same, None)
        if at is None:
            merged.insert(place, step)
        else:
            place, known = at, merged[at]
            reasons = dict(known.skip_reasons or {})
            for reason, times in (step.skip_reasons or {}).items():
                count_skip_reason(reasons, reason, times)
            merged[place] = known._replace(
                duration=known.duration + step.duration,
                records_in=known.records_in + step.records_in,
                records_out=known.records_out + step.records_out,
                skip_reasons=reasons or None,
                kept=known.kept + step.kept,
                records_failed=known.records_failed + step.records_failed,
                blocked_seconds=(known.blocked_seconds or 0) + (step.blocked_seconds or 0) or None,
            )
        place += 1
    return merged


def find_culprit_record(
    exc: Exception, records: List[Any], scan_limit: int = 10_000
) -> Tuple[Optional[int], Optional[Any]]:
    """Best-effort: point at the record that made ``exc`` happen.

    Deliberately does NOT re-run the transformation. Re-running user code to
    bisect a failure would duplicate any side effects it already had, which is
    unacceptable on the worker path. Instead this inspects the exception and
    looks for a record that matches its complaint.

    Only ``KeyError`` is decided confidently — it names the missing key, and it
    is far and away the most common transformation failure. Everything else
    returns ``(None, None)``; the caller falls back to showing a sample.

    The key may be missing from something else, a lookup table the step reads: with several
    records, one is named only if another does hold the key.

    Returns ``(index, record)``, or ``(None, None)`` if no record is implicated.
    """
    if not isinstance(exc, KeyError) or not exc.args:
        return None, None
    missing = exc.args[0]
    without: Optional[int] = None
    held = len(records) == 1
    for i, record in enumerate(records[:scan_limit]):
        # A non-mapping record cannot be the source of a missing-key error here.
        if not isinstance(record, dict):
            continue
        if missing in cast(Dict[Any, Any], record):
            held = True
        elif without is None:
            without = i
        if held and without is not None:
            return without, records[without]
    return None, None


def _step_failure(
    name: str,
    message: str,
    applied: List[AppliedStep],
    records_in: Optional[int],
    original_error: Optional[Exception] = None,
    *,
    step_index: Optional[int] = None,
    culprit_index: Optional[int] = None,
    culprit_record: Optional[Any] = None,
    culprit_key: Optional[str] = None,
    error_type: Type[TransformationError] = TransformationError,
) -> TransformationError:
    """The error of a chain that stopped at the step after ``applied`` (or at ``step_index``).

    It carries the steps that did run, so a reporter can show the whole chain up to the
    break rather than just the break.
    """
    return error_type(
        transformation_name=name,
        message=message,
        original_error=original_error,
        step_index=len(applied) if step_index is None else step_index,
        records_in=records_in,
        culprit_index=culprit_index,
        culprit_record=culprit_record,
        culprit_key=culprit_key,
        applied_steps=list(applied),
    )


def _run_sync_step(transformation: Any, records: List[Any], runtime_params: Dict[str, Any]) -> Any:
    # validate_input/validate_output are optional hooks; duck-typed
    # transformations may implement only `apply`.
    validate_input = getattr(transformation, "validate_input", None)
    if callable(validate_input):
        validate_input(records)
    result = transformation.apply(records, runtime_params)
    validate_output = getattr(transformation, "validate_output", None)
    if callable(validate_output):
        validate_output(result)
    return result


async def _run_async_step(
    transformation: AsyncTransformation,
    step_input: Callable[[], List[Any]],
    runtime_params: Dict[str, Any],
) -> RecordResults:
    records = await run_in_thread(step_input)  # a retry copies the whole batch
    transformation.validate_input(records)
    if isinstance(transformation, RecordTransformation):
        result = await transformation.apply_records(records, runtime_params)
    else:
        result = RecordResults(await transformation.apply_async(records, runtime_params), {})
    transformation.validate_output(result.records)
    return result


def _step_retry(transformation: Any) -> Optional[RetryConfig]:
    """A step's ``retry``; a duck-typed step (no ``BaseTransformation``) has none."""
    retry = getattr(transformation, "retry", None)
    return retry if isinstance(retry, RetryConfig) else None


BLOCKED_SECONDS = 1.0
"""An ``async def`` step during which the event loop stood still this long, or for half its own
``timeout`` (the records beside it were waiting for something too), is reported."""


def _report_blocking(step: AsyncTransformation, mode: str, held: float) -> Optional[float]:
    """``held`` if it was long enough to name the step in a warning, else None.

    The records that waited on the loop meanwhile time out in place of the one that
    blocked, and ``TimeoutError`` alone does not say why.
    """
    # A hand-written AsyncTransformation may keep a `timeout` of its own, for its client say.
    ours = isinstance(step, (RecordTransformation, DecoratedTransformation))
    own = getattr(step, "timeout", None) if ours else None
    # A subclass can set anything: what is no number fails the step itself, with its reason.
    timeout = own if isinstance(own, (int, float)) else None
    # Its code runs in a thread: only C code that keeps the GIL holds the loop from there.
    in_a_thread = isinstance(step, SyncRecordTransformation)
    if in_a_thread or held < min(BLOCKED_SECONDS, (timeout or 2 * BLOCKED_SECONDS) / 2):
        return None
    logger.warning(
        "The event loop stood still for %.1fs while transformation %s ran: the job's other "
        "records had to wait, and timeout= cannot stop that. Usually the step calls something "
        "that blocks: await an async client (httpx.AsyncClient, asyncio.sleep), or write the "
        "step as a plain def (without timeout=). Long calculations in threads of this process "
        "do it too",
        held,
        step_name(step),
        extra={
            "event": "step_blocks_event_loop",
            "transformation": step_name(step),
            "mode": mode,
            "blocked_seconds": round(held, 3),
        },
    )
    return held


def _check_step_output(transformation: Any, records: List[Any], applied: List[AppliedStep]) -> None:
    """Fail the job if a step's records do not match the type it promises to return."""
    output_type = step_output_type(transformation)
    if output_type is None or not records:
        return
    invalid = find_invalid_records(output_type, records)
    if not invalid:
        return
    culprit_index = min(invalid)
    raise _step_failure(
        step_name(transformation),
        f"returned {describe_invalid(invalid, len(records), output_type)}",
        applied,
        records_in=None,  # the culprit is one of the records returned: not "of" these
        culprit_index=culprit_index,
        culprit_record=records[culprit_index],
        error_type=StepOutputError,
    )


def _keeps_nothing(step: Any) -> bool:
    """Whether ``step`` surely treats each record on its own: a per-record function whose
    options are plain values. A subclass may keep state across the records it is given
    (``setup``, ``self.seen``), and so may an option that can change (a set, a client).
    """
    if not isinstance(step, RecordTransformation) or not isinstance(step, DecoratedTransformation):
        return False
    if not step.made_by_decorator():
        return False
    return all(
        value is None or isinstance(value, (str, bytes, int, float, date, timedelta))
        for option in step.options.values()
        for value in (cast(Tuple[Any, ...], option) if isinstance(option, tuple) else (option,))
    )


async def per_record_steps(
    pipeline: Any, records: List[Any], runtime_params: Dict[str, Any], size: int
) -> Optional[List[str]]:
    """The names of the steps ``pipeline`` runs on ``records``, if the job may be
    transformed ``size`` records at a time with the same result; else None.

    So: every step is a per-record function that keeps nothing between records, and
    ``define_transformations`` answers the same for each part as for the whole job, the
    params it writes included (it may look at the records). No steps, or a pipeline that
    decides on the batch which steps apply: None.
    """
    if overrides(pipeline, "should_apply_transformation"):
        return None

    # Every question starts from the params as they are, as every slice will: what one
    # answer writes must not reach the next. Only a PushPipeline's records are copied
    # once for them all (copied per slice, a large job took minutes).
    pushed: Dict[str, Any] = {}
    known: Dict[bytes, bytes] = {}  # what they fetched: once for them all

    async def resolve(part: List[Any]) -> Tuple[List[Any], Dict[str, Any]]:
        params = {
            key: pushed[key] if key in pushed else copy.deepcopy(value)
            for key, value in runtime_params.items()
        }
        given = await asyncio.to_thread(copy.deepcopy, part)
        with remembering(), asking(known):
            steps = as_transformations(
                await call_hook(pipeline.define_transformations, given, params)
            )
        if given != part:
            raise ValueError("define_transformations changed the records")  # answers: None
        # What the answer wrote for its steps to read (a total of the batch) counts too.
        written = {k: v for k, v in params.items() if k not in pushed or v is not pushed[k]}
        return steps, written

    try:
        for key in (RECORDS_PARAM, PUSHED_RECORDS):
            if key in runtime_params:
                pushed[key] = copy.deepcopy(runtime_params[key])
        # Questions, not runs: starts they ask for are dropped with this buffer.
        with collect_starts():
            steps, written = await resolve(records)
            if not steps or not all(map(_keeps_nothing, steps)):
                return None
            for start in range(0, len(records), size):
                part, part_written = await resolve(records[start : start + size])
                if part_written != written or [(type(s), vars(s)) for s in part] != [
                    (type(s), vars(s)) for s in steps
                ]:
                    return None
            if any(runtime_params[key] != copied for key, copied in pushed.items()):
                return None  # an answer changed them: the next ones built on it
    except Exception:
        return None  # the run itself raises it, with its context
    return [step_name(step) for step in steps]


async def _should_apply(
    pipeline: Any,
    transformation: Any,
    records: List[Any],
    runtime_params: Dict[str, Any],
    applied: List[AppliedStep],
) -> bool:
    """Ask the pipeline whether to run this step; its failure fails the job, naming the step."""
    try:
        # User code: in a thread like a sync apply, or awaited if it is an async def.
        answer = refuse_none(  # read as "no", it turned every step off
            pipeline.should_apply_transformation,
            await call_hook(
                pipeline.should_apply_transformation, transformation, runtime_params, records
            ),
        )
    except SkipJob:
        raise
    except Exception as exc:
        raise _step_failure(
            step_name(transformation),
            f"should_apply_transformation raised {type(exc).__name__}: {exc}",
            applied,
            len(records),
            exc,
        ) from exc
    return bool(answer)


async def apply_transformations_iteratively_async(
    pipeline: Any,
    original_records: List[Any],
    runtime_params: Dict[str, Any],
    max_steps: int = DEFAULT_MAX_STEPS,
) -> Tuple[List[Any], List[AppliedStep]]:
    """Apply a pipeline's transformations, re-resolving the list after each step.

    ``define_transformations`` is always called with the ORIGINAL pre-transformation
    records; only ``runtime_params`` changes between re-resolutions. The list must
    be append-only: re-resolution may only grow it, and already-applied steps
    (the first ``len(applied)``) are never re-applied or un-applied.

    Steps run one after another whatever their kind; only the records inside one
    ``RecordTransformation`` step run concurrently.

    Before each step the pipeline's ``should_apply_transformation(transformation,
    runtime_params, records)`` is asked (``records`` as they are at that point). A
    declined step keeps its position — it counts as applied, so re-resolution never
    offers it again — and is reported with ``mode="skipped"``.

    Args:
        pipeline: A resolved pipeline exposing ``name`` and ``define_transformations``.
        original_records: The pre-transformation records for this job/batch.
        runtime_params: The shared, mutable runtime params dict. Mutations made by a
            transformation's ``apply`` are visible to the next re-resolution.
        max_steps: Safety cap on how many transformations may be applied; protects
            against a ``define_transformations`` that appends without bound.

    Returns:
        ``(transformed_records, applied)`` where ``applied`` is a list of
        :class:`AppliedStep` in application order.

    Raises:
        TransformationError: If a transformation fails validation/apply, or if
            ``max_steps`` is exceeded.
    """
    applied: List[AppliedStep] = []
    watcher = _step_watcher.get()
    try:
        # Not for what a step runs itself: a chain of its own is not this job's.
        with watching_steps(None):
            return await _apply_steps(
                pipeline, original_records, runtime_params, max_steps, applied, watcher
            )
    except SkipJob as exc:
        # The job is dropped, but what ran before it did happen: hand those steps
        # (and their SkipRecord reasons) to the caller, which reports them beside
        # the drop instead of only the drop.
        exc.applied_steps = list(applied)
        raise


def _check_append_only(pipeline: Any, current: List[Any], applied: List[AppliedStep]) -> None:
    """Re-resolution may only grow the list: a step that already ran must still be at
    its position, under the same name.

    The runner applies ``current[len(applied)]`` next, so a list that dropped or
    replaced an earlier step used to shift every later one silently: a step ran twice
    or never, depending on where the change was.
    """
    # The error names the step that went missing or changed, not the pipeline: a
    # reader took the pipeline's name for a transformation's.
    owner = f"define_transformations of pipeline {getattr(pipeline, 'name', '<unknown>')!r}"
    if len(current) < len(applied):
        missing = applied[len(current)]
        raise _step_failure(
            missing.name,
            f"{owner} returned {len(current)} step(s) after "
            f"{len(applied)} had run; the list may only grow (append steps, don't "
            "remove them)",
            applied,
            missing.records_in,
            step_index=len(current),
        )
    for index, step in enumerate(applied):
        now = step_name(current[index])
        if now != step.name:
            raise _step_failure(
                step.name,
                f"{owner} changed step {index + 1} from {step.name!r} to "
                f"{now!r} after it had run; the list may only grow (append steps, "
                "don't replace or reorder them)",
                applied,
                step.records_in,
                step_index=index,
            )


def _not_a_record_list(value: object) -> Optional[str]:
    """Why a batch step's return is not a list of records, or None when it is."""
    if isinstance(value, (list, tuple)):
        return None
    forgot = " (did it forget `return records`?)" if value is None else ""
    return (
        f"returned {type(value).__name__}; a batch transformation returns a list of "
        f"records{forgot}"
    )


async def _apply_steps(
    pipeline: Any,
    original_records: List[Any],
    runtime_params: Dict[str, Any],
    max_steps: int,
    applied: List[AppliedStep],
    watcher: Optional[StepWatcher],
) -> Tuple[List[Any], List[AppliedStep]]:
    transformed = original_records
    # The default always says yes; not calling it saves a thread hop per step.
    decides_steps = overrides(pipeline, "should_apply_transformation")
    record_key: Optional[str] = getattr(pipeline, "record_key", None)
    lineage: Optional[Lineage] = None

    def record_failure(
        exc: RecordFailure, step: str, records_in: int, note: str = ""
    ) -> TransformationError:
        """The job's error for a record that a per-record step failed on: it knows which."""
        fetched = lineage.fetched(exc.index) if lineage is not None else None
        key = record_name(record_key, exc.record, fetched)
        return _step_failure(
            step,
            f"{exc.describe(key)}{wrapped_key_hint(exc.error, exc.record)}{note}",
            applied,
            records_in,
            exc.error,
            culprit_index=exc.index,
            culprit_record=exc.record,
            culprit_key=key,
        )

    def keep_back(
        result: RecordResults, step: str, records_in: int
    ) -> Tuple[List[Any], List[KeptRecord]]:
        """What a step gave without the records it failed on, and those, set aside; or the
        error the job fails with, when they cannot be."""
        first = result.failures[0]
        if lineage is None or lineage.origins is None:
            why = LATE if lineage is None else UNTRACED
            raise record_failure(first, step, records_in, why) from first.error
        failures: Dict[int, TransformationError] = {}
        for failure in result.failures:
            origin = lineage.origins[failure.index]
            failures.setdefault(origin, record_failure(failure, step, records_in))
        if sum(len(done.kept) for done in applied) + len(failures) > MAX_KEPT_PER_JOB:
            raise record_failure(first, step, records_in, TOO_MANY) from first.error
        lineage.through_record_step(result.sources)
        return lineage.keep_back(result.records, failures)

    async def resolve() -> List[Any]:
        if watcher is not None:
            watcher.resolving()
        # Called before every step: it fetches a source once, and a start asked for here,
        # which was asked for once per step, is refused by its origin (request_start).
        with remembering(), origin_scope(ORIGIN_DEFINE_TRANSFORMATIONS):
            return as_transformations(
                await call_hook(pipeline.define_transformations, original_records, runtime_params),
                pipeline.define_transformations,
            )

    while True:
        current = await resolve()
        _check_append_only(pipeline, current, applied)
        if len(current) <= len(applied):
            break
        first = len(applied) == 0
        if first and any(getattr(step, "on_error", None) == "keep" for step in current):
            lineage = await run_in_thread(Lineage, transformed)

        records_in = len(transformed)
        if len(applied) >= max_steps:
            raise _step_failure(
                getattr(pipeline, "name", "<unknown>"),
                f"Exceeded max_steps={max_steps} while resolving transformations; "
                "define_transformations appears to append without bound.",
                applied,
                records_in,
            )

        transformation = current[len(applied)]
        if watcher is not None:
            transformation = watcher.chosen(current[: len(applied) + 1])
        mode = StepMode.SYNC
        concurrency: Optional[int] = None
        skip_reasons: Optional[Dict[str, int]] = None
        kept: List[KeptRecord] = []
        blocked: Optional[float] = None
        start = time.time()
        if decides_steps and not await _should_apply(
            pipeline, transformation, transformed, runtime_params, applied
        ):
            logger.info(
                "Transformation %s not applied: should_apply_transformation declined it",
                step_name(transformation),
                extra={
                    "event": "transform_declined",
                    "transformation": step_name(transformation),
                    "records_in": records_in,
                },
            )
            declined = f"transform {step_name(transformation)}"
            open_step(declined, mode=SKIPPED_MODE, records_in=records_in).close()
            applied.append(
                AppliedStep(
                    name=step_name(transformation),
                    duration=time.time() - start,
                    records_in=records_in,
                    records_out=records_in,
                    mode=SKIPPED_MODE,
                )
            )
            continue
        span = open_step(f"transform {step_name(transformation)}", records_in=records_in)
        try:
            if isinstance(transformation, RecordTransformation):
                mode = StepMode.PER_RECORD
                concurrency = transformation.reported_concurrency()
                logger.debug(
                    "Transformation %s: %d records, %s at a time",
                    step_name(transformation),
                    records_in,
                    concurrency or "one",
                    extra={
                        "event": "transform_per_record_start",
                        "transformation": step_name(transformation),
                        "records_in": records_in,
                        "concurrency": concurrency,
                    },
                )
            elif isinstance(transformation, AsyncTransformation):
                mode = StepMode.ASYNC
            # A per-record step retries each record itself; a batch step is
            # retried here, on the batch it was given.
            retry = None if mode == StepMode.PER_RECORD else _step_retry(transformation)
            if watcher is not None:
                watcher.running(runtime_params)
            next_input = await run_in_thread(lambda: input_per_attempt(transformed, retry))
            given: List[Any] = []
            before: Any = None
            if lineage is not None and mode != StepMode.PER_RECORD:
                before = await run_in_thread(lambda: copied((list(transformed), runtime_params)))

            def step_input() -> List[Any]:
                nonlocal given
                records = next_input()
                given = list(records)  # the last attempt's: each has records of its own
                return records

            if isinstance(transformation, AsyncTransformation):
                async_step = transformation
                watch = LoopWatch()
                try:
                    tracked = lineage.origins if lineage and mode == StepMode.PER_RECORD else None
                    with watch, tracking_records(tracked):
                        result = await retry_async(
                            lambda: await_user_code(
                                _run_async_step(async_step, step_input, runtime_params)
                            ),
                            retry,
                            step=step_name(transformation),
                        )
                finally:
                    blocked = _report_blocking(async_step, mode, watch.held)
                transformed = result.records
                if mode == StepMode.PER_RECORD:
                    skip_reasons = result.skip_reasons
                    if result.failures:
                        transformed, kept = keep_back(result, step_name(transformation), records_in)
                    elif lineage is not None:
                        lineage.through_record_step(result.sources)
            else:
                sync_step = transformation
                transformed = await retry_async(
                    lambda: run_in_thread(
                        lambda: _run_sync_step(sync_step, step_input(), runtime_params)
                    ),
                    retry,
                    step=step_name(transformation),
                )
            wrong = _not_a_record_list(transformed)
            if wrong:
                # It failed later with "object of type 'NoneType' has no len()", no step.
                raise _step_failure(
                    step_name(transformation), wrong, applied, records_in, TypeError(wrong)
                )
            if lineage is not None and mode != StepMode.PER_RECORD:
                told = (given, runtime_params)
                await run_in_thread(lineage.through_batch_step, given, transformed, before, told)
            if watcher is not None:
                origins = watcher.ran(
                    transformed, runtime_params, lineage.origins if lineage else None
                )
                if lineage is not None:
                    lineage.origins = origins
            if getattr(pipeline, "validate_steps", False):
                await run_in_thread(_check_step_output, transformation, transformed, applied)
            skipped = sum(skip_reasons.values()) if skip_reasons else None
            span.set(
                records_out=len(transformed),
                records_skipped=skipped,
                records_failed=len(kept) or None,
            )
        except SkipJob as exc:
            if mode == StepMode.PER_RECORD and exc.step_failures:
                stopped = RecordResults([], {}, [], cast(List[RecordFailure], exc.step_failures))
                _, kept = keep_back(stopped, step_name(transformation), records_in)
            if exc.step_skip_reasons or blocked or kept:
                # A per-record step stopped part way: the records it had already
                # skipped or failed on are reported (and that it blocked); the job is
                # dropped, so nothing came out.
                applied.append(
                    AppliedStep(
                        name=step_name(transformation),
                        duration=time.time() - start,
                        records_in=records_in,
                        records_out=0,
                        mode=mode,
                        concurrency=concurrency,
                        skip_reasons=dict(exc.step_skip_reasons) or None,
                        blocked_seconds=blocked,
                        kept=tuple(kept),
                        records_failed=len(kept),
                    )
                )
            raise
        except TransformationError:
            raise
        except SkipRecord as exc:
            # Only a per-record step knows which record it is working on.
            raise _step_failure(
                step_name(transformation),
                f"SkipRecord({str(exc)!r}) raised from a {mode} transformation; it only "
                "works in a per-record one (@transformation(per_record=True)). Filter the record "
                "out of the list instead, or raise SkipJob to drop the whole job.",
                applied,
                records_in,
                exc,
            ) from exc
        except RecordFailure as exc:
            too_many = getattr(transformation, "on_error", None) == "keep" and not isinstance(
                exc.error, RecordContractError
            )
            raise record_failure(
                exc, step_name(transformation), records_in, TOO_MANY if too_many else ""
            ) from exc.error
        except Exception as exc:
            culprit_index, culprit = find_culprit_record(exc, transformed)
            key = record_name(record_key, culprit)
            where = f" ({key})" if key is not None else ""
            raise _step_failure(
                step_name(transformation),
                # Name the type: bare str(KeyError) is just "'user_id'", which
                # tells the reader nothing about what went wrong.
                f"{type(exc).__name__}: {exc}{wrapped_key_hint(exc, culprit)}{where}",
                applied,
                records_in,
                exc,
                culprit_index=culprit_index,
                culprit_record=culprit,
                culprit_key=key,
            )
        finally:
            span.close(mode=mode, concurrency=concurrency)
        applied.append(
            AppliedStep(
                name=step_name(transformation),
                duration=time.time() - start,
                records_in=records_in,
                records_out=len(transformed),
                mode=mode,
                concurrency=concurrency,
                skip_reasons=skip_reasons,
                kept=tuple(kept),
                records_failed=len(kept),
                blocked_seconds=blocked,
            )
        )

    return transformed, applied
