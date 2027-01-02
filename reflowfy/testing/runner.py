"""Running a whole pipeline in a test, with nothing real on either end.

``run_pipeline`` goes through the same per-job core the worker runs
(``reflowfy.execution.job_runner``): fetch, ``record_type`` check, transformations
re-resolved after every step, ``define_destination``. What differs is the edges:
the source can be replaced by records the test supplies, the destination is an
in-memory capture, and the network is answered by mocks or a recorded fixture.
"""

import copy
from dataclasses import dataclass, field
from typing import (
    Any,
    Callable,
    Dict,
    Iterable,
    Iterator,
    cast,
    List,
    Mapping,
    Optional,
    Set,
    Tuple,
    Union,
)

from reflowfy.core.authoring_checks import refuse_unplannable
from reflowfy.core.literal import literal_params
from reflowfy.core.moments import own_dates, object_params, plain_moments, read_back
from reflowfy.core.abstract_pipeline import AbstractPipeline
from reflowfy.core.async_utils import run_coroutine_sync
from reflowfy.core.push_pipeline import PushPipeline
from reflowfy.core.runtime_params import RECORDS_PARAM
from reflowfy.core.serialization import to_json_safe
from reflowfy.core.start_buffer import StartBuffer, collect_starts
from reflowfy.core.planning import PlannedJob, ResolvedPlan
from reflowfy.destinations.base import BaseDestination
from reflowfy.destinations.pool import loop_pool_scope
from reflowfy.destinations.record import targets_of
from reflowfy.execution.content_dedup import record_identity
from reflowfy.execution.job_runner import (
    log_job_dropped,
    log_failed_records,
    log_skipped_records,
    plan_slices,
    preview_runtime_params,
    run_job_records,
)
from reflowfy.execution.transformation_runner import AppliedStep, step_name, watching_steps
from reflowfy.factories.source_factory import SourceFactory
from reflowfy.observability.context import log_context
from reflowfy.observability.logging import get_logger
from reflowfy.sources.base import BaseSource
from reflowfy.sources.mock import MockSource
from reflowfy.testing.cassette import (
    FixtureError,
    Session,
    UnmockedCallError,
    patch_sources,
    session_in_use,
)
from reflowfy.testing.destinations import CaptureDestination
from reflowfy.testing.result import JobResult, PipelineResult
from reflowfy.transformations.base import BaseTransformation
from reflowfy.core.exceptions import TransformationError

logger = get_logger("testing")

PipelineRef = Union[str, type, "AbstractPipeline[Any]"]


def resolve_pipeline(pipeline: PipelineRef) -> "AbstractPipeline[Any]":
    """The registered pipeline for a name, a class or an instance.

    A name is looked up in the registry, running discovery (``PIPELINE_MODULE``,
    default ``pipelines/``) the first time it is not there.
    """
    from reflowfy.core.registry import pipeline_registry

    if isinstance(pipeline, str):
        found = pipeline_registry.get(pipeline)
        if found is None:
            from reflowfy.core.pipeline_discovery import discover_and_load_pipelines

            discover_and_load_pipelines()
            found = pipeline_registry.get(pipeline)
        if found is None:
            known = ", ".join(sorted(pipeline_registry.list_names())) or "none"
            raise LookupError(
                f"No pipeline named '{pipeline}'{pipeline_registry.describe_missing(pipeline)}. "
                f"Registered pipelines: {known}"
            )
        return found
    if isinstance(pipeline, type):
        registered = pipeline_registry.get(str(getattr(pipeline, "name", "")))
        # Compared outside the `if`, so the type checkers keep `registered` as it is.
        same_class = registered.__class__ is pipeline
        if registered is not None and same_class:
            return registered
        instance: "AbstractPipeline[Any]" = pipeline()
        return instance
    return pipeline


def private_copy(pipeline: "AbstractPipeline[Any]") -> "AbstractPipeline[Any]":
    """A shallow copy of ``pipeline`` for one test run.

    The registered instance is shared by every run in the process: what a hook sets on
    ``self`` in a test stays with that test.
    """
    return copy.copy(pipeline)


def make_params(pipeline: PipelineRef, **overrides: Any) -> Dict[str, Any]:
    """The runtime_params a job of ``pipeline`` would see: defaults applied, your
    overrides on top, and the reserved keys (``execution_id`` …) filled in.

    For calling a hook or a transformation directly in a test.
    """
    return starting_params(resolve_pipeline(pipeline), overrides)


def starting_params(pipeline: "AbstractPipeline[Any]", params: Dict[str, Any]) -> Dict[str, Any]:
    """The runtime_params a run given ``params`` starts from. Does not validate them."""
    given = dict(pipeline.apply_defaults(dict(params)))
    return preview_runtime_params(pipeline.name, plain_moments(literal_params(pipeline, given)))


# ---------------------------------------------------------------------------
# Steps replaced during a fixture run
# ---------------------------------------------------------------------------


class _FrozenStep(BaseTransformation):
    """Returns a step's recorded output instead of running it (replay)."""

    def __init__(self, name: str, output: Any, written: Optional[Dict[str, Any]] = None) -> None:
        self.name = name
        self._output = output
        self._written = written or {}

    def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        if self._output is None:
            raise FixtureError(
                f"step '{self.name}' is frozen but the fixture holds no output of it for this "
                "job (one saved by an older version holds no second use of a step). Record the "
                f"fixture again with --freeze-step {self.name}."
            )
        runtime_params.update(copy.deepcopy(self._written))
        return copy.deepcopy(self._output)


def step_use(name: str, use: int) -> str:
    """The key of a frozen step's output: its name, and ``name#2``, ``name#3`` for its later
    uses in one chain (``[add(field="a"), other, add(field="b")]``)."""
    return name if use == 1 else f"{name}#{use}"


@dataclass
class StepHooks:
    """How a fixture run treats individual steps."""

    frozen: Set[str] = field(default_factory=lambda: set())
    """Replay: the steps that are not run."""
    outputs: Dict[str, List[Any]] = field(default_factory=lambda: {})
    """Replay: :func:`step_use` -> the recorded output, one entry per job."""
    written: Dict[str, List[Any]] = field(default_factory=lambda: {})
    """Replay: :func:`step_use` -> what it wrote to ``runtime_params``, one entry per job."""
    origins: Dict[str, List[Any]] = field(default_factory=lambda: {})
    """Replay: :func:`step_use` -> which of the job's records its output came from, one entry
    per job, so that a later ``on_error="keep"`` step can set a record aside."""
    capture: Set[str] = field(default_factory=lambda: set())
    """Record: the steps whose output to keep."""
    captured: Dict[str, Dict[int, Tuple[Any, Dict[str, Any], Optional[List[int]]]]] = field(
        default_factory=lambda: {}
    )
    """Filled while recording: :func:`step_use` -> job index -> output, params written, and
    which of the job's records the output came from."""


def _of_job(per_job: Optional[List[Any]], job: int) -> Any:
    return per_job[job] if per_job is not None and job < len(per_job) else None


class _Watcher:
    """Tells the session which step is running, swaps in frozen steps, and keeps what the ones
    to freeze returned and wrote to ``runtime_params`` (``--freeze-step``, recording)."""

    def __init__(self, session: Session, hooks: StepHooks, pipeline: Any) -> None:
        self._pipeline = pipeline
        self._session = session
        self._hooks = hooks
        self.job = 0
        """The index of the job running now."""
        self._use = ""
        self._name = ""
        self._params_before: Dict[str, Any] = {}

    def resolving(self) -> None:
        self._session.in_job = True
        self._session.current_step = None
        self._session.paused = False

    def chosen(self, chain: List[Any]) -> Any:
        step, hooks, job = chain[-1], self._hooks, self.job
        names = [step_name(s) for s in chain]
        name = names[-1]
        self._name, self._use = name, step_use(name, names.count(name))
        use = self._use
        self._session.current_step = name
        if name in hooks.frozen:
            written = read_back(self._pipeline, _of_job(hooks.written.get(use), job) or {})
            return _FrozenStep(name, _of_job(hooks.outputs.get(use), job), written)
        return step

    def _saved(self, runtime_params: Dict[str, Any]) -> Dict[str, Any]:
        """The params as a fixture holds them: a datetime a step put in a declared parameter as
        the text its replay reads."""
        saved: Dict[str, Any] = to_json_safe(read_back(self._pipeline, runtime_params))
        return copy.deepcopy(saved)

    def running(self, runtime_params: Dict[str, Any]) -> None:
        if self._name in self._hooks.capture:
            self._params_before = self._saved(runtime_params)
            self._session.paused = True  # its requests are not needed: its output is saved

    def ran(
        self,
        records: List[Any],
        runtime_params: Dict[str, Any],
        origins: Optional[List[int]],
    ) -> Optional[List[int]]:
        if self._name in self._hooks.frozen:
            return cast(Optional[List[int]], _of_job(self._hooks.origins.get(self._use), self.job))
        if self._name in self._hooks.capture:
            self._session.paused = False
            before = self._params_before
            after = self._saved(runtime_params)
            written = {k: v for k, v in after.items() if k not in before or before[k] != v}
            captured = self._hooks.captured.setdefault(self._use, {})
            captured[self.job] = (to_json_safe(records), written, origins)
        return origins


# ---------------------------------------------------------------------------
# Execution
# ---------------------------------------------------------------------------


def _as_sent(value: Any) -> Any:
    """``value`` with its dicts and lists copied, as a job message read back holds them.

    Jobs of a run shared the params' lists, so what one job appended the next one saw.
    Only containers: anything else is the test's own object.
    """
    if isinstance(value, dict):
        return {k: _as_sent(v) for k, v in cast(Dict[Any, Any], value).items()}
    if isinstance(value, list):
        return [_as_sent(item) for item in cast(List[Any], value)]
    return value


def setup_problem(exc: Optional[BaseException]) -> Optional[BaseException]:
    """The test-setup error inside a failure, if that is what it is.

    An unanswered request is a problem with the test, not a result of the
    pipeline, so it is raised to the test instead of landing in ``result.error``.
    """
    seen: Set[int] = set()
    while exc is not None and id(exc) not in seen:
        seen.add(id(exc))
        if isinstance(exc, (UnmockedCallError, FixtureError)):
            return exc
        exc = getattr(exc, "original_error", None) or exc.__cause__ or exc.__context__
    return None


def _log_job(job: JobResult, logger: Any = logger) -> None:
    """The worker's ``records_skipped`` / ``record_failed`` / ``job_dropped`` lines, so
    ``caplog`` sees them.

    In the worker's order: records skipped before a ``SkipJob``, then the drop.
    """
    for step in job.steps:
        log_skipped_records(logger, step)
        log_failed_records(logger, step)
    if job.skip_reason:
        log_job_dropped(logger, str(job.skip_reason), job.params.get("skip_extra"))


def _pipeline_targets(destination: Any, records: List[Any]) -> List[Tuple[Any, List[Any]]]:
    """The ``pipeline_destination``s among what a job would send to, with their records."""
    from reflowfy.destinations.pipeline import PipelineDestination

    found: Dict[int, Tuple[Any, List[Any]]] = {}
    for record in records:
        for target in targets_of(destination, record):
            if isinstance(target, PipelineDestination):
                found.setdefault(id(target), (target, []))[1].append(record)
    return list(found.values())


async def _would_start(destination: Any, records: List[Any]) -> None:
    """Ask, as their send would, for the runs a job's ``pipeline_destination``s start.

    For a job whose records go to the capture, not to what ``define_destination``
    returned: a pipeline destination writes nothing but a request, so a test sees it.
    An optional one that refuses its records fails alone, as in the worker.
    """
    for target, routed in _pipeline_targets(destination, records):
        try:
            await target.send(routed)
        except Exception as exc:
            if target is destination or not destination.failed_alone(target, exc, len(routed)):
                raise


async def _send(target: BaseDestination, records: List[Any], params: Dict[str, Any]) -> None:
    # Sent and closed in one loop, with this job's connection pool: a Kafka producer
    # belongs to its loop (as in ``reflowfy test`` and the worker).
    async with loop_pool_scope():
        try:
            await target.send_with_retry(records, params)
        finally:
            await target.close()


def execute(
    fork: "AbstractPipeline[Any]",
    flat: Dict[str, Any],
    plan: Callable[[], Any],
    session: Session,
    *,
    destination: Union[str, BaseDestination] = "capture",
    send: bool = True,
    limit: Optional[int] = None,
    hooks: Optional[StepHooks] = None,
    sender: Optional[Callable[[Any, List[Any], Dict[str, Any]], None]] = None,
    checked: Optional[Callable[[Any], None]] = None,
    job_logger: Any = None,
    depth: int = 0,
) -> PipelineResult:
    """Plan and run every job of a private copy of a pipeline inside ``session``.

    The one loop behind ``run_pipeline``, the fixture recorder/replayer and
    ``reflowfy test``. Stops at the first job that fails; the failure is on
    ``result.error``.

    ``sender(destination, records, job_params)`` replaces how a job's records are
    sent (``reflowfy test`` prints and health-checks); it raises to fail the job.
    ``checked(destination)`` is called for each job that ``send=False`` did not send, once
    its messages were built and its pipeline destinations asked. Before the next job, which
    may use the same instance.
    ``job_logger`` is where the skip/drop lines go (default ``reflowfy.testing``).
    ``depth`` is the run's place in a chain of started pipelines (0: started by a user).
    """
    result = PipelineResult(pipeline=fork.name, params=flat)
    watcher = _Watcher(session, hooks or StepHooks(), fork)
    refused_before = len(session.refused)  # one mock_http session can serve several runs
    capture = CaptureDestination()
    # The manager's merge, so a job sees what it would in production (a PushPipeline
    # job gets its own share, not the whole pushed `records` list).
    merge = ResolvedPlan(params=flat, jobs=None, execution_only=fork.execution_only_params)
    session.in_job = False
    session.current_step = None
    try:
        planned_jobs = iter(plan_slices(plan(), flat))
        for planned in planned_jobs:
            remaining = None if limit is None else limit - result.fetched
            if remaining is not None and remaining <= 0:
                break
            sub = planned.source
            job_params = _as_sent(merge.job_params(planned))
            job_params = own_dates(fork, job_params)
            job = JobResult(
                index=len(result.jobs),
                params=job_params,
                job_params=own_dates(fork, dict(planned.params)),
            )
            result.jobs.append(job)
            watcher.job = job.index
            session.main_sources.add(id(sub))
            patch_sources()
            starts = StartBuffer(depth=depth)
            try:
                with (
                    log_context(
                        execution_id=job_params.get("execution_id"),
                        pipeline_name=job_params.get("pipeline_name"),
                    ),
                    collect_starts(buffer=starts),
                    watching_steps(watcher),
                ):
                    # What the manager does to every job at planning: a source a worker
                    # could not rebuild (SourceRoundTripError) fails here too, and a
                    # literal credential in its config is warned about. A source that is
                    # not a BaseSource (a test double) has no descriptor to check.
                    if isinstance(sub, BaseSource):
                        descriptor = SourceFactory.serialize(sub, pipeline_name=fork.name)
                        if object_params(fork):
                            # An own source may keep the date beside its config, which holds
                            # text: run it as a worker does, rebuilt from the config.
                            session.main_sources.discard(id(sub))
                            sub = SourceFactory.from_descriptor(descriptor)
                            session.main_sources.add(id(sub))
                    fetched, job.records, job.steps, job.destination = run_job_records(
                        sub, fork, job_params, limit=remaining
                    )
                    job.skip_reason = job_params.get("skip_reason")
                    # A dropped job returns no records at all; what it fetched is
                    # still the job's input, and a fixture has to hold it.
                    raw = session.main_fetches.get(id(sub))
                    job.fetched = fetched if raw is None else to_json_safe(raw)[:remaining]
                    _log_job(job, job_logger or logger)
                    if not fork.enable_duplicate_records:
                        # The worker reads every record's key before it sends any, and a key
                        # that a record lacks fails the job.
                        for record in job.records:
                            record_identity(record, fork.dedup_key, job_params)
                    if job.records and send and sender is not None:
                        sender(job.destination, job.records, job_params)
                        job.sent = True
                    elif job.records and send:
                        if isinstance(destination, BaseDestination):
                            target = destination
                        else:
                            target = job.destination if destination == "real" else capture
                        run_coroutine_sync(_send(target, job.records, job_params))
                        if target is capture:
                            run_coroutine_sync(_would_start(job.destination, job.records))
                        job.sent = True
                    elif job.records:  # not sent: what its pipeline destinations would ask
                        # Keys, headers, URLs and JSON are built as the send would, so a
                        # dry run fails where the real send would.
                        if isinstance(job.destination, BaseDestination):
                            job.destination.check_messages(job.records)
                        run_coroutine_sync(_would_start(job.destination, job.records))
                        if checked is not None:
                            checked(job.destination)
                    if not job.skip_reason:
                        job.started_pipelines = starts.grouped()
            except Exception as exc:  # noqa: BLE001 - reported on the result
                job.error = exc
                raw = session.main_fetches.get(id(sub))
                if raw is not None:
                    job.fetched = to_json_safe(raw)[:remaining]
                if isinstance(exc, TransformationError):
                    job.steps = [s for s in exc.applied_steps if isinstance(s, AppliedStep)]
                result.error = exc
                result.jobs_not_run = _more_planned(planned_jobs)
                break
            finally:
                job.followed = list(starts.followed)
                session.in_job = session.paused = False
                session.current_step = None
                session.main_sources.discard(id(sub))
                session.main_fetches.pop(id(sub), None)
    except Exception as exc:  # noqa: BLE001 - a failure while planning
        result.error = exc
    problem = setup_problem(result.error) or next(iter(session.refused[refused_before:]), None)
    if problem is not None:
        raise problem
    return result


def _more_planned(planned_jobs: Iterator[Any]) -> bool:
    """Whether the plan holds another job after the one that failed. Planning only
    (no fetch); a plan that fails there is reported as having more."""
    try:
        return next(planned_jobs, None) is not None
    except Exception:  # its own error is not the run's
        return True


def refuse_undeclared(pipeline: AbstractPipeline[Any], params: Dict[str, Any]) -> None:
    """``ValueError`` for a parameter the pipeline does not declare, as ``reflowfy test``
    and the run route refuse it: ``limt=5`` was dropped and the test ran on the default.
    """
    problem = pipeline.undeclared_params(params)
    if problem:
        raise ValueError(f"Invalid parameters: {problem}")


def _refuse_split(value: object, what: str) -> None:
    """Refuse a dict or a string where a list of records goes.

    ``list()`` of a dict is its keys and of a string its characters: ``records={"id": 1}``
    ran one job of the record ``"id"`` and the test passed against it.
    """
    if value is None:
        return
    if isinstance(value, (str, bytes, Mapping)) or not isinstance(value, Iterable):
        hint = (
            f" (wrap one record in a list: {what}=[record])" if isinstance(value, Mapping) else ""
        )
        raise ValueError(
            f"{what} must be a list of records, got {type(cast(object, value)).__name__}{hint}"
        )


def run_pipeline(
    pipeline: PipelineRef,
    *,
    params: Optional[Dict[str, Any]] = None,
    records: Optional[List[Any]] = None,
    jobs: Optional[List[Any]] = None,
    source: Any = None,
    wrap: bool = True,
    destination: Union[str, BaseDestination] = "capture",
    send: bool = True,
    limit: Optional[int] = None,
    allow_network: bool = False,
    source_stubs: Optional[Dict[Union[type, str], List[Any]]] = None,
) -> PipelineResult:
    """Run a pipeline in a test and return what it did.

    Args:
        pipeline: A pipeline name, class or instance. The registered instance is
            never touched: the run uses a private copy.
        params: The user's parameters. Defaults are applied and the values
            validated as ``/run`` would; invalid ones raise ``ValueError``.
        records: Input for one job, replacing the pipeline's source. On a
            :class:`~reflowfy.PushPipeline` they are the pushed records instead
            (``params["records"]``), planned by the pipeline as ``/run`` would.
        jobs: Input for several jobs: a list of record lists, or of
            ``reflowfy.job(records, **params)`` for per-job params. Replaces the
            pipeline's source and job plan.
        source: A source to use instead of the pipeline's own.
        wrap: ``records``/``jobs`` are wrapped as ``{"data": record}``, the shape
            built-in sources return. Pass ``False`` to use them as they are.
        destination: ``"capture"`` (default) sends to memory. ``"real"`` sends to
            what ``define_destination`` returned. An instance sends there.
        send: ``False`` stops after ``define_destination``.
        limit: Stop after this many fetched records.
        allow_network: By default an HTTP request that no mock answers raises
            ``UnmockedCallError``. ``True`` lets it through.
        source_stubs: Records for sources a transformation fetches from itself,
            by source class or type name.

    With none of ``records``/``jobs``/``source``, the pipeline's own
    ``define_jobs``/``define_source`` plans the run.

    Returns:
        A :class:`PipelineResult`. A failing pipeline does not raise: check
        ``result.ok`` (or call ``result.raise_for_error()``).

    Example:
        >>> result = run_pipeline("orders", params={"region": "eu"},
        ...                       records=[{"id": 1, "amount": 10.0}])
        >>> assert result.ok
        >>> assert result.sent == [{"data": {"id": 1, "amount": 10.0}, "tax": 2.0}]
    """
    given = [
        name
        for name, value in (("records", records), ("jobs", jobs), ("source", source))
        if value is not None
    ]
    if len(given) > 1:
        raise ValueError(f"pass only one of records, jobs and source (got {', '.join(given)})")
    if not isinstance(destination, BaseDestination) and destination not in ("capture", "real"):
        # Anything else was taken as "capture": a test meant to send for real
        # ("reel") passed against memory.
        raise ValueError(
            f"destination must be 'capture', 'real' or a destination instance, "
            f"got {destination!r}"
        )

    _refuse_split(records, "records")
    for position, items in enumerate(jobs or []):
        if not isinstance(items, (BaseSource, PlannedJob)):
            _refuse_split(items, f"jobs[{position}]")
    fork = private_copy(resolve_pipeline(pipeline))
    pushed = isinstance(fork, PushPipeline)
    if pushed and records is not None:
        # On a PushPipeline, `records` is the pushed input: the pipeline plans it.
        params = {**(params or {}), RECORDS_PARAM: list(records)}
        records = None
        given = [name for name in given if name != "records"]
    refuse_undeclared(fork, params or {})
    user_params = dict(fork.apply_defaults(dict(params or {})))
    if given and isinstance(fork, PushPipeline) and RECORDS_PARAM not in user_params:
        # The test supplies the jobs, so there are no pushed records to plan them from.
        errors = fork.validate_params_alone(user_params)
    else:
        errors = fork.validate_parameters(user_params)
    if errors:
        raise ValueError(f"Invalid parameters: {'; '.join(errors)}")
    flat = preview_runtime_params(fork.name, plain_moments(literal_params(fork, user_params)))

    def one_job(items: Any) -> Any:
        # A source, or a `reflowfy.job(...)`, is used as it is.
        if isinstance(items, (BaseSource, PlannedJob)) or not wrap:
            return items
        data = list(items)
        return MockSource(data=data, batch_size=max(len(data), 1))

    def plan() -> Any:
        if records is not None:
            return [one_job(records)]
        if jobs is not None:
            return [one_job(items) for items in jobs]
        if source is not None:
            return source
        return refuse_unplannable(fork.define_jobs, fork.define_jobs(flat))

    def go(session: Session) -> PipelineResult:
        for source_type, stubbed in (source_stubs or {}).items():
            session.sources(source_type, stubbed)
        return execute(fork, flat, plan, session, destination=destination, send=send, limit=limit)

    with session_in_use("passthrough" if allow_network else "replay") as session:
        return go(session)
