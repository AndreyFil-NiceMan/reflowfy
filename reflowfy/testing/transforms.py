"""Testing one transformation on its own, and building its inputs."""

from typing import Any, Dict, List, NamedTuple, Optional, Tuple, cast

from reflowfy.core.async_utils import run_coroutine_sync
from reflowfy.core.types import Record, Records, wrap_as_record
from reflowfy.execution.kept_records import KeptRecord
from reflowfy.execution.transformation_runner import (
    AppliedStep,
    apply_transformations_iteratively_async,
)


class _OneStep:
    """The least a pipeline has to be for the transformation runner: one step."""

    validate_steps = False

    def __init__(self, step: Any) -> None:
        self.name = str(getattr(step, "name", "") or "test")
        self._step = step

    def define_transformations(
        self, records: List[Any], runtime_params: Dict[str, Any]
    ) -> List[Any]:
        return [self._step]


def run_step(
    step: Any, records: List[Any], runtime_params: Dict[str, Any]
) -> Tuple[List[Any], AppliedStep]:
    """Run one transformation instance exactly as a job would run it."""
    out, applied = run_coroutine_sync(
        apply_transformations_iteratively_async(_OneStep(step), records, runtime_params)
    )
    return out, applied[0]


class _Output(NamedTuple):
    records: List[Any]
    skip_reasons: Dict[str, int]
    """``SkipRecord`` reason -> records dropped for it (per-record steps only)."""


class StepResult(_Output):
    """What one transformation returned. Unpacks as ``records, skip_reasons``."""

    failed_records: Tuple[KeptRecord, ...] = ()
    """The records it failed on and set aside (``on_error="keep"``)."""


def apply_transformation(
    transformation: Any, records: List[Any], params: Optional[Dict[str, Any]] = None
) -> StepResult:
    """Run one transformation the way the worker runs it, and return its output.

    ``transformation`` is an instance, or the class ``@transformation`` returns
    (it is instantiated for you). Sync,
    async and per-record steps all work: a per-record step runs with its real
    concurrency, ``None`` drops a record and ``SkipRecord`` drops it with a reason.

    Outside calls are answered by ``mock_http``; with none active, a request no mock
    answers raises ``UnmockedCallError`` (the network is never reached).

    A failure raises ``TransformationError``, as it does in a job, with the cause
    on ``.original_error`` and the record on ``.culprit_record``. ``SkipJob`` is
    raised as it is. With ``on_error="keep"`` a record that fails raises nothing: it is
    left out of the records and is in ``.failed_records`` of what this returns, unless every
    record or more than a job may keep failed.

    Example:
        >>> out, skips = apply_transformation(add_tax, make_records([{"amount": 10.0}]),
        ...                                   params={"region": "eu"})
        >>> assert out[0]["tax"] == 2.0
    """
    from reflowfy.testing.cassette import Session, activate, current_session
    from reflowfy.testing.runner import setup_problem

    step = transformation() if isinstance(transformation, type) else transformation
    session = current_session()
    # Not inside mock_http (or run_pipeline): a replay session of its own, so a request
    # no mock answers raises UnmockedCallError. It used to go out to the real host,
    # which the docs say a test never does by accident.
    own = Session("replay") if session is None else None
    active = own if own is not None else cast(Session, session)
    refused_before = len(active.refused)
    try:
        if own is not None:
            with activate(own):
                out, applied = run_step(step, records, dict(params or {}))
        else:
            out, applied = run_step(step, records, dict(params or {}))
    except Exception as exc:
        problem = setup_problem(exc)
        if problem is not None:  # a test-setup problem, raised as run_pipeline does
            raise problem from None
        raise
    # One the step swallowed (on_error="skip", its own try) is still the test's problem.
    for refusal in active.refused[refused_before:]:
        raise refusal
    result = StepResult(out, dict(applied.skip_reasons or {}))
    result.failed_records = applied.kept
    return result


def record(data: Any, **extra: Any) -> Record:
    """One record shaped the way built-in sources return it: ``{"data": data}``.

    Keywords become top-level keys beside ``data``, where transformations usually
    add theirs: ``record({"id": 1}, tax=2.0)`` is ``{"data": {"id": 1}, "tax": 2.0}``.
    """
    wrapped = wrap_as_record(data)
    wrapped.update(extra)
    return wrapped


def make_records(items: List[Any]) -> Records:
    """Wrap each item as ``{"data": item}``, as a source would."""
    return [wrap_as_record(item) for item in items]
