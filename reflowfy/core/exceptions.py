"""Public exception types for user pipeline code.

Import from the package root::

    from reflowfy import PipelineError

    def define_destination(self, records, runtime_params):
        if not records:
            raise PipelineError("nothing to send")
"""

from contextlib import contextmanager
from typing import Any, ClassVar, Dict, Generator, List, Mapping, Optional


class PipelineError(Exception):
    """Raised by a pipeline step.

    Raise this from any ``define_*`` hook to fail the job deliberately. The
    framework also wraps unexpected errors escaping a hook in one of these, with
    ``original_error`` set to the underlying cause.

    Attributes:
        original_error: The wrapped exception, or None if raised directly.
    """

    #: A wrapper: a failed job is counted under ``original_error`` (:func:`failure_type`).
    counted_as_cause: ClassVar[bool] = True

    def __init__(self, message: str, original_error: Optional[Exception] = None) -> None:
        self.original_error = original_error
        super().__init__(message)


@contextmanager
def pipeline_step(step: str, pipeline_name: str) -> Generator[None, None, None]:
    """Re-raise an error from a user hook as a :class:`PipelineError` naming the step.

    Errors that already identify their own step (``PipelineError``,
    ``TransformationError``) pass through untouched, as does
    ``NotImplementedError`` — an unimplemented hook is a framework contract
    error, not a failure of the user's code.
    """
    try:
        yield
    except (PipelineError, TransformationError, NotImplementedError):
        raise
    except Exception as exc:
        raise PipelineError(
            f"{step} of pipeline '{pipeline_name}' raised {type(exc).__name__}: {exc}",
            original_error=exc,
        ) from exc


class UserCodeError(RuntimeError):
    """Pipeline code let an exception out that Python or asyncio gives a meaning of its own.

    - ``StopIteration`` leaving a thread is never delivered to the coroutine awaiting it
      (Python 3.11 and 3.12: the job waited for ever).
    - ``SystemExit`` (``sys.exit()``) and ``KeyboardInterrupt`` end the process.
    - ``CancelledError`` (a helper task or a future the code cancelled) reads as the worker
      being stopped.

    The last two killed the worker, and the next one that took the job. Each is raised as
    this error instead, with the original as its cause: an ordinary failure, counted under
    the original's type.
    """

    counted_as_cause: ClassVar[bool] = True

    def __init__(self, error: BaseException) -> None:
        self.original_error = error
        hint = ""
        if isinstance(error, StopIteration):
            hint = " (a next() that found nothing? use next(iterator, default))"
        super().__init__(f"{error!r} escaped from the pipeline's code{hint}")


class JobTimeoutError(TimeoutError):
    """The job ran longer than ``JOB_TIMEOUT_SECONDS``. A ``TimeoutError``: ``job_retry``
    retries it unless the pipeline names it in ``never_retry``."""


class ForcedExit(SystemExit):
    """The process itself is ending now (a worker's second SIGTERM), whatever code the
    signal interrupted: never taken for a pipeline's ``sys.exit()``."""


def failure_type(error: BaseException) -> str:
    """The class a failed job is counted under: the cause a framework wrapper hid.

    ``pipeline_step`` wraps what escapes a hook in a plain ``PipelineError`` naming the
    step, the transformation runner wraps a step's error in a ``TransformationError``
    and a per-record destination its function's in a ``RecordDestinationError``. So a
    failing source was counted as ``PipelineError`` and a ``ValueError`` in a step as
    ``TransformationError`` rather than what they were (stats ``error_type``,
    ``error_history``, ``reflowfy_jobs_failed_total``). A wrapper is one whose class
    sets ``counted_as_cause`` itself; a subclass (``StepOutputError``,
    ``RecordValidationError``) is an error of its own and is kept as it is.
    """
    seen = 0
    while "counted_as_cause" in type(error).__dict__ and seen < 10:
        cause = getattr(error, "original_error", None)
        if not isinstance(cause, BaseException):
            break
        error, seen = cause, seen + 1
    return type(error).__name__


def error_name(error: BaseException) -> str:
    """The class name to report ``error`` under: what a :class:`UserCodeError` hid, else its
    own. For reasons that are counted: never the message."""
    return failure_type(error) if isinstance(error, UserCodeError) else type(error).__name__


class RemovedOption(TypeError):
    """A call passes an option this release no longer has. About the code, not about a record:
    ``on_error="skip"`` does not skip it, or every record would be dropped after an upgrade."""


class SkipJob(PipelineError):
    """Raise from any hook (or a transformation) to drop the current job.

    The job stops before its destination write and is recorded as completed
    with zero records — nothing is sent, nothing fails::

        def define_destination(self, records, runtime_params):
            if not [r for r in records if r["status"] == "ready"]:
                raise SkipJob("nothing ready yet")

    ``extra`` adds fields to the ``job_dropped`` log line, as ``extra=`` does on a
    reflowfy logger call (the job's execution_id/job_id/pipeline_name are already
    bound)::

        raise SkipJob("tenant disabled", extra={"tenant": params["tenant"]})

    Attributes:
        extra: Fields for the ``job_dropped`` log line (logs only: not stored on the
            job's ``stats``, not a metric label).
        applied_steps: Filled in by the framework: the steps that ran before the job
            was dropped, so records they skipped (``SkipRecord``) are still reported
            beside the drop.
        step_skip_reasons: Filled in by the framework: ``SkipRecord`` reasons of
            records that finished in the per-record step the ``SkipJob`` came from,
            before it stopped that step.
        step_failures: Filled in by the framework: the records that step had failed on by
            then, to be set aside (``on_error="keep"``).
    """

    def __init__(
        self,
        message: str,
        original_error: Optional[Exception] = None,
        *,
        extra: Optional[Mapping[str, Any]] = None,
    ) -> None:
        super().__init__(message, original_error)
        self.extra: Dict[str, Any] = dict(extra or {})
        self.applied_steps: List[Any] = []
        self.step_skip_reasons: Dict[str, int] = {}
        self.step_failures: List[Exception] = []


class SkipRecord(PipelineError):
    """Raise from a per-record transformation to drop that one record.

    The rest of the job carries on. Unlike returning ``None`` (a silent drop, like
    a filter), the reason is kept: logged, stored on the job's ``stats``
    (``records_skipped`` / ``record_skip_reasons``) and counted as
    ``reflowfy_records_skipped_total``::

        @transformation("enrich_user", per_record=True)
        async def enrich_user(record, runtime_params):
            user = await fetch_user(record["user_id"])
            if not user["active"]:
                raise SkipRecord("user inactive")
            return {**record, "user": user}

    Keep the reason a short, fixed phrase rather than one built from the record:
    reasons are counted, so ``"user inactive"`` groups and ``f"user {id} inactive"``
    does not. Only a per-record transformation can skip a record; anywhere else
    there is no single record to drop, and it fails the job saying so.

    ``extra`` logs this one record's skip, with those fields, as ``extra=`` does on a
    reflowfy logger call — the place for what varies per record::

        raise SkipRecord("user inactive", extra={"user_id": record["user_id"]})

    Without ``extra`` a skip is only counted in the step's ``records_skipped`` line;
    with it, each such record also gets a ``record_skipped`` info line (one per
    record: mind the volume). The fields go to logs only, never to the job's
    ``stats`` or a metric label, so an ID is fine there. Don't put credentials or
    whole records in them.

    Attributes:
        extra: Fields for the ``record_skipped`` log line.
    """

    def __init__(
        self,
        message: str,
        original_error: Optional[Exception] = None,
        *,
        extra: Optional[Mapping[str, Any]] = None,
    ) -> None:
        super().__init__(message, original_error)
        self.extra: Dict[str, Any] = dict(extra or {})


class RecordValidationError(PipelineError):
    """Fetched records do not match the pipeline's ``record_type``.

    Raised right after ``source.fetch`` when ``on_invalid_record = "fail"`` (the
    default), so bad source data fails the job before any transformation runs.
    The message names positions and fields, never values::

        record 3 of 50 does not match TypedRecord[Order]: data.amount: missing

    Attributes:
        invalid: 0-based record index -> what is wrong with it (``"data.amount: missing"``).
        total: How many records were checked.
    """

    def __init__(self, message: str, invalid: Dict[int, str], total: int) -> None:
        self.invalid = invalid
        self.total = total
        super().__init__(message)


class RecordRateStopped(PipelineError):
    """The execution ended (cancelled or failed) while this job was waiting for tokens.

    Its record bucket is gone, so nothing more may be sent: the job stops and ends
    ``cancelled``. A :class:`PipelineError`, so no step retry or ``job_retry`` retries it.
    """


# ----- connector and step errors ---------------------------------------------------
# Defined here, at the bottom of the package, so core (pipeline_step, job_retry's
# defaults) can name them without importing the connectors. The module each used to
# live in re-exports it.


class SourceError(Exception):
    """Raised when a source operation fails."""

    def __init__(
        self, source_type: str, message: str, original_error: Exception | None = None
    ) -> None:
        # original_error had no default: SourceError("api", "HTTP 500") raised a
        # TypeError, which job_retry never retries, in place of the SourceError.
        self.source_type = source_type
        self.message = message
        self.original_error = original_error
        super().__init__(f"Source '{source_type}' error: {message}")


class DestinationError(Exception):
    """Raised when a destination operation fails. ``send_with_retry`` retries it.

    ``retry_after``: seconds the server asked to wait before the next attempt
    (HTTP ``Retry-After``), or None.
    ``retried_by``: the destination whose send already used up its retries on this error.
    """

    retried_by: Optional[object] = None

    def __init__(
        self,
        destination_type: str,
        message: str,
        original_error: Optional[Exception] = None,
        retry_after: Optional[float] = None,
    ):
        self.destination_type = destination_type
        self.original_error = original_error
        self.retry_after = retry_after
        self.reason = message
        super().__init__(f"Destination '{destination_type}' error: {message}")


class DestinationUnhealthy(DestinationError):
    """The destination's health check failed, so nothing was sent to it."""

    def __init__(self, message: str) -> None:
        super().__init__("health_check", message)
        self.args = (message,)  # the message names the destination itself


class PermanentDestinationError(DestinationError):
    """A destination failure that sending again cannot fix, so it is not retried.

    For example an HTTP 4xx other than 408/425/429: the request itself is wrong
    (bad URL, rejected payload, missing permission). The job fails at once instead
    of after every retry.
    """


class TransformationError(Exception):
    """Raised when a transformation fails.

    Carries enough context to say *where* in the chain the failure happened and
    *which* record caused it, so callers can report it without re-running any
    user code.

    Attributes:
        transformation_name: The transformation that raised.
        original_error: The underlying exception, if any.
        step_index: 0-based position in the applied chain, or None if unknown.
        records_in: How many records this step received, or None if unknown.
        culprit_index: Index of the implicated record, or None if not identified.
        culprit_record: The implicated record itself, or None.
        culprit_key: What the pipeline's ``record_key`` calls it (``order_id 123``), or None.
        applied_steps: The steps that succeeded before this one, in order.
    """

    #: A wrapper: a failed job is counted under ``original_error`` (:func:`failure_type`).
    counted_as_cause: ClassVar[bool] = True

    def __init__(
        self,
        transformation_name: str,
        message: str,
        original_error: Optional[Exception] = None,
        step_index: Optional[int] = None,
        records_in: Optional[int] = None,
        culprit_index: Optional[int] = None,
        culprit_record: Optional[Any] = None,
        culprit_key: Optional[str] = None,
        applied_steps: Optional[List[Any]] = None,
    ):
        self.transformation_name = transformation_name
        self.original_error = original_error
        self.step_index = step_index
        self.records_in = records_in
        self.culprit_index = culprit_index
        self.culprit_record = culprit_record
        self.culprit_key = culprit_key
        self.applied_steps: List[Any] = applied_steps or []
        super().__init__(f"Transformation '{transformation_name}' failed: {message}")


class StepOutputError(TransformationError):
    """A transformation returned records that do not match its own return type.

    Raised after the step when the pipeline sets ``validate_steps = True``. It is a
    bug in that step, not bad input, so it always fails the job — whatever
    ``on_invalid_record`` says — and is counted under its own ``error_type``.
    """
