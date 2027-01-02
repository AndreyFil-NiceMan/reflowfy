"""Shared by every step of a job (transformations, record destinations, the worker).

How a step ran, how the function is called for each record (:func:`call_each_record`), how
many are in flight at once, and how the reasons records were skipped are counted. Kept in core so
destinations and the worker need not import transformations.
"""

import logging
import os
from typing import (
    Any,
    Awaitable,
    Callable,
    Dict,
    List,
    Literal,
    Mapping,
    Optional,
    Sequence,
    Union,
    cast,
)

from reflowfy.core.async_utils import (
    await_user_code,
    call_user_code,
    for_each_concurrently,
    run_in_thread,
    wait_for,
)
from reflowfy.core.exceptions import RemovedOption, SkipJob, SkipRecord, error_name
from reflowfy.core.record_templates import key_value
from reflowfy.core.secrets import mask_error_text, mask_url_passwords_in_text
from reflowfy.core.spans import add_event
from reflowfy.core.start_buffer import mark_record


class StepMode:
    """Every value of ``AppliedStep.mode``: how a reported step ran.

    Plain strings, not an Enum: they are logged, printed and written to ``--json``.
    """

    SYNC = "sync"  # a sync transformation, run in a thread
    ASYNC = "async"  # a whole-batch async transformation
    PER_RECORD = "per_record"  # @transformation(per_record=True): one call per record
    SKIPPED = "skipped"  # should_apply_transformation declined it: it did not run
    VALIDATE = "validate"  # the pipeline's record_type check (job_runner.check_record_type)
    ROUTE = "route"  # a @destination(per_record=True) choosing each record's destination

    #: What a step may be before it has run (``describe_steps``).
    LISTED = (SYNC, ASYNC, PER_RECORD)


OnError = Literal["fail", "skip"]
"""What a per-record step does with a record whose call raised: fail the job, or skip it."""

StepOnError = Literal["fail", "skip", "keep"]
"""A per-record transformation's ``on_error``: ``"keep"`` sends the rest of the job and keeps
the record, to be run again on its own (``execution.kept_records``)."""


def check_on_error(owner: str, on_error: object, *, can_keep: bool = False) -> None:
    """Raise ``ValueError`` unless ``on_error`` is ``"fail"``, ``"skip"`` or, for a
    transformation (``can_keep``), ``"keep"``."""
    allowed = ("fail", "skip", "keep") if can_keep else ("fail", "skip")
    if on_error not in allowed:
        *others, last = map(repr, allowed)
        raise ValueError(
            f"{owner}: on_error must be {', '.join(others)} or {last}, got {on_error!r}"
        )


def check_timeout(owner: str, timeout: Optional[float]) -> None:
    """Raise ``ValueError`` unless a decorator's ``timeout`` is over 0 seconds (or None)."""
    if timeout is not None and not timeout > 0:  # NaN too
        raise ValueError(f"{owner}: timeout must be > 0")


def check_concurrency(owner: str, concurrency: object) -> int:
    """Raise ``ValueError`` unless ``concurrency`` is an integer >= 1.

    Takes ``object``: a subclass's class attribute is never seen by the decorator's
    check, and 0 started no worker, so every record was dropped and the job completed.
    """
    if isinstance(concurrency, bool) or not isinstance(concurrency, int) or concurrency < 1:
        raise ValueError(f"{owner}: concurrency must be an integer >= 1, got {concurrency!r}")
    return concurrency


DEFAULT_RECORD_CONCURRENCY = 16


def default_record_concurrency() -> int:
    """``TRANSFORM_CONCURRENCY`` (records in flight per per-record step), default 16."""
    raw = os.getenv("TRANSFORM_CONCURRENCY", "")
    try:
        value = int(raw) if raw.strip() else DEFAULT_RECORD_CONCURRENCY
    except ValueError:
        raise ValueError(f"TRANSFORM_CONCURRENCY must be an integer, got {raw!r}") from None
    if value < 1:
        raise ValueError(f"TRANSFORM_CONCURRENCY must be >= 1, got {value}")
    return value


def can_be_key(value: object) -> bool:
    """Whether ``value`` can be a dict's key: a step may raise ``KeyError([...])``, and looking
    that up in a record raises an error of its own."""
    try:
        hash(value)
    except TypeError:
        return False
    return True


def wrapped_key_hint(error: BaseException, record: Any) -> str:
    """``" ('amount' is under record['data'])"`` for a ``KeyError`` on a source's record.

    Sources wrap what they fetch as ``{"data": item}``, so ``record["amount"]`` is the
    common mistake. ``""`` for any other failure. It names the key, never a value.
    """
    if not isinstance(error, KeyError) or len(error.args) != 1 or not isinstance(record, dict):
        return ""
    key = error.args[0]
    if not can_be_key(key):
        return ""
    fetched: Any = cast(Dict[str, Any], record).get("data")
    if key in record or not isinstance(fetched, dict) or key not in fetched:
        return ""
    return f" ({key!r} is under record['data'], where a source puts what it fetched)"


MAX_KEY_LENGTH = 200
"""How much of a record's ``record_key`` its name shows."""


def record_name(field: Optional[str], *records: Any) -> Optional[str]:
    """``"order_id 123"``: a pipeline's ``record_key`` and its value on the first of
    ``records`` that has it, a password in a URL masked. None without one, or when no record does.
    """
    if field is not None:
        for record in records:
            value = key_value(record, field)
            if value is not None:
                # Before the cut: half a URL with a password no longer looks like one.
                return f"{field} {(mask_error_text(value) or '')[:MAX_KEY_LENGTH]}"
    return None


MAX_SKIP_REASONS = 20
"""Distinct ``SkipRecord`` reasons kept per step; the rest are counted as ``OTHER_SKIP_REASON``."""
MAX_SKIP_REASON_LENGTH = 200
OTHER_SKIP_REASON = "(other reasons)"


def count_skip_reason(reasons: Dict[str, int], reason: str, times: int = 1) -> None:
    """Add ``times`` skips for ``reason`` to ``reasons``, keeping the dict bounded."""
    # Masked before the cut: half a URL has no `@` to tell its password by.
    reason = (mask_url_passwords_in_text(reason) or "")[:MAX_SKIP_REASON_LENGTH] or "(no reason)"
    if reason not in reasons and len(reasons) >= MAX_SKIP_REASONS:
        reason = OTHER_SKIP_REASON
    reasons[reason] = reasons.get(reason, 0) + times


def top_skip_reasons(reasons: Dict[str, int], limit: int = 3) -> str:
    """``"user inactive" x3, "no email" x1`` — the most frequent reasons, for one log line."""
    top = sorted(reasons.items(), key=lambda item: -item[1])[:limit]
    more = len(reasons) - len(top)
    text = ", ".join(f"{reason!r} x{times}" for reason, times in top)
    return f"{text}, +{more} more" if more > 0 else text


# Attributes every LogRecord has: an ``extra=`` key among them makes
# ``Logger.makeRecord`` raise ("Attempt to overwrite ..."), which would fail the job.
_LOG_RECORD_ATTRS = frozenset(logging.LogRecord("", 0, "", 0, "", (), None).__dict__) | {
    "message",
    "asctime",
    "taskName",
}


#: LogRecord attribute naming extra fields the text log format shows (see TextFormatter).
TEXT_FIELDS = "_text_fields"


def skip_log_extra(
    user_extra: Optional[Mapping[str, Any]], framework: Mapping[str, Any]
) -> Dict[str, Any]:
    """Merge a ``SkipJob``/``SkipRecord``'s ``extra`` with the framework's fields.

    The framework's fields (``event``, ``skip_reason``, …) keep their names, so the
    line is found by the usual queries. A user key that clashes with one of them, or
    with a LogRecord attribute (``message``, ``name``, ``args``…, which would make
    the log call raise), is kept as ``labels.<key>`` instead of being lost.
    """
    merged: Dict[str, Any] = {}
    for key, value in (user_extra or {}).items():
        name = str(key)
        if name in framework or name in _LOG_RECORD_ATTRS or name.startswith("_"):
            name = f"labels.{name.lstrip('_') or 'extra'}"
        merged[name] = value
    # The text log format shows only a few context fields: it names these too, so a
    # LOG_JSON=false line (reflowfy test's) shows the user's fields. JSON skips "_" keys.
    if merged:
        merged[TEXT_FIELDS] = tuple(merged)
    merged.update(framework)
    return merged


def log_record_skipped(
    log: Any, step: str, index: int, reason: str, extra: Mapping[str, Any]
) -> None:
    """The ``record_skipped`` line for one record dropped by ``SkipRecord(extra=...)``.

    Only a skip that carries ``extra`` gets one: the per-step ``records_skipped``
    line already counts the others, and a line per record is volume.
    """
    if not extra:
        return
    log.info(
        "%s skipped record %d (%s)",
        step,
        index,
        reason,
        extra=skip_log_extra(
            extra,
            {
                "event": "record_skipped",
                "transformation": step,
                "record_index": index,
                "skip_reason": reason,
            },
        ),
    )


class Skipped:
    """A record a per-record step dropped, and why."""

    def __init__(self, reason: str):
        self.reason = reason


class Failed:
    """A record whose call raised, set aside with ``on_error="keep"``."""

    def __init__(self, error: Exception):
        self.error = error


MAX_KEPT_PER_JOB = 100
"""Failed records one job may keep; with more the job fails, as with ``on_error="fail"``."""


async def await_within(
    timeout: Optional[float], call: Callable[..., Awaitable[Any]], *args: Any
) -> Any:
    """Await a pipeline's ``async def``, for ``timeout`` seconds at most (None: no limit)."""
    if timeout is None:
        return await await_user_code(call(*args))
    return await wait_for(lambda: await_user_code(call(*args)), timeout)


async def call_each_record(
    records: List[Any],
    call: Callable[[Any], Any],
    *,
    concurrency: Optional[int],
    accept: Callable[[int, Any], Any],
    fail: Callable[[int, Exception], Exception],
    on_error: StepOnError,
    step: str,
    log: Any,
    positions: Optional[Sequence[int]] = None,
    origins: Optional[Sequence[int]] = None,
) -> List[Any]:
    """What ``call`` gave for each of ``records``, in their order, or why it was :class:`Skipped`
    or :class:`Failed`.

    ``concurrency`` records at once when ``call`` is async; None when it is not: the
    records go one after another, in one thread (off the event loop, which the worker's
    Kafka heartbeat needs).

    A record is skipped by ``SkipRecord``, and by any other exception with
    ``on_error="skip"``; with ``"keep"`` it is :class:`Failed`, for up to
    ``MAX_KEPT_PER_JOB`` records; else the first one that raised ends the step with the error
    ``fail(index, exc)`` makes. ``accept(index, result)`` gives what to keep of a result; what
    it raises is a bug of the step, not a bad record, so ``on_error`` does not apply. A
    ``SkipJob`` takes along what was skipped, and what failed, before it.

    ``positions``: where ``records`` sit in the job, for reports, when they are a part of it.
    ``origins``: which of the job's records each came from, for what a call asks to start.
    """
    results: List[Any] = [None] * len(records)
    kept = 0

    def raised(index: int, exc: Exception) -> Union[Skipped, Failed]:
        nonlocal kept
        position = index if positions is None else positions[index]
        if isinstance(exc, SkipRecord):
            log_record_skipped(log, step, position, str(exc), exc.extra)
            return Skipped(str(exc))
        add_event("record_failed", record_index=position, error_type=type(exc).__name__)
        if on_error == "skip":
            # The type, not the message: a message can carry record values, and
            # reasons are counted.
            return Skipped(error_name(exc))
        if on_error == "keep":
            kept += 1  # on one thread: the event loop's, or the sync step's
            if kept <= MAX_KEPT_PER_JOB:
                return Failed(exc)
        raise fail(index, exc) from exc

    async def call_one(index: int, record: Any) -> None:
        if origins is not None:
            mark_record(origins[index])
        try:
            result = await call(record)
        except (SkipJob, RemovedOption):
            raise
        except Exception as exc:
            results[index] = raised(index, exc)
        else:
            results[index] = accept(index, result)

    def call_all() -> None:
        for index, record in enumerate(records):
            if origins is not None:
                mark_record(origins[index])
            try:
                result = call_user_code(call, record)
            except (SkipJob, RemovedOption):
                raise
            except Exception as exc:
                results[index] = raised(index, exc)
            else:
                results[index] = accept(index, result)

    try:
        if concurrency is None:
            await run_in_thread(call_all)
        else:
            await for_each_concurrently(records, concurrency, call_one)
    except SkipJob as drop:
        for result in results:
            if isinstance(result, Skipped):
                count_skip_reason(drop.step_skip_reasons, result.reason)
        # This step's alone: one that it called has records of its own.
        drop.step_failures = [
            fail(at, result.error)
            for at, result in enumerate(results)
            if isinstance(result, Failed)
        ]
        raise
    return results
