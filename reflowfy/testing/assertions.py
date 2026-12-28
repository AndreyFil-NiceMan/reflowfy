"""Assertions about a :class:`PipelineResult` whose failures say what happened."""

import json
from typing import Any, Dict, List, Optional, Sequence, cast

from reflowfy.core.record_validation import describe_invalid, find_invalid_records
from reflowfy.core.serialization import to_json_safe
from reflowfy.testing.diff import diff_values, summarize, without_fields
from reflowfy.testing.result import PipelineResult


def assert_ok(result: PipelineResult) -> None:
    """Fail with the pipeline's own error if the run did not succeed."""
    if result.error is not None:
        raise AssertionError(
            f"pipeline '{result.pipeline}' failed: "
            f"{type(result.error).__name__}: {result.error}"
        ) from result.error


def _failed_note(result: PipelineResult) -> str:
    """What to put first when the run failed: the count asserted on was cut short by it."""
    if result.error is None:
        return ""
    return (
        f"pipeline '{result.pipeline}' failed ({type(result.error).__name__}: {result.error}), "
        "so the run stopped early: "
    )


def _sort_key(record: Any) -> str:
    """The same for equal records: key order does not count, and 2.0 is 2 as in
    :func:`diff_values`."""
    return json.dumps(_whole_numbers(record), sort_keys=True)


def _whole_numbers(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(k): _whole_numbers(v) for k, v in cast(Dict[Any, Any], value).items()}
    if isinstance(value, list):
        return [_whole_numbers(item) for item in cast(List[Any], value)]
    return int(value) if isinstance(value, float) and value.is_integer() else value


def assert_sent(
    result: PipelineResult,
    expected: List[Any],
    *,
    ordered: bool = True,
    ignore: Sequence[str] = (),
) -> None:
    """Assert the records sent to the destination, with a per-field diff on failure.

    ``ordered=False`` compares them as a bag (a step with ``concurrency`` above 1
    may deliver out of order). ``ignore`` names fields left out of the comparison,
    such as a timestamp a step stamps: a key, or a dotted path, matched at any depth.
    """
    assert_ok(result)
    want: Any = without_fields(to_json_safe(expected), ignore)
    got: Any = without_fields(to_json_safe(result.sent), ignore)
    if not ordered:
        want, got = sorted(want, key=_sort_key), sorted(got, key=_sort_key)
    lines = diff_values(want, got, "sent")
    if lines:
        raise AssertionError(
            f"pipeline '{result.pipeline}' did not send what was expected:\n{summarize(lines)}"
        )


def assert_skipped(
    result: PipelineResult, reason: Optional[str] = None, count: Optional[int] = None
) -> None:
    """Assert records were dropped with a reason (``SkipRecord``, or ``record_type``).

    With ``reason``, counts only that reason. With ``count``, the number must
    match exactly; without it, at least one record must have been skipped.
    """
    reasons = result.skip_reasons
    actual = reasons.get(reason, 0) if reason is not None else result.records_skipped
    what = f"with reason {reason!r}" if reason is not None else "with a reason"
    if count is None and actual > 0:
        return
    if count is not None and actual == count:
        return
    wanted = "at least 1" if count is None else str(count)
    raise AssertionError(
        f"{_failed_note(result)}expected {wanted} record(s) skipped {what}, got {actual}. "
        f"Skip reasons: {reasons or 'none'}"
    ) from result.error


def assert_job_dropped(result: PipelineResult, reason: Optional[str] = None) -> None:
    """Assert the pipeline dropped a job with ``SkipJob`` (for ``reason``, if given)."""
    dropped = result.jobs_dropped
    if dropped and (reason is None or reason in dropped):
        return
    what = f"for {reason!r}" if reason is not None else "(SkipJob)"
    raise AssertionError(
        f"{_failed_note(result)}expected a job dropped {what}; dropped jobs: {dropped or 'none'}"
    ) from result.error


def assert_valid_records(record_type: Any, records: List[Any]) -> None:
    """Assert every record matches ``record_type``, as ``record_type =`` on a pipeline checks.

    ``record_type`` is the type itself (``TypedRecord[Order]``) or a pipeline that
    declares one.
    """
    declared = getattr(record_type, "record_type", None)
    checked = record_type if declared is None else declared
    invalid = find_invalid_records(checked, records)
    if invalid:
        raise AssertionError(describe_invalid(invalid, len(records), checked))
