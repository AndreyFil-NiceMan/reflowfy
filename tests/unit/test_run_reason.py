"""core.run_reason: the one rule for the reason a run is started with."""

import pytest
from pydantic import TypeAdapter, ValidationError

from reflowfy.core.run_reason import MAX_REASON_LENGTH, RunReason, merge_reasons

_ADAPTER = TypeAdapter(RunReason)


@pytest.mark.parametrize(
    "given, kept",
    [
        (None, None),
        ("", None),
        (" \n ", None),
        ("  audit ", "audit"),
        ("see https://ann:s3cret@h/f", "see https://ann:***@h/f"),
        (f" {'x' * MAX_REASON_LENGTH} ", "x" * MAX_REASON_LENGTH),
    ],
)
def test_a_reason_is_trimmed_and_a_blank_one_is_none(given, kept):
    assert _ADAPTER.validate_python(given) == kept


def test_a_reason_kept_is_accepted_again_as_it_is():
    """The API checks it, then the manager does: a mask longer than the password must fit."""
    start = "https://a:p@h/"
    kept = _ADAPTER.validate_python(start + "x" * (MAX_REASON_LENGTH - len(start)))
    assert kept is not None and kept.startswith("https://a:***@h/")
    assert len(kept) == MAX_REASON_LENGTH
    assert _ADAPTER.validate_python(kept) == kept


def test_a_reason_past_the_limit_or_not_text_is_refused():
    for bad in ("x" * (MAX_REASON_LENGTH + 1), 5):
        with pytest.raises(ValidationError):
            _ADAPTER.validate_python(bad)


def test_merged_reasons_are_distinct_in_order_and_fit_the_limit():
    assert merge_reasons([]) is None
    assert merge_reasons([None, None]) is None
    assert merge_reasons(["b", None, "a", "b"]) == "b; a"
    merged = merge_reasons(["a" * 300, "b" * 300])
    assert merged is not None
    assert len(merged) == MAX_REASON_LENGTH and merged.endswith("b…")
