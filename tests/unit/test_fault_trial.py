"""scripts/fault_trial.py: the faults it makes."""

import ast

import pytest

from scripts.fault_trial import changed_lines, faults


@pytest.mark.parametrize(
    "source, after",
    [
        ("a < b", "(a <= b)"),
        ("a is not None", "(a is None)"),
        ("a and b", "((a) or (b))"),
        ("x = not a", "x = bool(a)"),
        ("f(1)", "pass"),
        ("n = i + 1", "n = (i - 1)"),
        ("s = 'é'; n = i - 1", "s = 'é'; n = (i + 1)"),
    ],
)
def test_one_fault_at_its_place(source: str, after: str) -> None:
    made = [fault.source.decode() for fault in faults(source.encode())]
    assert after in made
    for text in made:
        ast.parse(text)


@pytest.mark.parametrize("source", ["logger.info('x', n + 1)", "'a' + b", "x = 1", "a < b < c"])
def test_what_it_leaves_alone(source: str) -> None:
    assert not list(faults(source.encode()))


def test_git_is_given_only_the_name_of_a_release() -> None:
    with pytest.raises(SystemExit, match="No release '--output=x'"):
        changed_lines("--output=x")
