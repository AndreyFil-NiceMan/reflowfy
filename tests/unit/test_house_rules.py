"""Rules of this codebase that a check can decide.

A rule that only stands in CLAUDE.md is forgotten sooner or later; one that is here is met at
the line that breaks it, by whoever wrote it. So a rule comes here first, and stays in prose only
when no check can decide it. A message says what to do instead, not only what is wrong.

``KNOWN`` counts the places that broke a rule before it was checked. A count only goes down: fix
one and lower it. A new place is never added.
"""

import ast
import pathlib
from collections import Counter
from typing import Callable, Dict, Iterator, List, Tuple

import pytest

from reflowfy.store.states import ExecutionState, JobState

ROOT = pathlib.Path(__file__).resolve().parents[2]
PACKAGE = ROOT / "reflowfy"

STATES = {
    value
    for states in (JobState, ExecutionState)
    for name, value in vars(states).items()
    if name.isupper() and isinstance(value, str)
}

#: Where this host's own clock is right: the time is shown, or compared with nothing stored.
HOST_CLOCK = {
    "store/db_clock.py": "host_now, the one owner",
    "analytics/queries.py": "the end of a range that the caller left open",
    "cli/commands/deploy.py": "the time of a deploy, shown only",
    "core/execution_context.py": "a preview's context, never stored",
    "observability/elastic_handler.py": "the day in a log index's name",
    "sources/elastic.py": "the one `now` that every job of a plan gets",
    "testing/fixtures.py": "when a fixture was recorded, shown only",
}


def _name(node: ast.expr) -> str:
    return getattr(node, "attr", getattr(node, "id", ""))


def _is_state(node: ast.expr) -> bool:
    return isinstance(node, ast.Constant) and node.value in STATES


def engine_shows_values(tree: ast.Module) -> Iterator[int]:
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and _name(node.func) in (
            "create_engine",
            "create_async_engine",
        ):
            if not any(k.arg == "hide_parameters" for k in node.keywords):
                yield node.lineno


def state_as_text(tree: ast.Module) -> Iterator[int]:
    for node in ast.walk(tree):
        if isinstance(node, ast.Compare):
            sides = [node.left, *node.comparators]
            if any(map(_is_state, sides)) and any(_name(s) in ("state", "status") for s in sides):
                yield node.lineno
        elif isinstance(node, ast.Assign) and _is_state(node.value):
            if any(isinstance(t, ast.Attribute) and t.attr == "state" for t in node.targets):
                yield node.lineno
        elif isinstance(node, ast.keyword) and node.arg == "state" and _is_state(node.value):
            yield node.value.lineno


def host_clock(tree: ast.Module) -> Iterator[int]:
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and _name(node.func) in ("now", "utcnow"):
            if isinstance(node.func, ast.Attribute) and _name(node.func.value) == "datetime":
                yield node.lineno


def error_text_in_answer(tree: ast.Module) -> Iterator[int]:
    """``detail=`` made of an exception's text that did not go through mask_error_text."""
    for handler in ast.walk(tree):
        if not isinstance(handler, ast.ExceptHandler) or handler.name is None:
            continue
        for node in ast.walk(handler):
            if not (isinstance(node, ast.Call) and _name(node.func) == "HTTPException"):
                continue
            for detail in (k.value for k in node.keywords if k.arg == "detail"):
                masked = {
                    id(inner)
                    for call in ast.walk(detail)
                    if isinstance(call, ast.Call) and _name(call.func) == "mask_error_text"
                    for inner in ast.walk(call)
                }
                if any(
                    isinstance(n, ast.Name) and n.id == handler.name and id(n) not in masked
                    for n in ast.walk(detail)
                ):
                    yield node.lineno


Rule = Tuple[Callable[[ast.Module], Iterator[int]], str]

RULES: Dict[str, Rule] = {
    "engine": (
        engine_shows_values,
        "pass hide_parameters=True: without it an error of the database quotes the values of the "
        "statement, which are records and credentials",
    ),
    "state": (
        state_as_text,
        "use JobState / ExecutionState of store/states.py: a state written as text is missed when "
        "the states change",
    ),
    "clock": (
        host_clock,
        "use utc_now() to write a time and database_now(db) to compare with one (store/db_clock.py): "
        "the hosts' clocks differ. A time that is only shown: say so in HOST_CLOCK",
    ),
    "answer": (
        error_text_in_answer,
        "put the text through mask_error_text (core/secrets.py): errors quote passwords and records",
    ),
}

KNOWN: Dict[Tuple[str, str], int] = {
    ("engine", "sources/sql.py"): 1,
    ("clock", "reflow_manager/system_health.py"): 1,
    ("answer", "reflow_manager/analytics_routes.py"): 3,
    ("answer", "reflow_manager/app.py"): 4,
    ("answer", "reflow_manager/dlq_routes.py"): 3,
}


def _broken() -> Dict[Tuple[str, str], List[int]]:
    found: Dict[Tuple[str, str], List[int]] = {}
    for path in sorted(PACKAGE.rglob("*.py")):
        tree, file = ast.parse(path.read_text()), path.relative_to(PACKAGE).as_posix()
        for rule, (find, _) in RULES.items():
            lines = sorted(find(tree))
            # core may not import the store's states (test_layering.py).
            allowed = file in HOST_CLOCK if rule == "clock" else False
            allowed = allowed or (rule == "state" and file.startswith("core/"))
            if lines and not allowed:
                found[rule, file] = lines
    return found


BROKEN = _broken()


@pytest.mark.parametrize("rule", RULES)
def test_no_new_place_breaks_the_rule(rule: str) -> None:
    new = [
        f"reflowfy/{file}: lines {lines}, {KNOWN.get((name, file), 0)} known"
        for (name, file), lines in BROKEN.items()
        if name == rule and len(lines) > KNOWN.get((name, file), 0)
    ]
    assert not new, f"{RULES[rule][1]}\n" + "\n".join(new)


def test_a_place_that_was_fixed_leaves_the_list() -> None:
    counts = Counter({key: len(lines) for key, lines in BROKEN.items()})
    fixed = {key: counts[key] for key, known in KNOWN.items() if counts[key] < known}
    assert not fixed, f"lower these counts in KNOWN (a 0 leaves it): {fixed}"


@pytest.mark.parametrize(
    "rule, wrong, right",
    [
        ("engine", "create_engine(url)", "create_engine(url, hide_parameters=True)"),
        ("engine", "sa.create_async_engine(url)", "sa.create_async_engine(url, hide_parameters=x)"),
        ("state", "job.state == 'failed'", "job.state == JobState.FAILED"),
        ("state", "job.state = 'failed'", "job.state = JobState.FAILED"),
        ("state", "Job(state='failed')", "Job(kind='failed')"),
        ("clock", "datetime.now(timezone.utc)", "database_now(db)"),
        ("clock", "datetime.datetime.utcnow()", "pendulum.now()"),
        (
            "answer",
            "try: f()\nexcept E as e: raise HTTPException(400, detail=str(e))",
            "try: f()\nexcept E as e: raise HTTPException(400, detail=mask_error_text(str(e)))",
        ),
        (
            "answer",
            "try: f()\nexcept E as e: raise HTTPException(400, detail=f'no: {e}')",
            "try: f()\nexcept E as e: raise HTTPException(400, detail='no')",
        ),
    ],
)
def test_the_check_tells_right_from_wrong(rule: str, wrong: str, right: str) -> None:
    find = RULES[rule][0]
    assert list(find(ast.parse(wrong)))
    assert not list(find(ast.parse(right)))
