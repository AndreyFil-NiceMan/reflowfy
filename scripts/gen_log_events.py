"""Write "Events by module" in ``docs/logging.md`` from the ``event`` of every log call.

Run it after adding, moving or renaming one::

    uv run python scripts/gen_log_events.py          # rewrite the list
    uv run python scripts/gen_log_events.py --check  # exit 1 if it is out of date

``tests/unit/test_log_events.py`` fails while the committed list differs from what this
writes. The names are read from the source, never by importing it; one this cannot read is
an error, so none is left out in silence.
"""

import argparse
import ast
import re
import sys
from pathlib import Path
from typing import Dict, Iterator, List, Set

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "reflowfy"
OUTPUT = ROOT / "docs" / "logging.md"
BEGIN = "<!-- Written by scripts/gen_log_events.py: do not edit. -->\n"
END = "<!-- end of the events -->\n"

_NAME = re.compile(r"[a-z0-9_]+")


def _event_values(tree: ast.AST) -> Iterator[ast.expr]:
    """What each ``{"event": ...}`` of a module holds."""
    for node in ast.walk(tree):
        if isinstance(node, ast.Dict):
            for key, value in zip(node.keys, node.values):
                if isinstance(key, ast.Constant) and key.value == "event":
                    yield value


def _passed(tree: ast.AST, name: str) -> Iterator[ast.expr]:
    """What the module's calls pass as the parameter ``name`` of its own functions."""
    for function in ast.walk(tree):
        if not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        names = [argument.arg for argument in function.args.args]
        if name not in names:
            continue
        position = names.index(name)
        for call in ast.walk(tree):
            if isinstance(call, ast.Call) and getattr(call.func, "id", None) == function.name:
                yield from (k.value for k in call.keywords if k.arg == name)
                yield from call.args[position : position + 1]


def _class_values(tree: ast.AST, attribute: str) -> Iterator[ast.expr]:
    """What the module's classes set ``attribute`` to."""
    for owner in ast.walk(tree):
        if not isinstance(owner, ast.ClassDef):
            continue
        for line in owner.body:
            if isinstance(line, ast.Assign):
                targets = line.targets
            elif isinstance(line, ast.AnnAssign):
                targets = [line.target]
            else:
                continue
            if line.value and any(getattr(t, "id", None) == attribute for t in targets):
                yield line.value


def events_by_module(package: Path) -> Dict[str, List[str]]:
    """Each module of ``package`` that names an event, and the names it does. One held by a
    class attribute (``self.error_event``) is the module's that sets it."""
    trees = {
        path.relative_to(package).as_posix(): ast.parse(path.read_text())
        for path in sorted(package.rglob("*.py"))
    }
    found: Dict[str, Set[str]] = {module: set() for module in trees}
    attributes: Set[str] = set()

    def keep(module: str, value: ast.expr) -> None:
        if not isinstance(value, ast.Constant) or not isinstance(value.value, str):
            raise ValueError(f"{module}:{value.lineno}: cannot read this event's name")
        if _NAME.fullmatch(value.value):  # "event" is a key of other dicts too
            found[module].add(value.value)

    for module, tree in trees.items():
        for value in _event_values(tree):
            if isinstance(value, ast.Attribute):
                attributes.add(value.attr)
                continue
            passed = list(_passed(tree, value.id)) if isinstance(value, ast.Name) else []
            for one in passed or [value]:
                keep(module, one)
    for module, tree in trees.items():
        for attribute in attributes:
            for value in _class_values(tree, attribute):
                keep(module, value)
    return {module: sorted(names) for module, names in found.items() if names}


def with_events(text: str, events: Dict[str, List[str]]) -> str:
    """The page ``text`` with ``events`` between its two marks."""
    before, _, rest = text.partition(BEGIN)
    _, _, after = rest.partition(END)
    lines = [
        f"- `{module}`: {', '.join(f'`{name}`' for name in names)}\n"
        for module, names in events.items()
    ]
    return "".join([before, BEGIN, "\n", *lines, "\n", END, after])


def main(argv: List[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--check", action="store_true", help="exit 1 if the list is stale")
    args = parser.parse_args(argv)
    text = OUTPUT.read_text()
    written = with_events(text, events_by_module(PACKAGE))
    if args.check:
        if text != written:
            print(f"{OUTPUT.name} is out of date: run {Path(__file__).name}")
            return 1
        return 0
    OUTPUT.write_text(written)
    print(f"wrote {OUTPUT.name}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
