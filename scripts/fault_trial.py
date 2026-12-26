"""Do the unit tests notice small faults? Tries it on the lines changed since a release.

    uv run python scripts/fault_trial.py --since 1.3.0 [--faults 160]

Runs the unit suite once to learn which test runs which line, then makes one small fault at a
time in copies of the repository (``<`` for ``<=``, ``or`` for ``and``, a call left out, ...) and
runs the tests of that line. It prints the faults that no test noticed.

Read each one: some change nothing a user could see. The others are missing tests. For before a
release, not for every change: about 7 minutes on 4 cores for 160 faults.
"""

import argparse
import ast
import os
import random
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Iterator, NamedTuple

ROOT = Path(__file__).resolve().parents[1]
WORKERS = 4
OPPOSITE = {
    ast.Lt: "<=",
    ast.LtE: "<",
    ast.Gt: ">=",
    ast.GtE: ">",
    ast.Eq: "!=",
    ast.NotEq: "==",
    ast.Is: "is not",
    ast.IsNot: "is",
    ast.In: "not in",
    ast.NotIn: "in",
}


class Fault(NamedTuple):
    line: int
    before: str
    after: str
    source: bytes


def _fault_in(node: ast.AST) -> str | None:
    if isinstance(node, ast.Compare) and len(node.ops) == 1:
        sign = OPPOSITE[type(node.ops[0])]
        return f"({ast.unparse(node.left)} {sign} {ast.unparse(node.comparators[0])})"
    if isinstance(node, ast.BoolOp):
        other = " and " if isinstance(node.op, ast.Or) else " or "
        return "(" + other.join(f"({ast.unparse(value)})" for value in node.values) + ")"
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not):
        return f"bool({ast.unparse(node.operand)})"
    if isinstance(node, ast.Expr) and isinstance(node.value, (ast.Call, ast.Await)):
        return "pass"
    if isinstance(node, ast.BinOp) and isinstance(node.op, (ast.Add, ast.Sub)):
        if not any(
            isinstance(n, ast.Constant) and isinstance(n.value, str) for n in ast.walk(node)
        ):
            sign = "-" if isinstance(node.op, ast.Add) else "+"
            return f"({ast.unparse(node.left)} {sign} {ast.unparse(node.right)})"
    return None


def faults(source: bytes) -> Iterator[Fault]:
    tree = ast.parse(source)
    starts = [0]
    for text in source.split(b"\n"):
        starts.append(starts[-1] + len(text) + 1)
    logged = {
        id(inner)
        for node in ast.walk(tree)
        if isinstance(node, ast.Expr) and ast.unparse(node).startswith("logger.")
        for inner in ast.walk(node)
    }
    for node in ast.walk(tree):
        after = None if id(node) in logged else _fault_in(node)
        if after is None or not isinstance(node, (ast.expr, ast.stmt)):
            continue
        assert node.end_lineno is not None and node.end_col_offset is not None
        first = starts[node.lineno - 1] + node.col_offset
        last = starts[node.end_lineno - 1] + node.end_col_offset
        changed = source[:first] + after.encode() + source[last:]
        yield Fault(node.lineno, ast.unparse(node), after, changed)


def changed_lines(since: str) -> dict[str, set[int]]:
    """Per file of the package, the lines that are new since that release."""
    tags = subprocess.run(["git", "tag"], cwd=ROOT, capture_output=True, text=True, check=True)
    # Git gets the name from its own list: one like `--output=x` would be an option to it.
    release = next((tag for tag in tags.stdout.split() if tag == since), None)
    if release is None:
        raise SystemExit(f"No release {since!r} here (`git fetch --tags` gets them).")
    diff = subprocess.run(
        ["git", "diff", "-U0", "--no-renames", release, "--", "reflowfy/*.py"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    lines: dict[str, set[int]] = {}
    file = ""
    for text in diff.splitlines():
        if text.startswith("+++ "):
            file = text.removeprefix("+++ b/")
        elif text.startswith("@@"):
            start, _, count = text.split("+")[1].split(" ")[0].partition(",")
            lines.setdefault(file, set()).update(range(int(start), int(start) + int(count or 1)))
    return lines


def tests_per_line(coverage: Path) -> dict[str, dict[int, set[str]]]:
    found: dict[str, dict[int, set[str]]] = {}
    with sqlite3.connect(coverage) as db:
        rows = db.execute(
            "SELECT f.path, a.fromno, a.tono, c.context FROM arc a"
            " JOIN file f ON f.id = a.file_id JOIN context c ON c.id = a.context_id"
            " WHERE c.context != ''"
        )
        for path, start, end, test in rows:
            lines = found.setdefault(os.path.relpath(path, ROOT), {})
            for line in (start, end):
                if line > 0:
                    lines.setdefault(line, set()).add(test.split("|")[0])
    return found


def _noticed(copy: Path, file: str, fault: Fault, tests: list[str]) -> bool:
    env = {**os.environ, "PYTHONPATH": str(copy), "PYTHONDONTWRITEBYTECODE": "1"}
    env.pop("COVERAGE_FILE", None)
    target = copy / file
    original = target.read_bytes()
    target.write_bytes(fault.source)
    command = [sys.executable, "-m", "pytest", "-q", "-x", "-p", "no:cacheprovider"]
    try:
        for part in (tests[:40], tests[40:400]):  # most are noticed by the first ones
            if part:
                run = subprocess.run(
                    [*command, "--timeout=40", *part],
                    cwd=copy,
                    env=env,
                    capture_output=True,
                    timeout=300,
                )
                if run.returncode:
                    return True
        return False
    except subprocess.TimeoutExpired:
        return True
    finally:
        target.write_bytes(original)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--since", required=True, help="a release, such as 1.3.0")
    parser.add_argument("--faults", type=int, default=160)
    asked = parser.parse_args()
    lines = changed_lines(asked.since)
    with tempfile.TemporaryDirectory() as folder:
        coverage = Path(folder) / "coverage"
        suite = subprocess.run(
            [sys.executable, "-m", "pytest", "tests/unit", "-q", "-n", str(WORKERS)]
            + ["--cov=reflowfy", "--cov-branch", "--cov-context=test", "--cov-report="]
            + ["--cov-fail-under=0"],
            cwd=ROOT,
            env={**os.environ, "PYTHONPATH": str(ROOT), "COVERAGE_FILE": str(coverage)},
        )
        if suite.returncode:
            print("The unit tests must pass before a fault says anything.")
            return 2
        tests = tests_per_line(coverage)
        found = [
            (file, fault, sorted(tests[file][fault.line]))
            for file in sorted(lines.keys() & tests.keys())
            for fault in faults((ROOT / file).read_bytes())
            if fault.line in lines[file] and fault.line in tests[file]
        ]
        chosen: list[Any] = random.Random(0).sample(found, min(asked.faults, len(found)))

        def some(worker: int) -> list[Any]:
            copy = Path(folder) / str(worker)
            shutil.copytree(
                ROOT,
                copy,
                symlinks=True,
                ignore=shutil.ignore_patterns(".git", ".venv*", "ui", "graphify-out", "e2e_*"),
            )
            return [one for one in chosen[worker::WORKERS] if not _noticed(copy, *one)]

        with ThreadPoolExecutor(WORKERS) as pool:
            missed = sum(pool.map(some, range(WORKERS)), [])
    for file, fault, run in missed:
        print(f"{file}:{fault.line} ({len(run)} tests run it)\n  - {fault.before[:150]}")
        print(f"  + {fault.after[:150]}")
    print(f"{len(chosen) - len(missed)} of {len(chosen)} faults noticed ({len(found)} possible)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
