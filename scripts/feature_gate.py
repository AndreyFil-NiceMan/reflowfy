#!/usr/bin/env python3
"""Feature gates: what an agent must pass before it may finish or push a feature.

A *gate* is a set of real checks. Passing one writes a stamp in ``.feature-gates/``
tied to a fingerprint of every file changed since the base branch, so any later
edit makes every stamp stale and the gates must be passed again on the final code.

Coverage is proved through a coverage map, ``docs/features/<feature>.toml``: every
changed source file is listed in a ``[[cover]]`` entry with the unit, e2e and
distributed tests that cover it, and each kind includes a test the diff added or
changed. The unit gate also requires every changed line under reflowfy/ to be run
(and each changed branch taken both ways) by the unit suite.

    python3 scripts/feature_gate.py status             # what is required, what is stale
  Before the user's approval:
    python3 scripts/feature_gate.py run quality        # ruff, black, pyright, mypy
    python3 scripts/feature_gate.py run ponytail --notes <file>   # record the /ponytail-review
    python3 scripts/feature_gate.py run review         # independent reviewer (claude -p, read-only)
  The user approves: a message from them that starts with `approve` (UserPromptSubmit hook).
  No test runs before that, and a change outside tests/ needs approving again.
  After it:
    python3 scripts/feature_gate.py run unit           # unit suite, mapped tests, changed-line coverage
    python3 scripts/feature_gate.py run e2e            # mapped tests/e2e tests, Docker stack
    python3 scripts/feature_gate.py run e2e-dist       # mapped distributed tests, live stack
    python3 scripts/feature_gate.py run docs --pages docs/x.md,...   # pages changed in reflowfy-docs
    python3 scripts/feature_gate.py run docs --none "<why no docs change>"
    python3 scripts/feature_gate.py run all            # quality+review before approval, tests after
    python3 scripts/feature_gate.py verify             # exit 1 listing what is missing
    python3 scripts/feature_gate.py check              # verify minus stamps (the diff checks only)
    python3 scripts/feature_gate.py install-git-hook   # git pre-push runs verify (any tool)

The hooks in .claude/settings.json call ``hook-edit``, ``hook-bash``, ``hook-stop`` and
``hook-prompt``.
Workflow: docs/feature-workflow.md. Stdlib only; runs on the system python3 (3.11+).

Settings (environment, set by the user in .claude/settings.json ``env``, never by an agent):
  REFLOWFY_REQUIRED_GATES       comma list, default all: quality,ponytail,review,approval,
                                unit,e2e,e2e-dist,docs
  REFLOWFY_DOCS_DIR             reflowfy-docs clone for the docs gate, default ../reflowfy-docs
  REFLOWFY_REVIEW_MODEL         model for the review gate's reviewer, default the CLI's
  REFLOWFY_GATE_BASE            base ref to diff against, default merge-base with origin/main
  REFLOWFY_GATE_ALLOW_MARKERS=1 allow added skip/xfail/type: ignore/noqa/no-cover markers
  REFLOWFY_GATE_ALLOW_CONFIG=1  allow changes to pyproject's [tool.*] check settings
  REFLOWFY_GATE_MAX_BLOCKS      Stop blocks in a row before letting the agent stop, default 3
"""

from __future__ import annotations

import ast
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
import tomllib
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parent.parent
STAMPS = ROOT / ".feature-gates"
# Stages in order. The user approves the change after the review stages and before any
# test runs: nothing in AFTER_APPROVAL runs until they have.
BEFORE_APPROVAL = ("quality", "ponytail", "review")
AFTER_APPROVAL = ("unit", "e2e", "e2e-dist", "docs")
ALL_GATES = (*BEFORE_APPROVAL, "approval", *AFTER_APPROVAL)
# A change to these keeps the user's approval (fixing a test after a failing run does not
# need approving again); any other change needs it again.
APPROVAL_KEEPS = ("tests/",)
# The user approves by sending a message that starts with this word.
APPROVE_WORD = re.compile(r"\s*approve\b", re.IGNORECASE)
# Commands that run tests: refused until the user has approved.
TEST_COMMANDS = re.compile(r"\bpytest\b|run_e2e_tests\.sh")
# A change under these paths is a feature (or fix) that the gates cover.
SOURCE_PREFIXES = ("reflowfy/", "reflowfy_pytest/", "pipelines/")
# Agents may not edit these: they are the gates themselves.
PROTECTED = (
    ".feature-gates/",
    "scripts/feature_gate.py",
    ".claude/settings.json",
    ".claude/settings.local.json",
    ".github/workflows/",
)
# Claude Code settings outside the repo: they can turn the hooks off too.
USER_SETTINGS = (Path.home() / ".claude" / "settings.json",
                 Path.home() / ".claude" / "settings.local.json")
# pyproject sections whose change would weaken a check.
CHECK_SECTIONS = ("coverage", "mypy", "pyright", "ruff", "pytest", "black")
MARKERS = re.compile(
    r"pytest\.mark\.(skip|skipif|xfail)\b|pytest\.(skip|xfail)\(|#\s*type:\s*ignore"
    r"|#\s*pyright:\s*ignore|#\s*noqa|pragma:\s*no\s*cover"
)
INVOCATION = re.compile(
    r"\b(?:python3?|uv\s+run\s+python3?)\s+(?:-I\s+)?\S*scripts/feature_gate\.py\b"
)
WRITE_OPS = re.compile(
    r"(?<![0-9&])>(?!&)|\btee\b|\bsed\s+-i|\bperl\s+-i|\bmv\b|\bcp\b|\brm\b|\btruncate\b"
    r"|\bchmod\b|\bln\b|git\s+(checkout|restore|rm|mv|stash)\b|open\("
)


# --------------------------------------------------------------------------- git state


def git(*args: str) -> str:
    out = subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True)
    return out.stdout.strip() if out.returncode == 0 else ""


def base_ref() -> str:
    explicit = os.environ.get("REFLOWFY_GATE_BASE")
    if explicit:
        return explicit
    for ref in ("origin/main", "main"):
        mb = git("merge-base", "HEAD", ref)
        if mb:
            return mb
    return "HEAD"


def changed_files(base: str) -> list[str]:
    names = set(git("diff", "--name-only", base).splitlines())
    names |= set(git("ls-files", "--others", "--exclude-standard").splitlines())
    return sorted(n for n in names if n and not n.startswith(".feature-gates/"))


def fingerprint(files: list[str]) -> str:
    h = hashlib.sha256()
    for name in files:
        path = ROOT / name
        digest = hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else "deleted"
        h.update(f"{name}\0{digest}\n".encode())
    return h.hexdigest()


def source_changed(files: list[str]) -> bool:
    return any(f.startswith(SOURCE_PREFIXES) for f in files)


def required_gates() -> list[str]:
    raw = os.environ.get("REFLOWFY_REQUIRED_GATES", ",".join(ALL_GATES))
    gates = [g.strip() for g in raw.split(",") if g.strip()]
    unknown = [g for g in gates if g not in ALL_GATES]
    if unknown:
        sys.exit(f"REFLOWFY_REQUIRED_GATES names unknown gates: {unknown}")
    return gates


def changed_lines(base: str, name: str) -> set[int]:
    """Line numbers, in the file as it is now, that the diff added or changed."""
    path = ROOT / name
    if not path.is_file():
        return set()
    if name not in set(git("ls-files", "--", name).splitlines()):
        return set(range(1, len(path.read_text(errors="replace").splitlines()) + 1))
    lines: set[int] = set()
    for hunk in re.finditer(r"^@@ -\S+ \+(\d+)(?:,(\d+))? @@", git("diff", "-U0", base, "--", name),
                            re.M):
        start, count = int(hunk.group(1)), int(hunk.group(2) or 1)
        lines |= set(range(start, start + count))
    return lines


def test_functions(name: str) -> dict[str, tuple[int, int]]:
    """``Class::test_x`` (or ``test_x``) -> (first line incl. decorators, last line)."""
    try:
        tree = ast.parse((ROOT / name).read_text())
    except (OSError, SyntaxError):
        return {}
    found: dict[str, tuple[int, int]] = {}

    def walk(body: list[ast.stmt], prefix: str) -> None:
        for node in body:
            if isinstance(node, ast.ClassDef):
                walk(node.body, f"{prefix}{node.name}::")
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and \
                    node.name.startswith("test"):
                first = min([d.lineno for d in node.decorator_list] + [node.lineno])
                found[prefix + node.name] = (first, node.end_lineno or node.lineno)

    walk(tree.body, "")
    return found


def is_new_or_changed(base: str, node_id: str) -> bool:
    file, _, rest = node_id.partition("::")
    span = test_functions(file).get(rest)
    if span is None:
        return False
    return any(span[0] <= n <= span[1] for n in changed_lines(base, file))


# --------------------------------------------------------------------------- coverage map

MAP_DIR = "docs/features/"
MAP_KINDS = {"unit": "tests/unit/", "e2e": "tests/e2e/", "e2e_dist": "tests/e2e_distributed/"}
KIND_GATE = {"unit": "unit", "e2e": "e2e", "e2e_dist": "e2e-dist"}


def covered_sources(files: list[str]) -> list[str]:
    """The source files a coverage map must account for."""
    return [f for f in files if f.startswith(SOURCE_PREFIXES) and f.endswith(".py")
            and (ROOT / f).is_file()]


def load_map(files: list[str]) -> tuple[str, list[dict[str, Any]], list[str]]:
    maps = [f for f in files if f.startswith(MAP_DIR) and f.endswith(".toml")
            and (ROOT / f).is_file()]
    if len(maps) != 1:
        return "", [], [
            f"write one coverage map {MAP_DIR}<feature>.toml for this feature "
            f"(found {len(maps)}); see docs/feature-workflow.md"
        ]
    try:
        data = tomllib.loads((ROOT / maps[0]).read_text())
    except tomllib.TOMLDecodeError as exc:
        return maps[0], [], [f"{maps[0]}: not valid TOML ({exc})"]
    entries = data.get("cover", [])
    if not isinstance(entries, list) or not entries:
        return maps[0], [], [f"{maps[0]}: needs at least one [[cover]] entry"]
    return maps[0], [e for e in entries if isinstance(e, dict)], []


def map_problems(base: str, files: list[str]) -> list[str]:
    """Static checks on the coverage map: every changed source file is mapped, every
    entry names unit, e2e and distributed tests that exist, and each kind includes at
    least one test this diff added or changed."""
    path, entries, found = load_map(files)
    if found:
        return found
    required = {k for k, g in KIND_GATE.items() if g in required_gates()}
    mapped: set[str] = set()
    for i, entry in enumerate(entries, 1):
        where = f"{path} [[cover]] #{i}"
        sources = entry.get("source", [])
        sources = [sources] if isinstance(sources, str) else list(sources)
        if not sources or not str(entry.get("what", "")).strip():
            found.append(f"{where}: needs `source` and `what` (the behaviour it covers)")
        mapped |= set(sources)
        for kind in sorted(required):
            ids = entry.get(kind, [])
            ids = [ids] if isinstance(ids, str) else list(ids)
            if not ids:
                found.append(f"{where}: no {kind} tests listed")
                continue
            for node in ids:
                file, _, rest = str(node).partition("::")
                if not file.startswith(MAP_KINDS[kind]) or not rest:
                    found.append(f"{where}: {kind} test {node!r} must be "
                                 f"{MAP_KINDS[kind]}<file>.py::<test>")
                elif rest not in test_functions(file):
                    found.append(f"{where}: {kind} test {node} does not exist")
            if not any(is_new_or_changed(base, str(n)) for n in ids):
                found.append(f"{where}: none of its {kind} tests is new or changed in this "
                             "diff: add or extend one for this behaviour")
        found += observability_problems(base, files, entry.get("observability"), where)
    missing = [s for s in covered_sources(files) if s not in mapped]
    if missing:
        found.append(f"{path}: changed source files with no [[cover]] entry: "
                     + ", ".join(missing))
    return found


def added_source_text(base: str, files: list[str], metrics_only: bool = False) -> str:
    """Every line the diff added under reflowfy/, joined: where a feature's new log
    events, metric labels and job stats must show up. ``metrics_only`` keeps the lines
    that can set a metric label: in reflowfy/observability/ (a new ``JobOutcome``), or
    naming a counter (``.labels(``, ``count_…``, ``…_total``), so a label value that
    only appears in a log line or a comment does not count as counted."""
    out = []
    for name in files:
        if name.startswith("reflowfy/") and name.endswith(".py") and (ROOT / name).is_file():
            text = (ROOT / name).read_text(errors="replace").splitlines()
            lines = [text[n - 1] for n in sorted(changed_lines(base, name)) if n <= len(text)]
            if metrics_only and not name.startswith("reflowfy/observability/"):
                lines = [ln for ln in lines if not ln.lstrip().startswith("#")
                         and re.search(r"\.labels\(|\bcount_\w+\(|_total\b|JobOutcome\.", ln)]
            out += lines
    return "\n".join(out)


def observability_problems(base: str, files: list[str], obs: Any, where: str) -> list[str]:
    """CLAUDE.md "Observability": an entry says what it logs, counts and stores
    (``logs``, ``metrics``, ``stats``), each of which must appear in the code the diff
    added, or says why it needs none (``none = "<reason>"``, judged by the review gate)."""
    if not isinstance(obs, dict):
        return [f"{where}: needs an `observability` table: logs/metrics/stats this behaviour "
                "added, or none = \"<why nothing new to observe>\" (CLAUDE.md, Observability)"]
    declared = {k: obs.get(k, []) for k in ("logs", "metrics", "stats")}
    declared = {k: [v] if isinstance(v, str) else list(v) for k, v in declared.items()}
    reason = str(obs.get("none", "")).strip()
    if not any(declared.values()):
        if len(reason) < 15:
            return [f"{where}: observability declares nothing; list the logs/metrics/stats "
                    "added, or give a real reason in `none`"]
        return []
    added = added_source_text(base, files)
    metric_lines = added_source_text(base, files, metrics_only=True)
    found = []
    for kind, names in declared.items():
        for name in names:
            # metrics: "name" or "name{label=\"value\"}"; the name must exist in the
            # package, a new label value must be in the added code.
            metric = re.fullmatch(r'(\w+)\{\w+="([^"]+)"\}', str(name)) if kind == "metrics" else None
            if metric:
                metric_name, needle = metric.groups()
                if not any(metric_name in f.read_text(errors="replace")
                           for f in (ROOT / "reflowfy").rglob("*.py")):
                    found.append(f"{where}: metric {metric_name} does not exist in reflowfy/")
            else:
                needle = str(name)
            haystack = metric_lines if kind == "metrics" else added
            if needle not in haystack:
                found.append(f"{where}: {kind} {name!r} is declared but not in the code this "
                             "diff added under reflowfy/"
                             + (" (on a line that counts a metric, or in "
                                "reflowfy/observability/)" if kind == "metrics" else ""))
    return found


def map_tests(files: list[str], kind: str) -> list[str]:
    _, entries, _ = load_map(files)
    ids: list[str] = []
    for entry in entries:
        value = entry.get(kind, [])
        for node in [value] if isinstance(value, str) else value:
            if str(node) not in ids:
                ids.append(str(node))
    return ids


# --------------------------------------------------------------------------- stamps


def stamp_path(gate: str) -> Path:
    return STAMPS / f"{gate}.json"


def read_stamp(gate: str) -> dict[str, Any] | None:
    try:
        data: dict[str, Any] = json.loads(stamp_path(gate).read_text())
        return data
    except (OSError, ValueError):
        return None


def write_stamp(gate: str, fp: str, base: str, detail: str) -> None:
    STAMPS.mkdir(exist_ok=True)
    stamp = {"gate": gate, "fingerprint": fp, "base": base, "at": time.time(), "detail": detail}
    stamp_path(gate).write_text(json.dumps(stamp, indent=2) + "\n")


def approval_fingerprint(files: list[str]) -> str:
    return fingerprint([f for f in files if not f.startswith(APPROVAL_KEEPS)])


def gate_fp(gate: str, files: list[str]) -> str:
    """What a gate's stamp is tied to: every changed file, except that the approval
    survives changes under tests/."""
    return approval_fingerprint(files) if gate == "approval" else fingerprint(files)


def gate_state(gate: str, fp: str) -> str:
    stamp = read_stamp(gate)
    if stamp is None:
        return "missing"
    return "passed" if stamp.get("fingerprint") == fp else "stale"


def approved(files: list[str]) -> bool:
    """The user approved this change, or approval is not a required gate."""
    if "approval" not in required_gates():
        return True
    return gate_state("approval", approval_fingerprint(files)) == "passed"


APPROVAL_HINT = ("waiting for the user's approval: summarize the change for them and stop; "
                 "they approve by sending a message that starts with `approve`")


# --------------------------------------------------------------------------- checks


def run(cmd: list[str], env: dict[str, str] | None = None) -> bool:
    print(f"\n$ {' '.join(cmd)}", flush=True)
    return subprocess.run(cmd, cwd=ROOT, env={**os.environ, **(env or {})}).returncode == 0


def gate_quality(files: list[str]) -> tuple[bool, str]:
    # The tree is not black-clean as a whole (CI does not run black), so black checks
    # only the Python files this feature touched.
    touched = [f for f in files if f.endswith(".py") and (ROOT / f).is_file()
               and f.startswith(("reflowfy/", "reflowfy_pytest/", "pipelines/", "tests/"))]
    steps = [
        ["uv", "run", "--all-extras", "ruff", "check", "reflowfy/"],
        *([["uv", "run", "--all-extras", "black", "--check", "--quiet", *touched]] if touched else []),
        ["uv", "run", "--all-extras", "pyright"],
        ["uv", "run", "--all-extras", "mypy", "reflowfy/"],
    ]
    for cmd in steps:
        if not run(cmd):
            return False, f"failed: {' '.join(cmd)}"
    return True, "ruff, black, pyright, mypy clean"


def junit_results(path: Path) -> dict[str, str] | None:
    """``module.Class::test`` -> passed | failed | skipped, from a junit report."""
    try:
        root = ET.parse(path).getroot()
    except (OSError, ET.ParseError):
        return None
    results: dict[str, str] = {}
    for case in root.iter("testcase"):
        name = case.get("name", "").split("[", 1)[0]
        key = f"{case.get('classname', '')}::{name}"
        if case.find("failure") is not None or case.find("error") is not None:
            outcome = "failed"
        elif case.find("skipped") is not None:
            outcome = "skipped"
        else:
            outcome = "passed"
        # A parametrized test passes only if every case passed.
        if results.get(key) in (None, "passed"):
            results[key] = outcome
    return results


def junit_key(node_id: str) -> str:
    file, _, rest = node_id.partition("::")
    parts = rest.split("::")
    module = file[:-3].replace("/", ".")
    return ".".join([module, *parts[:-1]]) + "::" + parts[-1]


def check_listed(report: Path, node_ids: list[str]) -> tuple[bool, str]:
    """Every test the coverage map lists ran and passed (a skip proves nothing)."""
    results = junit_results(report)
    if results is None:
        return False, f"no test report at {report}"
    bad = [f"{n}: {results.get(junit_key(n), 'did not run')}" for n in node_ids
           if results.get(junit_key(n)) != "passed"]
    if bad:
        return False, "listed tests not passing:\n    " + "\n    ".join(bad)
    failed = sum(1 for r in results.values() if r == "failed")
    if failed:
        return False, f"{failed} other test(s) failed in the run"
    return True, f"{len(node_ids)} mapped test(s) passed"


def uncovered_changed_lines(base: str, files: list[str], report: Path,
                            branches: bool = True,
                            exempt: set[tuple[str, int]] | None = None) -> list[str] | None:
    """Changed lines under reflowfy/ that the unit suite never ran, or whose branches
    it did not take both ways."""
    try:
        root = ET.parse(report).getroot()
    except (OSError, ET.ParseError):
        return None
    sources = [Path(s.text or "") for s in root.iter("source")]
    lines: dict[str, dict[int, ET.Element]] = {}
    for cls in root.iter("class"):
        filename = cls.get("filename", "")
        for src in sources:
            path = (src / filename).resolve()
            if path.is_file():
                rel = path.relative_to(ROOT).as_posix() if path.is_relative_to(ROOT) else ""
                lines[rel] = {int(line.get("number", 0)): line for line in cls.iter("line")}
                break
    gaps = []
    for name in files:
        if not name.startswith("reflowfy/") or not name.endswith(".py"):
            continue
        measured = lines.get(name, {})
        for n in sorted(changed_lines(base, name)):
            line = measured.get(n)
            if line is None or (name, n) in (exempt or set()):
                continue  # not a statement (blank, comment, docstring), excluded or exempt
            if line.get("hits") == "0":
                gaps.append(f"{name}:{n} never run")
            elif branches and line.get("branch") == "true" and not line.get(
                    "condition-coverage", "").startswith("100%"):
                gaps.append(f"{name}:{n} branch only partly taken "
                            f"({line.get('condition-coverage')})")
    return gaps


def gate_unit(files: list[str]) -> tuple[bool, str]:
    base = base_ref()
    problems_ = map_problems(base, files)
    if problems_:
        return False, "coverage map: " + "; ".join(problems_)
    STAMPS.mkdir(exist_ok=True)
    report, cov = STAMPS / "unit-junit.xml", STAMPS / "unit-coverage.xml"
    report.unlink(missing_ok=True)
    ok = run(
        ["uv", "run", "--all-extras", "pytest", "tests/unit", "-q", "--cov",
         "--cov-report=term", f"--cov-report=xml:{cov}",
         "--timeout=300", "--timeout-method=thread", f"--junitxml={report}"]
    )
    if not ok:
        return False, "unit suite or the overall coverage gate failed"
    good, summary = check_listed(report, map_tests(files, "unit"))
    if not good:
        return False, summary
    gaps = uncovered_changed_lines(base, files, cov)
    if gaps is None:
        return False, f"no coverage report at {cov}"
    if gaps:
        return False, ("changed lines the unit tests do not cover:\n    "
                       + "\n    ".join(gaps[:40]))
    return True, f"{summary}; every changed line under reflowfy/ covered"


def e2e_exemptions(files: list[str]) -> tuple[set[tuple[str, int]], list[str]]:
    """``e2e_exempt = {"reflowfy/x.py:10-20" = "why e2e cannot reach it"}`` per entry."""
    _, entries, _ = load_map(files)
    exempt: set[tuple[str, int]] = set()
    bad = []
    for entry in entries:
        table = entry.get("e2e_exempt", {})
        for spec, reason in (table.items() if isinstance(table, dict) else []):
            m = re.fullmatch(r"(reflowfy/\S+\.py):(\d+)(?:-(\d+))?", spec)
            if not m or len(str(reason).strip()) < 15:
                bad.append(f"e2e_exempt {spec!r}: needs path.py:start-end and a real reason")
                continue
            first, last = int(m.group(2)), int(m.group(3) or m.group(2))
            exempt |= {(m.group(1), n) for n in range(first, last + 1)}
    return exempt, bad


def combine_coverage(data_dir: Path) -> Path | None:
    """Combine the services' and the host's coverage data (their paths differ: the
    containers run the wheel from /opt/venv) and write coverage.xml against reflowfy/."""
    rc = data_dir / "combine.rc"
    rc.write_text("[run]\nbranch = true\n[paths]\nsource =\n"
                  f"    {ROOT}/reflowfy/\n    */site-packages/reflowfy/\n")
    data = data_dir / ".coverage"
    xml = data_dir / "coverage.xml"
    uv = ["uv", "run", "--all-extras", "coverage"]
    if not run([*uv, "combine", f"--rcfile={rc}", f"--data-file={data}", str(data_dir)]):
        return None
    if not run([*uv, "xml", f"--rcfile={rc}", f"--data-file={data}", "-o", str(xml)]):
        return None
    return xml


def gate_e2e(files: list[str]) -> tuple[bool, str]:
    base = base_ref()
    problems_ = map_problems(base, files)
    exempt, bad = e2e_exemptions(files)
    if problems_ or bad:
        return False, "coverage map: " + "; ".join(problems_ + bad)
    node_ids = map_tests(files, "e2e")
    if shutil.which("docker") is None or subprocess.run(
        ["docker", "info"], capture_output=True
    ).returncode != 0:
        return False, "Docker is not available: the e2e gate needs the Docker stack"
    STAMPS.mkdir(exist_ok=True)
    cov_dir = STAMPS / "e2e-coverage"
    shutil.rmtree(cov_dir, ignore_errors=True)
    test_files = sorted({n.partition("::")[0] for n in node_ids})
    # One stack for every mapped file: building and tearing it down per file cost about
    # 75 s each (18 files: ~25 min, of which ~5 were tests).
    report = STAMPS / "e2e-junit.xml"
    report.unlink(missing_ok=True)
    args = [a for f in test_files for a in ("--test-file", f)]
    run(["./scripts/run_e2e_tests.sh", *args],
        env={"PYTEST_ADDOPTS": f"--junitxml={report}", "E2E_COVERAGE_DIR": str(cov_dir)})
    good, summary = check_listed(report, node_ids)
    if not good:
        return False, summary
    xml = combine_coverage(cov_dir)
    if xml is None:
        return False, f"no e2e coverage data collected in {cov_dir}"
    gaps = uncovered_changed_lines(base, files, xml, branches=False, exempt=exempt)
    if gaps is None:
        return False, f"no e2e coverage report at {xml}"
    if gaps:
        return False, ("changed lines the e2e run never reached (test them end to end, or "
                       "list them under e2e_exempt with the reason):\n    "
                       + "\n    ".join(gaps[:40]))
    return True, (f"{len(node_ids)} mapped e2e test(s) passed on the Docker stack; every "
                  "changed line under reflowfy/ reached end to end")


def gate_e2e_dist(files: list[str]) -> tuple[bool, str]:
    problems_ = map_problems(base_ref(), files)
    if problems_:
        return False, "coverage map: " + "; ".join(problems_)
    node_ids = map_tests(files, "e2e_dist")
    missing = [v for v in ("E2E_DIST_MANAGER_URL", "E2E_DIST_SINK_URL") if not os.environ.get(v)]
    if missing:
        return False, (
            f"{', '.join(missing)} not set: bring up the distributed stack "
            "(docs/feature-workflow.md, stage 6) and export them"
        )
    STAMPS.mkdir(exist_ok=True)
    report = STAMPS / "e2e-dist-junit.xml"
    report.unlink(missing_ok=True)
    run(["uv", "run", "--all-extras", "pytest", *node_ids, f"--junitxml={report}"])
    good, summary = check_listed(report, node_ids)
    return good, summary + (" on the distributed stack" if good else "")


def gate_ponytail(files: list[str], notes: str | None) -> tuple[bool, str]:
    if not notes:
        return False, "run /ponytail-review on the diff, then pass its findings with --notes <file>"
    path = Path(notes)
    if not path.is_absolute():
        path = ROOT / path
    text = path.read_text() if path.is_file() else ""
    if len(text.strip()) < 40:
        return False, f"{notes}: missing or too short to be a review"
    STAMPS.mkdir(exist_ok=True)
    (STAMPS / "ponytail-review.md").write_text(text)
    return True, f"review recorded from {notes}"


REVIEW_SCHEMA = {
    "type": "object",
    "properties": {
        "verdict": {"type": "string", "enum": ["pass", "fail"]},
        "findings": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "severity": {"type": "string", "enum": ["blocker", "minor"]},
                    "where": {"type": "string"},
                    "problem": {"type": "string"},
                },
                "required": ["severity", "where", "problem"],
            },
        },
    },
    "required": ["verdict", "findings"],
}

REVIEW_PROMPT = """You are an independent reviewer of a feature in this repository. You did not
write it. Be strict and concrete; do not change any file.

The feature is the diff `git diff {base}` (committed and uncommitted changes, plus new files
from `git status`). Its coverage map is {map_path}: each [[cover]] entry claims that the
listed unit, e2e and e2e_dist tests prove the behaviour in `what`, and its `observability`
table claims what it logs, counts and stores (or why it needs none).

Check, reading the code and the tests themselves:
1. Each entry's tests really exercise that behaviour and assert its outcome. A test that
   passes whatever the code does (asserts nothing, asserts True, only checks the run did not
   crash, mocks away the code under test) is a blocker.
2. Behaviour the diff changes or adds that no entry covers is a blocker.
3. Observability, by CLAUDE.md "Observability (check this for every feature)": a new
   terminal outcome, silent short-circuit, skip, drop or decision a user would ask about
   must be logged, and where it is an outcome also stored in job stats and counted on the
   existing metrics. Missing ones are blockers; a `none` reason that does not hold is a
   blocker.
4. Anything else that would make the coverage claim false.

Verdict "fail" if there is any blocker, else "pass". Name files and lines in `where`."""


def gate_review(files: list[str]) -> tuple[bool, str]:
    base = base_ref()
    map_path, _, problems_ = load_map(files)
    if problems_:
        return False, "coverage map: " + "; ".join(problems_)
    claude = shutil.which("claude")
    if claude is None:
        return False, "the claude CLI is not installed: the review gate needs it"
    cmd = [
        claude, "-p", REVIEW_PROMPT.format(base=base, map_path=map_path),
        "--output-format", "json", "--json-schema", json.dumps(REVIEW_SCHEMA),
        "--allowedTools", "Read", "Grep", "Glob",
        "Bash(git diff:*)", "Bash(git status:*)", "Bash(git log:*)", "Bash(git show:*)",
        "--no-session-persistence",
    ]
    if os.environ.get("REFLOWFY_REVIEW_MODEL"):
        cmd += ["--model", os.environ["REFLOWFY_REVIEW_MODEL"]]
    print("\n$ claude -p <review prompt> (read-only tools)", flush=True)
    # The reviewer is a Claude Code session too: REFLOWFY_GATE_REVIEWER makes this
    # repo's hooks stand aside for it.
    out = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=1800,
                         env={**os.environ, "REFLOWFY_GATE_REVIEWER": "1"})
    try:
        reply = json.loads(out.stdout)
        result = reply.get("structured_output") or json.loads(reply.get("result") or "{}")
        verdict, findings = result["verdict"], result.get("findings", [])
    except (ValueError, KeyError, TypeError):
        return False, f"the reviewer gave no verdict: {(out.stderr or out.stdout)[-400:]}"
    STAMPS.mkdir(exist_ok=True)
    (STAMPS / "review.json").write_text(json.dumps(result, indent=2) + "\n")
    lines = [f"[{f.get('severity')}] {f.get('where')}: {f.get('problem')}" for f in findings]
    print("\n".join(lines) or "no findings")
    if verdict != "pass" or any(f.get("severity") == "blocker" for f in findings):
        return False, "the reviewer found blockers (.feature-gates/review.json):\n    " + \
            "\n    ".join(lines)
    return True, f"independent review passed ({len(findings)} minor finding(s))"


def docs_dir() -> Path:
    raw = os.environ.get("REFLOWFY_DOCS_DIR")
    return Path(raw).expanduser() if raw else ROOT.parent / "reflowfy-docs"


def gate_docs(pages: list[str], none: str | None) -> tuple[bool, str]:
    """The user docs (the reflowfy-docs repository) describe the change: the pages this
    feature touches changed on a pushed branch of that repo, or ``--none`` says why the
    change needs no docs (nothing a user sees: an internal refactor, a test-only fix)."""
    if none is not None:
        reason = none.strip()
        if len(reason) < 15:
            return False, "--none needs a real reason (why no user-facing docs change)"
        if pages:
            return False, "give --pages or --none, not both"
        return True, f"no docs change: {reason}"
    if not pages:
        return False, ("say what the docs need: --pages <reflowfy-docs page,...> or "
                       "--none \"<why nothing a user reads changed>\"")
    repo = docs_dir()

    def dgit(*args: str) -> str:
        out = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True)
        return out.stdout.strip() if out.returncode == 0 else ""

    if "reflowfy-docs" not in dgit("config", "--get", "remote.origin.url").lower():
        return False, (f"no reflowfy-docs clone at {repo}: clone it there, or set "
                       "REFLOWFY_DOCS_DIR")
    base = ""
    for ref in ("origin/main", "main", "origin/master", "master"):
        base = dgit("merge-base", "HEAD", ref)
        if base:
            break
    changed = set(dgit("diff", "--name-only", f"{base or 'HEAD'}..HEAD").splitlines())
    missing = [p for p in pages if p not in changed]
    if missing:
        return False, ("not changed in a commit on the docs branch (vs its main): "
                       + ", ".join(missing))
    if dgit("status", "--porcelain", "--", *pages):
        return False, "uncommitted changes to " + ", ".join(pages) + ": commit them"
    if not dgit("branch", "-r", "--contains", "HEAD"):
        return False, "push the reflowfy-docs branch first (no remote branch has its HEAD)"
    branch = dgit("rev-parse", "--abbrev-ref", "HEAD")
    return True, f"docs updated on reflowfy-docs {branch}@{dgit('rev-parse', '--short', 'HEAD')}: " \
        + ", ".join(pages)


GATES: dict[str, Callable[[list[str]], tuple[bool, str]]] = {
    "quality": gate_quality,
    "unit": gate_unit,
    "e2e": gate_e2e,
    "e2e-dist": gate_e2e_dist,
    "review": gate_review,
}


# --------------------------------------------------------------------------- verify


def added_markers(base: str, files: list[str]) -> list[str]:
    hits = []
    tracked = set(git("ls-files").splitlines())
    for name in files:
        if not name.endswith(".py") or not (ROOT / name).is_file():
            continue
        if name in tracked:
            added = [
                line[1:]
                for line in git("diff", "-U0", base, "--", name).splitlines()
                if line.startswith("+") and not line.startswith("+++")
            ]
        else:
            added = (ROOT / name).read_text(errors="replace").splitlines()
        hits += [f"{name}: {line.strip()}" for line in added if MARKERS.search(line)]
    return hits


def config_changes(base: str) -> list[str]:
    def tool(text: str) -> dict[str, Any]:
        try:
            data: dict[str, Any] = tomllib.loads(text).get("tool", {})
            return data
        except tomllib.TOMLDecodeError:
            return {}

    before = tool(git("show", f"{base}:pyproject.toml"))
    after = tool((ROOT / "pyproject.toml").read_text())
    return [s for s in CHECK_SECTIONS if before.get(s) != after.get(s)]


def static_problems(base: str, files: list[str]) -> list[str]:
    """What is wrong with the diff itself: config, markers, the coverage map."""
    found: list[str] = []
    if os.environ.get("REFLOWFY_GATE_ALLOW_CONFIG") != "1":
        found += [
            f"pyproject [tool.{s}] changed: check settings are the user's to change"
            for s in config_changes(base)
        ]
    if os.environ.get("REFLOWFY_GATE_ALLOW_MARKERS") != "1":
        hits = added_markers(base, files)
        if hits:
            found.append(
                "added skip/xfail/ignore/no-cover markers (remove them, or ask the user "
                "to allow them):\n    " + "\n    ".join(hits[:20])
            )
    if any(KIND_GATE[k] in required_gates() for k in KIND_GATE):
        found += [f"coverage map: {p}" for p in map_problems(base, files)]
    return found


def problems() -> list[str]:
    base = base_ref()
    files = changed_files(base)
    if not source_changed(files):
        return []
    found = static_problems(base, files)
    for gate in ALL_GATES:
        if gate not in required_gates():
            continue
        state = gate_state(gate, gate_fp(gate, files))
        if state == "passed":
            continue
        if gate == "approval":
            found.append(f"gate 'approval' {state}: {APPROVAL_HINT}")
            continue
        hint = {"ponytail": " --notes <review file>",
                "docs": " --pages <reflowfy-docs pages> | --none \"<why>\""}.get(gate, "")
        found.append(f"gate '{gate}' {state}: run "
                     f"`python3 scripts/feature_gate.py run {gate}{hint}`")
    return found


def waiting_for_approval() -> bool:
    """Everything before the approval passed and the approval is what is missing: the
    agent should stop and let the user look, not be told to go on."""
    base = base_ref()
    files = changed_files(base)
    if not source_changed(files) or approved(files) or static_problems(base, files):
        return False
    return all(gate_state(g, fingerprint(files)) == "passed"
               for g in BEFORE_APPROVAL if g in required_gates())


# --------------------------------------------------------------------------- commands


def cmd_run(gate: str, notes: str | None, pages: list[str], none: str | None) -> int:
    if gate == "approval":
        print("only the user approves: they send a message that starts with `approve`")
        return 2
    # `all` stops at the approval; after it, it runs the tests (docs needs its own call).
    if gate == "all":
        order = ["unit", "e2e", "e2e-dist"] if approved(changed_files(base_ref())) \
            else ["quality", "review"]
    else:
        order = [gate]
    for name in order:
        base = base_ref()
        files = changed_files(base)
        fp = fingerprint(files)
        if name in AFTER_APPROVAL and not approved(files):
            print(f"\n[FAIL] {name}: {APPROVAL_HINT}")
            return 1
        if name == "ponytail":
            ok, detail = gate_ponytail(files, notes)
        elif name == "docs":
            ok, detail = gate_docs(pages, none)
        elif name in GATES:
            ok, detail = GATES[name](files)
        else:
            print(f"unknown gate {name!r}; one of {', '.join(ALL_GATES)}, all")
            return 2
        if ok and fingerprint(changed_files(base)) != fp:
            ok, detail = False, "files changed while the gate ran; run it again"
        print(f"\n[{'PASS' if ok else 'FAIL'}] {name}: {detail}")
        if not ok:
            return 1
        write_stamp(name, fp, base, detail)
    if gate == "all" and order[0] == "quality":
        print(f"\nnext: ponytail (run ponytail --notes <file>), then {APPROVAL_HINT}")
    return 0


def cmd_status() -> int:
    base = base_ref()
    files = changed_files(base)
    required = required_gates()
    print(f"base {base[:12]}  changed files {len(files)}  source changed: {source_changed(files)}")
    for gate in ALL_GATES:
        stamp = read_stamp(gate) or {}
        mark = "required" if gate in required else "optional"
        state = gate_state(gate, gate_fp(gate, files))
        print(f"  {gate:9} {state:8} {mark:9} {stamp.get('detail', '')}")
    for issue in problems():
        print(f"  ! {issue}")
    return 0


def cmd_install_git_hook() -> int:
    """Point this clone's git hooks at scripts/git-hooks (the pre-push gate check)."""
    if subprocess.run(["git", "config", "core.hooksPath", "scripts/git-hooks"],
                      cwd=ROOT).returncode != 0:
        return 1
    print("git pre-push hook installed: pushes now run `feature_gate.py verify`")
    return 0


def cmd_check() -> int:
    """The checks that need no stamps: the coverage map, markers, config. Writes
    source_changed=true|false to $GITHUB_OUTPUT when that is set."""
    base = base_ref()
    files = changed_files(base)
    changed = source_changed(files)
    out = os.environ.get("GITHUB_OUTPUT")
    if out:
        with open(out, "a", encoding="utf-8") as fh:
            fh.write(f"source_changed={'true' if changed else 'false'}\n")
    if not changed:
        print("no change under reflowfy/, reflowfy_pytest/ or pipelines/: no gates apply")
        return 0
    issues = static_problems(base, files)
    for issue in issues:
        print(f"- {issue}")
    print("diff checks pass" if not issues else "diff checks failed")
    return 1 if issues else 0


def cmd_verify() -> int:
    issues = problems()
    for issue in issues:
        print(f"- {issue}")
    print("all feature gates pass" if not issues else "feature gates not satisfied")
    return 1 if issues else 0


# --------------------------------------------------------------------------- hooks


def hook_input() -> dict[str, Any]:
    try:
        data: dict[str, Any] = json.load(sys.stdin)
        return data
    except ValueError:
        return {}


def deny(reason: str) -> int:
    print(json.dumps({"hookSpecificOutput": {
        "hookEventName": "PreToolUse",
        "permissionDecision": "deny",
        "permissionDecisionReason": reason,
    }}))
    return 0


def is_protected(rel: str) -> bool:
    return any(rel == p.rstrip("/") or rel.startswith(p) for p in PROTECTED)


def hook_edit() -> int:
    tool_input = hook_input().get("tool_input", {})
    raw = tool_input.get("file_path") or tool_input.get("notebook_path") or ""
    if raw and Path(raw).expanduser().resolve() in USER_SETTINGS:
        return deny(f"{raw} can switch the feature gates off; only the user changes it.")
    try:
        rel = Path(raw).resolve().relative_to(ROOT).as_posix()
    except ValueError:
        return 0
    if is_protected(rel):
        return deny(f"{rel} is part of the feature gates; only the user changes it.")
    return 0


def hook_bash() -> int:
    command = hook_input().get("tool_input", {}).get("command", "")
    if re.search(r"feature_gate\.py\S*\s+hook-", command):
        return deny("the hook-* commands are run by Claude Code itself, not by hand.")
    # Running the gate script is fine; only another mention of a gate file counts.
    rest = INVOCATION.sub(" ", command)
    if TEST_COMMANDS.search(rest):
        files = changed_files(base_ref())
        if source_changed(files) and not approved(files):
            return deny("tests run only after the user approves the change "
                        f"(docs/feature-workflow.md, stage 4): {APPROVAL_HINT}.")
    touched = [p for p in PROTECTED if p.rstrip("/") in rest]
    touched += [str(u) for u in USER_SETTINGS if str(u) in rest or "~/.claude/settings" in rest]
    if touched and WRITE_OPS.search(rest):
        return deny(f"this command could change {', '.join(touched)}, which belong to the "
                    "feature gates; only the user changes them.")
    if re.search(r"\bgit\s+push\b", command):
        issues = problems()
        if issues:
            return deny("push blocked until the feature gates pass:\n- " + "\n- ".join(issues))
    return 0


def hook_stop() -> int:
    hook_input()
    if os.environ.get("REFLOWFY_GATE_REVIEWER") == "1":
        return 0  # the review gate's own reviewer session
    issues = problems()
    counter = STAMPS / "stop-blocks"
    if not issues:
        counter.unlink(missing_ok=True)
        return 0
    if waiting_for_approval():
        counter.unlink(missing_ok=True)
        print(json.dumps({"systemMessage": "Feature ready for your approval. Review the "
                          "change, then send a message starting with `approve` to let the "
                          "agent run the unit, e2e and distributed tests and update the docs."}))
        return 0
    blocks = int(counter.read_text()) if counter.is_file() else 0
    limit = int(os.environ.get("REFLOWFY_GATE_MAX_BLOCKS", "3"))
    STAMPS.mkdir(exist_ok=True)
    if blocks >= limit:
        counter.unlink(missing_ok=True)
        print(json.dumps({"systemMessage": "Feature gates NOT satisfied; the agent stopped "
                          "after " + str(limit) + " attempts:\n- " + "\n- ".join(issues)}))
        return 0
    counter.write_text(str(blocks + 1))
    print(json.dumps({"decision": "block", "reason": (
        "The feature is not done: the feature gates (docs/feature-workflow.md) are not "
        "satisfied.\n- " + "\n- ".join(issues) + "\nPass them, or tell the user exactly which "
        "gate you cannot run here and why. Never edit the gates or weaken a test to pass."
    )}))
    return 0


def hook_prompt() -> int:
    """UserPromptSubmit: a message from the user that starts with `approve` approves the
    change as it stands. Only the user's own message reaches this hook."""
    prompt = str(hook_input().get("prompt", ""))
    if not APPROVE_WORD.match(prompt):
        return 0
    base = base_ref()
    files = changed_files(base)
    if not source_changed(files):
        print("Feature gates: nothing to approve (no change under reflowfy/, "
              "reflowfy_pytest/ or pipelines/).")
        return 0
    words = prompt.strip().splitlines()[0][:200]
    write_stamp("approval", approval_fingerprint(files), base, f"approved by the user: {words}")
    (STAMPS / "stop-blocks").unlink(missing_ok=True)
    print("Feature gates: the user approved this change. Now run, in order, "
          "`python3 scripts/feature_gate.py run unit`, `run e2e`, `run e2e-dist`, then update "
          "the reflowfy-docs pages this change affects and `run docs --pages ...` (or "
          "`run docs --none \"<why>\"`). A change outside tests/ needs approving again.")
    return 0


def option(rest: list[str], flag: str) -> str | None:
    return rest[rest.index(flag) + 1] if flag in rest[:-1] else None


def main(argv: list[str]) -> int:
    if not argv:
        print(__doc__)
        return 2
    cmd, rest = argv[0], argv[1:]
    if cmd == "run" and rest:
        pages = [p.strip() for p in (option(rest, "--pages") or "").split(",") if p.strip()]
        return cmd_run(rest[0], option(rest, "--notes"), pages, option(rest, "--none"))
    handlers: dict[str, Callable[[], int]] = {
        "status": cmd_status,
        "verify": cmd_verify,
        "check": cmd_check,
        "install-git-hook": cmd_install_git_hook,
        "hook-edit": hook_edit,
        "hook-bash": hook_bash,
        "hook-stop": hook_stop,
        "hook-prompt": hook_prompt,
    }
    if cmd in handlers:
        return handlers[cmd]()
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
