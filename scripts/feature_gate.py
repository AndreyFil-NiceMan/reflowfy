#!/usr/bin/env python3
"""Feature gates: what an agent must pass before it may finish or push a feature.

A *gate* is a set of real checks. Passing one writes a stamp in ``.feature-gates/``
tied to a fingerprint of every file changed since the base branch, so any later
edit makes every stamp stale and the gates must be passed again on the final code.

Coverage is proved through a coverage map, ``docs/features/<feature>.toml``: every
changed source file is listed in a ``[[cover]]`` entry, one promise each, with a new test
that proves it at the cheapest level that can, and that fails on the code before the
change. The unit gate also requires every changed line under reflowfy/ to be run
(and each changed branch taken both ways) by the unit suite.

Which gates a change needs depends on its lane, picked from the files it touches
(LANES, LANE_GATES): none, small, console, normal or protected.

    python3 scripts/feature_gate.py status             # what is required, what is stale
    python3 scripts/feature_gate.py run sync           # fetch origin/main; the branch contains it
    python3 scripts/feature_gate.py run quality        # ruff, black, pyright, mypy
    python3 scripts/feature_gate.py run ponytail --notes <file>   # record the /ponytail-review
    python3 scripts/feature_gate.py run review         # independent reviewer (claude -p)
    python3 scripts/feature_gate.py review-prompt [second-review]   # what to give a subagent reader
    python3 scripts/feature_gate.py run review --notes <file>   # where claude -p cannot run
    python3 scripts/feature_gate.py run unit           # unit suite, mapped tests, changed-line coverage
    python3 scripts/feature_gate.py run ci             # what CI runs beyond that: tests/cli, and the
                                                       # unit suite on CI's other Pythons
    python3 scripts/feature_gate.py run e2e            # mapped tests/e2e tests, Docker stack
    python3 scripts/feature_gate.py run e2e-dist       # mapped distributed tests, live stack
    python3 scripts/feature_gate.py run proof          # the new tests fail on the old code
    python3 scripts/feature_gate.py run console        # ui/: lint, types, unit, browser tests
    python3 scripts/feature_gate.py run faults         # protected lane: kills, outages, upgrade
    python3 scripts/feature_gate.py run second-review --notes <file>   # protected lane
    python3 scripts/feature_gate.py run docs --pages docs/x.md,...   # pages changed in reflowfy-docs
    python3 scripts/feature_gate.py run docs --none "<why no docs change>"
    python3 scripts/feature_gate.py run all            # the lane's gates in order, but for
                                                       # ponytail, second-review, docs and pr
    python3 scripts/feature_gate.py run fast [--notes <review>]   # sync, then side by side:
                                                       # quality->unit->ci->console
                                                       # | e2e->proof | review
    python3 scripts/feature_gate.py run pr             # after the push: the PR is open at HEAD,
                                                       # mergeable, and every check on it passed
    python3 scripts/feature_gate.py summary            # the `Gates:` line of the PR description
    python3 scripts/feature_gate.py verify             # exit 1 listing what is missing
    python3 scripts/feature_gate.py verify --before-push   # minus the gates that need a push (pr)
    python3 scripts/feature_gate.py check              # verify minus stamps (the diff checks only)
    python3 scripts/feature_gate.py install-git-hook   # git pre-push runs verify (any tool)

The hooks in .claude/settings.json call ``hook-edit``, ``hook-bash`` and ``hook-stop``.
Workflow: docs/feature-workflow.md. Stdlib only; runs on the system python3 (3.11+).

Settings (environment, set by the user in .claude/settings.json ``env``, never by an agent):
  REFLOWFY_REQUIRED_GATES       comma list of the gates that count, default all; a lane never
                                asks for one that is not in it
  REFLOWFY_GATE_LANE            the lane, whatever files changed: none, small, console, normal
                                or protected
  REFLOWFY_DOCS_DIR             reflowfy-docs clone for the docs gate, default ../reflowfy-docs
  REFLOWFY_REVIEW_MODEL         model for the review gate's reviewer, default the CLI's
  REFLOWFY_REVIEW_ROUNDS        how many rounds of a review may fail before the user is asked,
                                default 3
  REFLOWFY_GATE_BASE            base ref to diff against, default merge-base with origin/main
  REFLOWFY_GATE_ALLOW_MARKERS=1 allow added skip/xfail/type: ignore/noqa/no-cover markers
  REFLOWFY_GATE_ALLOW_CONFIG=1  allow changes to pyproject's [tool.*] check settings
  REFLOWFY_GATE_MAX_BLOCKS      Stop blocks per state of the work (changes + what is missing)
                                before letting the agent stop, default 1
"""

from __future__ import annotations

import ast
import fnmatch
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any, Callable

if sys.version_info >= (3, 11):
    import tomllib
else:  # its unit tests also run on CI's 3.10, where pytest brings tomli
    import tomli as tomllib

ROOT = Path(__file__).resolve().parent.parent
STAMPS = ROOT / ".feature-gates"
# Stages in order.
ALL_GATES = ("sync", "quality", "console", "ponytail", "review", "unit", "ci", "proof", "e2e",
             "e2e-dist", "faults", "second-review", "docs", "pr")
# Gates that can pass only after the branch is pushed: `git push` and pre-push skip them.
AFTER_PUSH = ("pr",)
# The CI workflow the ci gate mirrors (its unit job's Python matrix).
TESTS_WORKFLOW = ROOT / ".github" / "workflows" / "tests.yml"
# Gates that no longer exist: still accepted in REFLOWFY_REQUIRED_GATES, and ignored.
REMOVED_GATES = ("approval",)
# A change under these paths is a feature (or fix) that the gates cover.
SOURCE_PREFIXES = ("reflowfy/", "reflowfy_pytest/", "pipelines/")
CONSOLE_PREFIX = "ui/"
# The lanes, least to most checked: the files a change touches pick one, a mixed change takes
# the strictest, and its gates are those of every lane it touches.
LANES = ("none", "small", "console", "normal", "protected")
_SMALL = ("sync", "quality", "unit", "ci", "pr")
_NORMAL = ("sync", "quality", "ponytail", "review", "unit", "ci", "proof", "e2e", "e2e-dist",
           "docs", "pr")
LANE_GATES: dict[str, tuple[str, ...]] = {
    "none": (),
    "small": _SMALL,
    "console": ("sync", "console", "review", "docs", "pr"),
    "normal": _NORMAL,
    "protected": (*_NORMAL, "faults", "second-review"),
}
# Where a mistake loses or repeats records, breaks an upgrade or shows a secret: how jobs are
# sent, claimed, leased, parked and paced, dedup, the job message, the database's columns,
# secrets. tests/unit/test_feature_gate.py fails when one of these matches no file.
PROTECTED_LANE = (
    "reflowfy/store/*.py",
    "reflowfy/worker/*.py",
    "reflowfy/execution/content_dedup.py",
    "reflowfy/execution/job_runner.py",
    "reflowfy/execution/record_rate.py",
    "reflowfy/core/api_auth.py",
    "reflowfy/core/delivery.py",
    "reflowfy/core/kafka_settings.py",
    "reflowfy/core/pipeline_starts.py",
    "reflowfy/core/record_rate.py",
    "reflowfy/core/secrets.py",
    "reflowfy/core/start_buffer.py",
    "reflowfy/destinations/delivered.py",
    "reflowfy/analytics/schema.py",
    "reflowfy/reflow_manager/content_dedup_scheduler.py",
    "reflowfy/reflow_manager/database.py",
    "reflowfy/reflow_manager/*dispatcher.py",
    "reflowfy/reflow_manager/dlq_scheduler.py",
    "reflowfy/reflow_manager/drive_loop.py",
    "reflowfy/reflow_manager/execution.py",
    "reflowfy/reflow_manager/job_manager.py",
    "reflowfy/reflow_manager/lease*.py",
    "reflowfy/reflow_manager/pipeline_runner.py",
    "reflowfy/reflow_manager/pipeline_scheduler.py",
    "reflowfy/reflow_manager/rate_limiter.py",
    "reflowfy/reflow_manager/recovery.py",
    "reflowfy/reflow_manager/redaction.py",
    "reflowfy/reflow_manager/start*.py",
    "reflowfy/reflow_manager/supervisor.py",
)
HELM_PREFIX = "reflowfy/helm/"
# Chart lines that Kubernetes refuses to change on an installed release.
HELM_FIXED = re.compile(r"volumeClaimTemplates|storageClass|persistence|\bsize:|serviceName"
                        r"|matchLabels|\bselector\b|\bclusterIP\b")
# The lines a version bump changes, and the only files it changes under reflowfy/.
VERSION_FILES = ("reflowfy/__init__.py", "reflowfy/helm/reflowfy/Chart.yaml")
VERSION_LINE = re.compile(r"""(?:__version__ = |version: |appVersion: )["']?[\w.\-+]+["']?""")
# Agents may not edit these: they are the gates themselves.
PROTECTED = (
    ".feature-gates/",
    "scripts/feature_gate.py",
    "scripts/feature_plan.py",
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


class NothingToCompare(Exception):
    """git cannot say what changed. Never the same as "nothing changed": that passes."""


def base_ref() -> str:
    explicit = os.environ.get("REFLOWFY_GATE_BASE")
    if explicit:
        commit = git("rev-parse", "--verify", "--quiet", f"{explicit}^{{commit}}")
        if not commit:
            raise NothingToCompare(f"REFLOWFY_GATE_BASE is {explicit!r}, which this clone does "
                                   "not have: unset it to compare with origin/main")
        return commit
    for ref in ("origin/main", "main"):
        mb = git("merge-base", "HEAD", ref)
        if mb:
            return mb
    raise NothingToCompare("this branch shares no commit with origin/main or main in this "
                           "clone: run `git fetch origin main` (`git fetch --unshallow` in a "
                           "shallow clone)")


def git_names(*args: str) -> set[str]:
    out = subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True)
    if out.returncode != 0:
        raise NothingToCompare(f"`git {args[0]}` failed: {out.stderr.strip()}")
    return {name for name in out.stdout.split("\0") if name}


def changed_files(base: str) -> list[str]:
    # A file that moved is in both places: its old one picks the lane too.
    names = git_names("diff", "--name-only", "--no-renames", "-z", base)
    names |= git_names("ls-files", "--others", "--exclude-standard", "-z")
    return sorted(n for n in names if not n.startswith(".feature-gates/"))


def fingerprint(files: list[str]) -> str:
    h = hashlib.sha256()
    for name in files:
        path = ROOT / name
        digest = hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else "deleted"
        h.update(f"{name}\0{digest}\n".encode())
    return h.hexdigest()


def diff_lines(base: str, name: str) -> list[str]:
    """The lines the diff added to or removed from a file, without their sign."""
    return [line[1:] for line in git("diff", "-U0", base, "--", name).splitlines()
            if line[:1] in "+-" and not line.startswith(("+++", "---"))]


def file_lane(base: str, name: str) -> str:
    if name in VERSION_FILES:
        lines = diff_lines(base, name)
        if lines and all(VERSION_LINE.fullmatch(line) for line in lines):
            return "small"
    if any(fnmatch.fnmatchcase(name, pattern) for pattern in PROTECTED_LANE):
        return "protected"
    if name.startswith(HELM_PREFIX) and any(HELM_FIXED.search(ln)
                                            for ln in diff_lines(base, name)):
        return "protected"
    if name.startswith(SOURCE_PREFIXES):
        return "normal"
    # The console's own tests show no page to open; GitHub's console job runs them.
    if name.startswith(CONSOLE_PREFIX) and not name.startswith("ui/tests/") \
            and not name.endswith(".md"):
        return "console"
    return "none" if is_prose(name) or name.startswith("graphify-out/") else "small"


def lanes(base: str, files: list[str]) -> set[str]:
    """The lanes the changed files are in, each in one. REFLOWFY_GATE_LANE, the user's to
    set, replaces them all."""
    chosen = os.environ.get("REFLOWFY_GATE_LANE")
    if chosen:
        if chosen not in LANES:
            sys.exit(f"REFLOWFY_GATE_LANE is {chosen!r}; one of {', '.join(LANES)}")
        return {chosen}
    return {file_lane(base, name) for name in files}


def strictest(found: set[str]) -> str:
    return max(found, key=LANES.index, default="none")


def needs_map(found: set[str]) -> bool:
    return bool(found & {"normal", "protected"})


def needed_gates(found: set[str]) -> list[str]:
    """The gates of every lane the change is in, in order, that the user still requires."""
    wanted = {gate for lane in found for gate in LANE_GATES[lane]}
    return [gate for gate in ALL_GATES if gate in wanted and gate in required_gates()]


def required_gates() -> list[str]:
    raw = os.environ.get("REFLOWFY_REQUIRED_GATES", ",".join(ALL_GATES))
    gates = [g.strip() for g in raw.split(",")
             if g.strip() and g.strip() not in REMOVED_GATES]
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
    """Static checks on the coverage map: every changed source file is mapped, every entry
    is one promise with a proof (a test this diff added or changed) at the level its
    ``crosses`` asks for, and the tests it names exist."""
    if not needs_map(lanes(base, files)):
        return []
    path, entries, found = load_map(files)
    if found:
        return found
    from feature_plan import problems_of_map  # beside this file; only here, for who imports us

    found += [f"{path}: {p}" for p in problems_of_map(tomllib.loads((ROOT / path).read_text()))]
    mapped: set[str] = set()
    for i, entry in enumerate(entries, 1):
        where = f"{path} [[cover]] #{i}"
        sources = entry.get("source", [])
        sources = [sources] if isinstance(sources, str) else list(sources)
        if not sources or not str(entry.get("what", "")).strip():
            found.append(f"{where}: needs `source` and `what` (the behaviour it covers)")
        mapped |= set(sources)
        listed = {kind: entry_tests(entry, kind) for kind in MAP_KINDS}
        for kind, ids in listed.items():
            for node in ids:
                file, _, rest = str(node).partition("::")
                if not file.startswith(MAP_KINDS[kind]) or not rest:
                    found.append(f"{where}: {kind} test {node!r} must be "
                                 f"{MAP_KINDS[kind]}<file>.py::<test>")
                elif rest not in test_functions(file):
                    found.append(f"{where}: {kind} test {node} does not exist")
        found += proof_problems(base, entry, listed, where)
        found += observability_problems(base, files, entry.get("observability"), where)
    missing = [s for s in covered_sources(files) if s not in mapped]
    if missing:
        found.append(f"{path}: changed source files with no [[cover]] entry: "
                     + ", ".join(missing))
    return found


def entry_tests(entry: dict[str, Any], kind: str) -> list[str]:
    value = entry.get(kind, [])
    return [value] if isinstance(value, str) else [str(node) for node in value]


# What an entry's behaviour crosses -> the kind of test that shows it. Below that level a new
# test proves nothing more, and costs minutes on every run.
CROSSES: dict[str, tuple[str, ...]] = {
    "nothing": ("unit", "e2e", "e2e_dist"),
    "services": ("e2e", "e2e_dist"),
    "workers": ("e2e_dist",),
}


def proof_problems(base: str, entry: dict[str, Any], listed: dict[str, list[str]],
                   where: str) -> list[str]:
    """One proof per promise, at the cheapest level that shows it. ``refactor = "<reason>"``
    is for an entry that promises no new behaviour: its tests are the ones that were there."""
    refactor = entry.get("refactor")
    if refactor is not None:
        if len(str(refactor).strip()) < 15:
            return [f"{where}: refactor needs a real reason why nothing behaves differently"]
        return [] if any(listed.values()) else [
            f"{where}: list the tests that hold the behaviour this refactor keeps"]
    crosses = entry.get("crosses")
    if crosses not in CROSSES:
        return [f"{where}: crosses must say what the behaviour crosses: \"nothing\" (one process "
                "shows it), \"services\" (it needs the manager, the API or the database together) "
                "or \"workers\" (Kafka or several workers change the outcome)"]
    kinds = CROSSES[crosses]
    guards = guarded(entry)
    if not any(is_new_or_changed(base, node) and node not in guards
               for kind in kinds for node in listed[kind]):
        return [f"{where}: crosses {crosses}, so it needs a new or changed "
                f"{' or '.join(kinds)} test that shows the behaviour"]
    return []


def guarded(entry: dict[str, Any]) -> dict[str, str]:
    """``guards = {"<test>" = "<reason>"}``: new tests of behaviour that must stay as it was,
    so they pass on the old code too."""
    table = entry.get("guards", {})
    return {str(k): str(v) for k, v in table.items()} if isinstance(table, dict) else {}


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
        ids += [node for node in entry_tests(entry, kind) if node not in ids]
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


def is_prose(name: str) -> bool:
    """A Markdown file no gate checks: CLAUDE.md, docs/**/*.md, a notes file. The ones under
    reflowfy/ (the shipped SKILL.md, AGENTS.md) and tests/ are checked, so they count."""
    return name.endswith(".md") and not name.startswith((*SOURCE_PREFIXES, "tests/"))


def checked_files(files: list[str]) -> list[str]:
    """The changed files a gate's result depends on: all but prose and the graphify graph.
    Updating CLAUDE.md after the gates passed (stage 11) used to make every gate stale."""
    return [f for f in files if not is_prose(f) and not f.startswith("graphify-out/")]


def files_fp(gate: str, files: list[str]) -> str:
    return fingerprint(files if gate == "pr" else checked_files(files))


def gate_fp(gate: str, files: list[str]) -> str:
    """What a gate's stamp is tied to: the changed files it depends on (all of them for pr,
    which needs the pushed HEAD), and for sync also the origin/main it was checked against
    (main moving on makes sync stale, not the other gates)."""
    fp = files_fp(gate, files)
    return f"{fp}:{git('rev-parse', 'origin/main')}" if gate == "sync" else fp


def gate_state(gate: str, files: list[str]) -> str:
    stamp = read_stamp(gate)
    if stamp is None:
        return "missing"
    return "passed" if stamp.get("fingerprint") == gate_fp(gate, files) else "stale"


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
    """``module.Class::test`` -> passed | failed | error (its setup) | skipped."""
    try:
        root = ET.parse(path).getroot()
    except (OSError, ET.ParseError):
        return None
    results: dict[str, str] = {}
    for case in root.iter("testcase"):
        name = case.get("name", "").split("[", 1)[0]
        key = f"{case.get('classname', '')}::{name}"
        if case.find("failure") is not None:
            outcome = "failed"
        elif case.find("error") is not None:
            outcome = "error"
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
    failed = sum(1 for r in results.values() if r in ("failed", "error"))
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
        # -n auto: 143 s serial -> 51 s on 4 cores, the same coverage XML and junit ids
        # (pytest-cov combines the workers' data), as CI runs it.
        ["uv", "run", "--all-extras", "pytest", "tests/unit", "-q", "-n", "auto", "--cov",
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
    if not node_ids:
        if any(changed_lines(base, f) for f in covered_sources(files)
               if f.startswith("reflowfy/")):
            return False, ("the map lists no e2e test: list the ones (old ones will do) that "
                           "reach the changed lines")
        return True, "no line under reflowfy/ changed that the services could run"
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
    if not node_ids:
        return True, "no promise depends on Kafka or on several workers"
    missing = [v for v in ("E2E_DIST_MANAGER_URL", "E2E_DIST_SINK_URL") if not os.environ.get(v)]
    if missing:
        return False, (
            f"{', '.join(missing)} not set: bring up the distributed stack "
            "(docs/feature-workflow.md, stage 7) and export them"
        )
    STAMPS.mkdir(exist_ok=True)
    report = STAMPS / "e2e-dist-junit.xml"
    report.unlink(missing_ok=True)
    run(["uv", "run", "--all-extras", "pytest", *node_ids, f"--junitxml={report}"])
    good, summary = check_listed(report, node_ids)
    return good, summary + (" on the distributed stack" if good else "")


def new_tests(base: str, files: list[str], kind: str) -> list[str]:
    """The mapped tests this diff added or changed, but for the guards and a refactor's own."""
    _, entries, _ = load_map(files)
    guards = {node for entry in entries for node in guarded(entry)}
    proving = {node for entry in entries if not entry.get("refactor")
               for node in entry_tests(entry, kind)}
    return [node for node in map_tests(files, kind)
            if node in proving - guards and is_new_or_changed(base, node)]


OLD_CODE = STAMPS / "old-code"


def old_code(base: str, files: list[str]) -> None:
    """A worktree of the base with this branch's tests over it: the code before the change,
    asked the new questions."""
    if OLD_CODE.exists():
        subprocess.run(["git", "worktree", "remove", "--force", str(OLD_CODE)], cwd=ROOT,
                       capture_output=True, check=False)
        shutil.rmtree(OLD_CODE, ignore_errors=True)
    subprocess.run(["git", "worktree", "prune"], cwd=ROOT, check=True)
    subprocess.run(["git", "worktree", "add", "--quiet", "--detach", str(OLD_CODE), base],
                   cwd=ROOT, check=True)
    for name in files:
        if not name.startswith("tests/"):
            continue
        target = OLD_CODE / name
        if (ROOT / name).is_file():
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(ROOT / name, target)
        else:
            target.unlink(missing_ok=True)


def not_proofs(report: Path, node_ids: list[str]) -> tuple[list[str], list[str]]:
    """Of the new tests as they went on the old code: those that prove nothing, and those that
    never got to run there (what they or their fixtures use is part of the change)."""
    results = junit_results(report)
    if results is None:
        return [f"no report of the run on the old code at {report}"], []
    bad, unloaded = [], []
    for node in node_ids:
        outcome = results.get(junit_key(node))
        module = node.partition("::")[0][:-3].replace("/", ".")
        if outcome == "error" or (outcome is None and f"::{module}" in results):
            unloaded.append(node)
        elif outcome != "failed":
            bad.append(f"{node}: {outcome or 'did not run'} on the old code")
    return bad, unloaded


def gate_proof(files: list[str]) -> tuple[bool, str]:
    """Every new test the map lists fails on the code before the change. One that passes there
    shows nothing about it: it is a guard, and the map says so, or it is no proof."""
    base = base_ref()
    problems_ = map_problems(base, files)
    if problems_:
        return False, "coverage map: " + "; ".join(problems_)
    wanted = {kind: new_tests(base, files, kind) for kind in MAP_KINDS}
    if not any(wanted.values()):
        return True, "no new behaviour: every entry is a refactor"
    old_code(base, files)
    bad: list[str] = []
    unloaded: list[str] = []
    for kind, node_ids in wanted.items():
        if not node_ids:
            continue
        report = STAMPS / f"proof-{kind}.xml"
        report.unlink(missing_ok=True)
        # Whole files: pytest runs nothing at all when one named test cannot be collected.
        tests = sorted({node.partition("::")[0] for node in node_ids})
        run_on_old_code(kind, tests, report)
        found, missing = not_proofs(report, node_ids)
        bad += found
        unloaded += missing
    subprocess.run(["git", "worktree", "remove", "--force", str(OLD_CODE)], cwd=ROOT, check=False,
                   capture_output=True)
    if bad:
        return False, ("these new tests do not fail without the change, so they do not prove it "
                       "(fix them, or list them under `guards` with the reason):\n    "
                       + "\n    ".join(bad))
    count = sum(len(ids) for ids in wanted.values())
    return True, (f"{count - len(unloaded)} new test(s) fail on the old code"
                  + (f", {len(unloaded)} could not run there, for it lacks what they or their "
                     "fixtures use. Make sure each would fail if the behaviour were wrong:\n    "
                     + "\n    ".join(unloaded) if unloaded else ""))


def run_on_old_code(kind: str, tests: list[str], report: Path) -> None:
    """Whether it passes is read from the report: this run is meant to fail."""
    # Paths and environments of this checkout would bring the new code back in.
    env = {k: v for k, v in os.environ.items()
           if k not in ("VIRTUAL_ENV", "UV_PROJECT_ENVIRONMENT", "E2E_COVERAGE_DIR")}
    env["PYTHONPATH"] = str(OLD_CODE)
    if kind == "unit":
        cmd = ["uv", "run", "--project", str(ROOT), "--all-extras", "pytest", *tests, "-q",
               "--continue-on-collection-errors", "--timeout=300", "-p", "no:cacheprovider",
               f"--junitxml={report}"]
    else:
        env["PYTEST_ADDOPTS"] = f"--continue-on-collection-errors --junitxml={report}"
        if kind == "e2e":
            cmd = ["./scripts/run_e2e_tests.sh", *(a for t in tests for a in ("--test-file", t))]
        else:
            up = ["./scripts/e2e_dev.sh", "up", "--distributed"]
            print(f"\n(old code) $ {' '.join(up)}", flush=True)
            subprocess.run(up, cwd=OLD_CODE, env=env, check=False)
            cmd = ["./scripts/e2e_dev.sh", "test", *tests]
    print(f"\n(old code) $ {' '.join(cmd)}", flush=True)
    subprocess.run(cmd, cwd=OLD_CODE, env=env, check=False)
    if kind == "e2e_dist":
        subprocess.run(["./scripts/e2e_dev.sh", "down"], cwd=OLD_CODE, env=env, check=False)


def gate_console(files: list[str]) -> tuple[bool, str]:
    """The web console, as GitHub checks it (tests.yml, the console job)."""
    ui = ROOT / "ui"
    steps = [["npm", "ci", "--ignore-scripts"], ["npm", "run", "lint"], ["npm", "test"],
             ["npm", "run", "test:e2e:cov"]]
    for cmd in steps:
        print(f"\n(ui) $ {' '.join(cmd)}", flush=True)
        if subprocess.run(cmd, cwd=ui, env={**os.environ, "CI": "1"},
                          check=False).returncode != 0:
            return False, f"failed in ui/: {' '.join(cmd)}"
    return True, "console: lint, types, unit and browser tests pass"


def gate_faults(files: list[str]) -> tuple[bool, str]:
    """What the protected lane adds: runs that go on while a worker is killed, the manager
    restarts, the database, Kafka or ClickHouse is away, and the last release is upgraded."""
    for cmd in (["./scripts/e2e_dev.sh", "test", "chaos"],
                ["uv", "run", "--all-extras", "python", "-m", "scripts.upgrade_check"]):
        if not run(cmd):
            return False, f"failed: {' '.join(cmd)}"
    return True, "runs survive a killed worker, restarts, outages and an upgrade"


def gate_second_review(notes: str | None) -> tuple[bool, str]:
    """Another reader's report, on a protected change: not the first one handed in again."""
    if not notes:
        return False, ("give a second reader, who has not seen the first report, what "
                       "`feature_gate.py review-prompt second-review` prints")
    stop = too_many_rounds("second-review")
    if stop:
        return False, stop
    # Before it is recorded: as a round that passed, it set the count of failed ones back.
    given = ROOT / notes
    first = REVIEW_NOTES.read_text() if REVIEW_NOTES.is_file() else None
    if given.is_file() and given.read_text() == first:
        return False, f"{notes} is the first review again"
    return review_from_notes(notes, "second reader", "second-review")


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
                    "severity": {"type": "string", "enum": ["blocker", "note"]},
                    "where": {"type": "string"},
                    "problem": {"type": "string"},
                },
                "required": ["severity", "where", "problem"],
            },
        },
    },
    "required": ["verdict", "findings"],
}

# Tried on 29 merged changes that held a known bug (docs/feature-workflow.md, stage 5).
REVIEW_PROMPT = """You are an independent reviewer of a change in this repository. You did not write it. Your job
is to find what is wrong with it: the bugs a user would meet, not whether the author's claims
sound right.

The change is the diff `git diff <base>` (committed and uncommitted), plus the new files of
`git status`. Read the changed code, and the code it calls and is called by. <map>

Ask these of every behaviour the diff adds or touches:
1. Combined with another feature or setting, does it still hold? Retries, splitting into jobs,
   parking, dedup, fan-out, templates, TLS, a second option of the same call, a setting that was
   already in the URL, the query or the config.
2. Is it the same through every way in: the API, the console, a schedule, the DLQ,
   `start_pipeline`, `reflowfy test`, local and distributed mode?
3. What happens with odd values: None, NaN, empty, 0, very large numbers, lists, dates and other
   types a driver returns, text holding `{{`, `%`, `/`, quotes or a line break, names that only
   look like something else?
4. Where else does the same rule live? Find the other copies and compare: a count and the query
   it counts, a check and the thing it checks, the masking of one place and the next.
5. Can a password, a token or a record's value reach a log, a trace, an error message or an
   answer?
6. Does it survive an upgrade, a second process, a restart half way, a lost connection, clocks
   that differ, work still under way when another part of it fails?

Work through them; do not only bear them in mind. For each function, option or route the diff
touches, list its other options and the settings, fields and types that can reach it, and check
the ones that change what it does. Most bugs that got past earlier reviews were of this kind:
the new part was right on its own and wrong with something that was already there.

Read docs/factory/known-mistakes.md: the kinds of bug this project has had again and again.

Find out by running: write small scripts in a temporary folder outside the repository (never
change the repository itself) that call the changed code with the values you doubt, and read
what comes back. Read the code of a library when the answer depends on it. A service you cannot
start is no reason to stop: say what you could not run.

Then the tests: a promise whose test would pass whatever the code does is a finding too, and so
is an outcome (a drop, a skip, a new end state) that no log, job stat or metric shows.

Write each finding as
  [blocker] file:line: what goes wrong. Who meets it: <who does what, and what they get> or
  Disagrees with: <the other place>. Seen by: <what you ran and what it printed, or "read only">
A blocker names someone who meets the problem doing something reasonable, or two places that
disagree. Records lost, repeated, changed or sent to the wrong place, a secret shown, a run that
hangs or cannot start: always a blocker, also when you only read it, when it is rare, or when
the code around it had it already and the change now relies on it. Anything else you noticed
(style, a rare case nobody reaches, a wish) is
  [note] ...
and does not send the change back. Any other problem that was there before the change is a note.
End with a line `ran: <what you ran>` and a line `verdict: pass`, or `verdict: fail` when there
is a blocker."""

CONSOLE_READING = """
This change is to the web console. Open the changed page in a browser at PC size (the console is
not made for phones) and use it as its user would: every new control, a long name, no data, an
answer that fails. Add a line `opened: <page> <width>x<height>` for each page.
"""

DOCS_READING = """
The pages users read about this change are in {repo}: `git -C {repo} diff {base} -- {pages}`.
Hold what they say against the code, and run their examples where you can. A blocker too: a name,
default, value, error text or order that the code does not have, and a behaviour a user meets in
the diff that no page tells. Add a line `docs: <the pages you compared>`.
"""

LATER_ROUND = """
This is round {number}. Earlier rounds read the whole change; do not read it all again.
1. For each blocker below: is its cause gone, or only the case it names? Try it again.
2. Read what changed since (`git diff {since} -- {files}`) as the change under review, with the
   questions above: a fix is new code. A blocker elsewhere counts only if this fix made it.

The last report:
{report}
"""


REVIEW_NOTES = STAMPS / "review-notes.md"
SECOND_REVIEW_NOTES = STAMPS / "second-review-notes.md"
MAX_REVIEW_ROUNDS = 3


def of_this_change(head: str) -> bool:
    """Whether what was done at that commit was for this change: not for one that has merged, or
    that the branch was restarted from under the same name."""
    base = base_ref()
    return git("merge-base", head, "HEAD") == head and (
        head == base or git("merge-base", head, base) != head)


def snapshot() -> str:
    """A commit of the files as they are, new ones too. It changes no branch and no index."""
    with tempfile.TemporaryDirectory() as folder:
        env = {**os.environ, "GIT_INDEX_FILE": f"{folder}/index"}
        out = ""
        identity = ["-c", "user.name=gate", "-c", "user.email=gate@localhost"]
        for args in (["read-tree", "HEAD"], ["add", "--all"], ["write-tree"]):
            out = subprocess.run(["git", *args], cwd=ROOT, env=env, capture_output=True,
                                 text=True, check=True).stdout.strip()
        return git(*identity, "commit-tree", out, "-p", "HEAD", "-m", "feature gates: a snapshot")


def rounds_of(gate: str) -> tuple[Path, list[dict[str, str]]]:
    """This branch's rounds of a review: verdict, report, and the code it was about."""
    branch = git("branch", "--show-current").strip() or "detached"
    path = STAMPS / f"{gate}-rounds-{branch.replace('/', '-')}.json"
    rounds = json.loads(path.read_text()) if path.is_file() else []
    return path, [r for r in rounds if of_this_change(r["head"])]


def failed_rounds(rounds: list[dict[str, str]]) -> int:
    """How many rounds have failed since the last that passed."""
    verdicts = [r["verdict"] for r in rounds]
    return len(verdicts) if "pass" not in verdicts else verdicts[::-1].index("pass")


def too_many_rounds(gate: str) -> str | None:
    limit = int(os.environ.get("REFLOWFY_REVIEW_ROUNDS") or MAX_REVIEW_ROUNDS)
    failed = failed_rounds(rounds_of(gate)[1])
    if failed < limit:
        return None
    return (f"{failed} rounds of {gate} found blockers. Stop and ask the user: show what is still "
            "open, with your recommendation (fix it another way, make the change smaller, or "
            "accept it and say so in the pull request). Another round is theirs to allow: "
            f"REFLOWFY_REVIEW_ROUNDS={failed + 1}")


def record_round(gate: str, verdict: str, report: str) -> None:
    path, rounds = rounds_of(gate)
    if rounds and rounds[-1]["report"] == report:
        return  # the same report handed in again is not another round
    STAMPS.mkdir(exist_ok=True)
    this = {"verdict": verdict, "report": report, "code": snapshot(),
            "head": git("rev-parse", "HEAD")}
    path.write_text(json.dumps([*rounds, this], indent=2) + "\n")


def review_prompt(gate: str) -> str:
    """What a reader of the change is told: `claude -p`, or a subagent where it cannot run."""
    base = base_ref()
    files = changed_files(base)
    maps = [f for f in files if f.startswith("docs/features/") and f.endswith(".toml")]
    listed = (f"The coverage map {', '.join(maps)} lists what\nthe change promises and the test that "
              "proves each promise. Where it names a plan (`plan = `), the user approved that plan:\n"
              "a difference between it and the code is a blocker. Where it says `no_plan` although a\n"
              "user writes or sees something new, that is one too.") if maps else ""
    prompt = REVIEW_PROMPT.replace("<base>", base).replace("<map>", listed)
    if "console" in lanes(base, files):
        prompt += "\n" + CONSOLE_READING
    docs_from, pages = changed_pages()
    if pages:
        prompt += "\n" + DOCS_READING.format(repo=docs_dir(), base=docs_from,
                                             pages=" ".join(pages))
    rounds = rounds_of(gate)[1]
    if rounds:
        last, now = rounds[-1], snapshot()
        # git may have cleaned an old snapshot away; then the whole change is read again.
        code = git("rev-parse", "--verify", "--quiet", f"{last['code']}^{{commit}}") or base
        since = sorted(git_names("diff", "--name-only", "--no-renames", "-z", code, now)
                       & set(files))
        prompt += "\n" + LATER_ROUND.format(number=len(rounds) + 1, since=f"{code} {now}",
                                            files=" ".join(since) or "(nothing)",
                                            report=last["report"])
    return prompt


def review_from_notes(notes: str, why: str, gate: str = "review") -> tuple[bool, str]:
    """Where `claude -p` cannot run (not installed, or not signed in, as in a Claude Code
    cloud container), a read-only subagent reviewer's report, given with --notes. It must
    end its findings with a `verdict: pass` line and hold no `[blocker]` finding."""
    # Only a file in this checkout or the temp dir: the path comes from the command line.
    path = (ROOT / notes).resolve()
    if not any(path.is_relative_to(d) for d in (ROOT, Path(tempfile.gettempdir()).resolve())):
        return False, f"{notes}: give a review file inside the repo or {tempfile.gettempdir()}"
    text = path.read_text() if path.is_file() else ""
    if len(text.strip()) < 200:
        return False, f"{notes}: missing or too short to be a review"
    lines = [ln.strip().lower() for ln in text.splitlines()]
    if not any(ln.startswith("ran:") for ln in lines):
        return False, f"{notes}: no `ran:` line: what did the reader run?"
    if changed_pages()[1] and not any(ln.startswith("docs:") for ln in lines):
        return False, f"{notes}: no `docs:` line: which docs pages did the reader compare?"
    if any(re.match(r"[-*\d.) ]*\[blocker\]", ln) or ln.replace(" ", "") == "verdict:fail"
           for ln in lines):
        record_round(gate, "fail", text)
        return False, f"{notes}: the review lists blockers; fix them and review again"
    if not any(ln.replace(" ", "") == "verdict:pass" for ln in lines):
        return False, f"{notes}: no `verdict: pass` line"
    record_round(gate, "pass", text)
    (REVIEW_NOTES if gate == "review" else SECOND_REVIEW_NOTES).write_text(text)
    return True, f"subagent review recorded from {notes} ({why})"


def claude_unavailable(reply: dict[str, Any]) -> bool:
    """`claude -p` answered, but cannot work here: it is not signed in."""
    return bool(reply.get("is_error")) and bool(
        re.search(r"sign(ed)?[ -]in|log(ged)?[ -]in|authenticat", str(reply.get("result")), re.I))


REVIEW_FALLBACK = ("give a subagent that did not write the change what `feature_gate.py "
                   "review-prompt` prints, have it write its report to a file, and run "
                   "`run review --notes <file>`")


def gate_review(files: list[str], notes: str | None = None) -> tuple[bool, str]:
    stop = too_many_rounds("review")
    if stop:
        return False, stop
    base = base_ref()
    if "console" in lanes(base, files) or not needs_map(lanes(base, files)):
        return console_review(notes)
    _, _, problems_ = load_map(files)
    if problems_:
        return False, "coverage map: " + "; ".join(problems_)
    claude = shutil.which("claude")
    if claude is None:
        if notes:
            return review_from_notes(notes, "the claude CLI is not installed")
        return False, "the claude CLI is not installed: " + REVIEW_FALLBACK
    scratch = tempfile.mkdtemp(prefix="reflowfy-review-")
    cmd = [
        claude, "-p", f"{review_prompt('review')}\nYour temporary folder: {scratch}",
        "--output-format", "json", "--json-schema", json.dumps(REVIEW_SCHEMA),
        "--allowedTools", "Read", "Grep", "Glob",
        "Bash(git diff:*)", "Bash(git status:*)", "Bash(git log:*)", "Bash(git show:*)",
        # To try the changed code: a file it changed here fails the gate ("files changed").
        f"Write(/{scratch}/**)", "Bash(uv run python:*)", "Bash(python3:*)",
        f"Bash(git -C {docs_dir()} diff:*)",
        "--add-dir", scratch, *([str(docs_dir())] if changed_pages()[1] else []),
        "--no-session-persistence",
    ]
    if os.environ.get("REFLOWFY_REVIEW_MODEL"):
        cmd += ["--model", os.environ["REFLOWFY_REVIEW_MODEL"]]
    print("\n$ claude -p <review prompt> (it writes to a temporary folder only)", flush=True)
    # The reviewer is a Claude Code session too: REFLOWFY_GATE_REVIEWER makes this
    # repo's hooks stand aside for it.
    try:
        out = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=1800,
                             env={**os.environ, "REFLOWFY_GATE_REVIEWER": "1"})
    except subprocess.TimeoutExpired:
        return False, "the reviewer took more than 30 minutes; run it again"
    try:
        reply = json.loads(out.stdout)
        if claude_unavailable(reply):
            if notes:
                return review_from_notes(notes, "claude -p is not signed in here")
            return False, "claude -p is not signed in here: " + REVIEW_FALLBACK
        result = reply.get("structured_output") or json.loads(reply.get("result") or "{}")
        verdict, findings = result["verdict"], result.get("findings", [])
    except (ValueError, KeyError, TypeError):
        return False, f"the reviewer gave no verdict: {(out.stderr or out.stdout)[-400:]}"
    STAMPS.mkdir(exist_ok=True)
    (STAMPS / "review.json").write_text(json.dumps(result, indent=2) + "\n")
    lines = [f"[{f.get('severity')}] {f.get('where')}: {f.get('problem')}" for f in findings]
    print("\n".join(lines) or "no findings")
    failed = verdict != "pass" or any(f.get("severity") == "blocker" for f in findings)
    record_round("review", "fail" if failed else "pass", "\n".join(lines))
    if failed:
        return False, "the reviewer found blockers (.feature-gates/review.json):\n    " + \
            "\n    ".join(lines)
    return True, f"independent review passed ({len(findings)} note(s))"


OPENED = re.compile(r"^opened:\s*\S+", re.M | re.I)


def console_review(notes: str | None) -> tuple[bool, str]:
    """A console change is read by someone who used it: `claude -p` here has no browser."""
    if not notes:
        return False, ("have a subagent that did not write the change open the changed page in a "
                       "browser at PC size and use it, and give its report with --notes")
    path = (ROOT / notes).resolve()
    if path.is_file() and not OPENED.search(path.read_text()):
        return False, f"{notes}: no `opened: <page> <width>x<height>` line: which page was used?"
    return review_from_notes(notes, "the changed page was used in a browser")


def docs_dir() -> Path:
    raw = os.environ.get("REFLOWFY_DOCS_DIR")
    return Path(raw).expanduser() if raw else ROOT.parent / "reflowfy-docs"


def docs_git(*args: str) -> str:
    out = subprocess.run(["git", "-C", str(docs_dir()), *args], capture_output=True, text=True)
    return out.stdout.strip() if out.returncode == 0 else ""


def is_docs_clone() -> bool:
    return "reflowfy-docs" in docs_git("config", "--get", "remote.origin.url").lower()


def docs_base() -> str:
    """Where the docs branch left its main."""
    refs = ("origin/main", "main", "origin/master", "master")
    return next((base for ref in refs if (base := docs_git("merge-base", "HEAD", ref))), "HEAD")


def changed_pages() -> tuple[str, list[str]]:
    """The pages this docs branch changed, for the reviewer. A new page counts once git has it."""
    if not is_docs_clone():
        return "", []
    base = docs_base()
    return base, docs_git("diff", "--name-only", base, "--", "docs/").splitlines()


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
    if not is_docs_clone():
        return False, (f"no reflowfy-docs clone at {docs_dir()}: clone it there, or set "
                       "REFLOWFY_DOCS_DIR")
    changed = set(docs_git("diff", "--name-only", f"{docs_base()}..HEAD").splitlines())
    missing = [p for p in pages if p not in changed]
    if missing:
        return False, ("not changed in a commit on the docs branch (vs its main): "
                       + ", ".join(missing))
    if docs_git("status", "--porcelain", "--", *pages):
        return False, "uncommitted changes to " + ", ".join(pages) + ": commit them"
    if not docs_git("branch", "-r", "--contains", "HEAD"):
        return False, "push the reflowfy-docs branch first (no remote branch has its HEAD)"
    branch = docs_git("rev-parse", "--abbrev-ref", "HEAD")
    return True, f"docs updated on reflowfy-docs {branch}@{docs_git('rev-parse', '--short', 'HEAD')}: " \
        + ", ".join(pages)


def gate_sync(files: list[str]) -> tuple[bool, str]:
    """The branch contains the latest origin/main, so the other gates test what will merge.
    Run it first: merging main after the gates passed can make them all stale."""
    if not run(["git", "fetch", "--quiet", "origin", "main"]):
        return False, "could not fetch origin/main"
    main = git("rev-parse", "origin/main")
    if subprocess.run(["git", "merge-base", "--is-ancestor", main, "HEAD"],
                      cwd=ROOT, check=False).returncode != 0:
        behind = git("rev-list", "--count", "HEAD..origin/main")
        return False, (f"the branch is {behind} commit(s) behind origin/main: run "
                       "`git merge --no-edit origin/main`, resolve any conflict, commit, then "
                       "run the gates (a merge that changes the feature's files makes them stale)")
    return True, f"contains origin/main@{main[:12]}"


def ci_pythons() -> list[str]:
    """The unit job's Python matrix in the CI workflow, minus the venv's own version (the
    unit gate already ran on that one)."""
    try:
        text = TESTS_WORKFLOW.read_text()
    except OSError:
        return []
    m = re.search(r"python-version:\s*\[([^\]]*)\]", text)
    versions = re.findall(r"\b\d{1,2}\.\d{1,3}\b", m.group(1)) if m else []
    venv = subprocess.run(["uv", "run", "--all-extras", "python", "-c",
                           "import sys; print(f'{sys.version_info[0]}.{sys.version_info[1]}')"],
                          cwd=ROOT, capture_output=True, text=True, check=False).stdout.strip()
    return [v for v in versions if v != venv]


def gate_ci(files: list[str]) -> tuple[bool, str]:
    """What CI runs that the unit gate does not, as CI runs it: the CLI suite (reflowfy from
    the source tree, not installed) and the unit suite on CI's other Python versions."""
    steps = [["uv", "run", "--all-extras", "pytest", "tests/cli", "-q", "-n", "auto",
              "--timeout=600", "-p", "no:randomly"]]
    pythons = ci_pythons()
    steps += [["uv", "run", "--isolated", "--python", v, "--all-extras", "pytest",
               "tests/unit", "-q", "-n", "auto", "--timeout=300", "-p", "no:cacheprovider"]
              for v in pythons]
    env = {"REFLOWFY_CLI_FROM_SOURCE": "1"}
    for cmd in steps:
        if not run(cmd, env=env):
            return False, f"failed as CI would: {' '.join(cmd)}"
    return True, "tests/cli passed" + (f"; unit suite passed on Python {', '.join(pythons)}"
                                       if pythons else "")


def github_repo() -> str | None:
    m = re.search(r"github\.com[:/]([^/\s]+/[^/\s]+?)(?:\.git)?/?$",
                  git("config", "--get", "remote.origin.url"))
    return m.group(1) if m else None


def gh_json(path: str) -> Any:
    out = subprocess.run(["gh", "api", path], cwd=ROOT, capture_output=True, text=True,
                         check=False)
    if out.returncode != 0:
        raise RuntimeError((out.stderr or out.stdout).strip()[-300:])
    return json.loads(out.stdout)


PR_PENDING = STAMPS / "pr-pending.json"
GREEN = ("success", "neutral", "skipped")


def gate_pr(files: list[str]) -> tuple[bool, str]:
    """The PR is open for this branch at HEAD, merges cleanly, and every check on it (unit
    jobs, SonarCloud, ...) passed. While checks still run it records that it is waiting, and
    the Stop hook lets the agent end its turn until CI wakes it."""
    PR_PENDING.unlink(missing_ok=True)
    repo, head = github_repo(), git("rev-parse", "HEAD")
    branch = git("rev-parse", "--abbrev-ref", "HEAD")
    if repo is None or shutil.which("gh") is None:
        return False, "needs the gh CLI and a github.com origin to read the PR's checks"
    try:
        owner = repo.split("/")[0]
        pulls = gh_json(f"repos/{repo}/pulls?state=open&head={owner}:{branch}")
        if not pulls:
            return False, (f"no open PR for {branch}: push, open it (and the reflowfy-docs PR "
                           "when the docs gate named pages), then run pr")
        number = pulls[0]["number"]
        if pulls[0]["head"]["sha"] != head:
            return False, f"PR #{number} is not at HEAD {head[:12]}: push your last commits"
        pull = gh_json(f"repos/{repo}/pulls/{number}")
        runs = gh_json(f"repos/{repo}/commits/{head}/check-runs?per_page=100")["check_runs"]
    except (RuntimeError, ValueError, KeyError, IndexError, TypeError) as exc:
        return False, f"could not read the PR from GitHub: {exc}"
    if not re.search(r"^Gates: \d+ review rounds, \d+ minutes", pull.get("body") or "", re.M):
        return False, (f"PR #{number}: put the line `feature_gate.py summary` prints in its "
                       "description; the numbers of each release are read from there")
    if pull.get("mergeable") is False:
        return False, f"PR #{number} conflicts with main: run sync, merge, push"
    waiting = [r["name"] for r in runs if r.get("status") != "completed"]
    if not runs or waiting:
        STAMPS.mkdir(exist_ok=True)
        PR_PENDING.write_text(json.dumps({"fingerprint": fingerprint(files), "pr": number}))
        return False, (f"PR #{number}: CI still running ({', '.join(waiting) or 'no checks yet'})"
                       ". End your turn and let the PR's CI wake you, then run pr again")
    # What the user allowed here, GitHub does not know: its gate-check stays red, for them to see.
    allowed = {"gate-check"} if any(os.environ.get(f"REFLOWFY_GATE_{name}") for name in (
        "LANE", "ALLOW_MARKERS", "ALLOW_CONFIG")) else set()
    red = [f"{r['name']}: {r.get('conclusion')} {r.get('details_url', '')}" for r in runs
           if r.get("conclusion") not in GREEN and r["name"] not in allowed]
    if red:
        return False, f"PR #{number} checks failed (fix, push, run pr):\n    " + \
            "\n    ".join(red)
    return True, f"PR #{number} at {head[:12]}: {len(runs)} check(s) green, mergeable"


def pr_pending(files: list[str]) -> bool:
    try:
        data = json.loads(PR_PENDING.read_text())
    except (OSError, ValueError):
        return False
    return bool(data.get("fingerprint") == fingerprint(files))


GATES: dict[str, Callable[[list[str]], tuple[bool, str]]] = {
    "sync": gate_sync,
    "ci": gate_ci,
    "pr": gate_pr,
    "quality": gate_quality,
    "unit": gate_unit,
    "e2e": gate_e2e,
    "e2e-dist": gate_e2e_dist,
    "console": gate_console,
    "proof": gate_proof,
    "faults": gate_faults,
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


MAX_CLAUDE_MD_LINES = 200
RULES = ".claude/rules"


def rules_problems() -> list[str]:
    """CLAUDE.md is read in every session, so it stays short; the rest is a rules file of its
    area, which loads by its ``paths``. Without them it would load in every session too."""
    found: list[str] = []
    main = ROOT / "CLAUDE.md"
    lines = len(main.read_text().splitlines()) if main.is_file() else 0
    if lines > MAX_CLAUDE_MD_LINES:
        found.append(f"CLAUDE.md has {lines} lines, more than {MAX_CLAUDE_MD_LINES}: move what "
                     f"matters for one area to its file in {RULES}/")
    tracked = git("ls-files").splitlines()
    for rule in sorted((ROOT / RULES).glob("**/*.md")):
        name = rule.relative_to(ROOT).as_posix()
        head = re.match(r"---\npaths:\n((?:  - \"[^\"\n]+\"\n)+)---\n", rule.read_text())
        if head is None:
            found.append(f"{name}: starts without a `paths:` list (`  - \"pattern\"` lines), so it "
                         "would load in every session")
            continue
        for pattern in re.findall(r'"([^"]+)"', head.group(1)):
            if not any(path_matches(name_, pattern) for name_ in tracked):
                found.append(f"{name}: no file matches {pattern!r}: was it moved?")
        if rule.name not in (main.read_text() if main.is_file() else ""):
            found.append(f"{name}: not in CLAUDE.md's table, so nobody who works by shell finds it")
    return found


def path_matches(name: str, pattern: str) -> bool:
    """As Claude Code reads a rule's pattern: ``*`` stays in one folder, ``**`` does not."""
    regex = re.escape(pattern).replace(r"\*\*/", "(?:.*/)?").replace(r"\*\*", ".*")
    return re.fullmatch(regex.replace(r"\*", "[^/]*"), name) is not None


def static_problems(base: str, files: list[str]) -> list[str]:
    """What is wrong with the diff itself: rules files, config, markers, the coverage map."""
    found = rules_problems()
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
    return found + [f"coverage map: {p}" for p in map_problems(base, files)]


def problems(before_push: bool = False) -> list[str]:
    """What stands between the change and done; ``before_push`` leaves out the gates that
    need the branch pushed (what `git push` waits for)."""
    try:
        base = base_ref()
        files = changed_files(base)
    except NothingToCompare as exc:
        return [f"cannot tell what changed: {exc}"]
    needed = needed_gates(lanes(base, files))
    found = static_problems(base, files)
    for gate in needed:
        if before_push and gate in AFTER_PUSH:
            continue
        state = gate_state(gate, files)
        if state == "passed":
            continue
        hint = {"ponytail": " --notes <review file>",
                "review": " (or --notes <subagent review> where claude -p cannot run)",
                "second-review": " --notes <another reviewer's report>",
                "docs": " --pages <reflowfy-docs pages> | --none \"<why>\""}.get(gate, "")
        found.append(f"gate '{gate}' {state}: run "
                     f"`python3 scripts/feature_gate.py run {gate}{hint}`")
    return found


# --------------------------------------------------------------------------- commands


def current_lanes() -> set[str]:
    base = base_ref()
    return lanes(base, changed_files(base))


def times_path() -> Path:
    branch = git("rev-parse", "--abbrev-ref", "HEAD")
    return STAMPS / f"times-{branch.replace('/', '-')}.log"


def summary() -> str:
    """The line of the pull request that scripts/factory_numbers.py reads at a release."""
    rounds = sum(len(rounds_of(gate)[1]) for gate in ("review", "second-review"))
    path = times_path()
    ran = [ln.split() for ln in path.read_text().splitlines()] if path.is_file() else []
    mine = {head for head in {head for _, _, head in ran} if of_this_change(head)}
    seconds = sum(float(took) for _, took, head in ran if head in mine)
    return f"Gates: {rounds} review rounds, {round(seconds / 60)} minutes"


def cmd_run(gate: str, notes: str | None, pages: list[str], none: str | None) -> int:
    # `all` runs the checks in order; ponytail and docs need their own call.
    if gate == "all":
        apart = ("ponytail", "second-review", "docs", "pr")
        order = [g for g in needed_gates(current_lanes()) if g not in apart]
    else:
        order = [gate]
    for name in order:
        base = base_ref()
        files = changed_files(base)
        fp = files_fp(name, files)
        started = time.monotonic()
        if name == "ponytail":
            ok, detail = gate_ponytail(files, notes)
        elif name == "docs":
            ok, detail = gate_docs(pages, none)
        elif name == "review":
            ok, detail = gate_review(files, notes)
        elif name == "second-review":
            ok, detail = gate_second_review(notes)
        elif name in GATES:
            ok, detail = GATES[name](files)
        else:
            print(f"unknown gate {name!r}; one of {', '.join(ALL_GATES)}, all, fast")
            return 2
        if ok and files_fp(name, changed_files(base)) != fp:
            ok, detail = False, "files changed while the gate ran; run it again"
        STAMPS.mkdir(exist_ok=True)
        with times_path().open("a") as times:  # one line each: `run fast` runs gates at once
            times.write(f"{name} {time.monotonic() - started:.1f} {git('rev-parse', 'HEAD')}\n")
        print(f"\n[{'PASS' if ok else 'FAIL'}] {name}: {detail}")
        if not ok:
            return 1
        # gate_fp after the gate: sync's fetch may have moved origin/main.
        write_stamp(name, gate_fp(name, files), base, detail)
    return 0


# `run fast`: sync, then these lanes side by side. Each lane runs its gates in order and
# stops at its first failure. e2e mostly waits on Docker (image builds, service start-up,
# teardown), so it overlaps the CPU-bound lane; ci stays after unit in one lane because
# both use every core. e2e-dist is not here: it needs its own stack, which shares the e2e
# containers' names, so it runs after.
# The old code's Docker run (proof) uses the same containers as e2e, so it follows it.
FAST_LANES = (("quality", "unit", "ci", "console"), ("e2e", "proof"), ("review",))


def cmd_fast(notes: str | None) -> int:
    if cmd_run("sync", None, [], None) != 0:
        return 1
    logs = STAMPS / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    needed = needed_gates(current_lanes())
    side_by_side = [[g for g in lane if g in needed] for lane in FAST_LANES]
    script = str(Path(__file__).resolve())
    started = time.time()

    def lane_cmd(lane: list[str]) -> str:
        # One shell per lane: `a && b && c`, each gate's output in its own log.
        steps = []
        for gate in lane:
            extra = f" --notes {json.dumps(notes)}" if gate == "review" and notes else ""
            steps.append(f"{json.dumps(sys.executable)} {json.dumps(script)} run {gate}{extra}"
                         f" > {json.dumps(str(logs / (gate + '.log')))} 2>&1")
        return " && ".join(steps)

    procs = [(lane, subprocess.Popen(["bash", "-c", lane_cmd(lane)], cwd=ROOT))
             for lane in side_by_side if lane]
    for lane, _ in procs:
        print(f"lane {' -> '.join(lane)}: logs in {logs.relative_to(ROOT)}/", flush=True)
    for _, proc in procs:
        proc.wait()
    files = changed_files(base_ref())
    failed = False
    for lane, _ in procs:
        for gate in lane:
            state = gate_state(gate, files)
            detail = (read_stamp(gate) or {}).get("detail", "") if state == "passed" else ""
            if state != "passed":
                log = logs / f"{gate}.log"
                tail = log.read_text(errors="replace").strip().splitlines()[-1:] \
                    if log.is_file() else []
                detail = tail[0] if tail else "did not run (an earlier gate in its lane failed)"
                failed = True
            print(f"[{'PASS' if state == 'passed' else 'FAIL'}] {gate}: {detail}")
    print(f"\nrun fast: {time.time() - started:.0f} s after sync"
          + ("; next: " + ", ".join(
              g for g in needed if gate_state(g, files) != "passed") if not failed else ""))
    return 1 if failed else 0


def cmd_status() -> int:
    base = base_ref()
    files = changed_files(base)
    found = lanes(base, files)
    required = needed_gates(found)
    print(f"base {base[:12]}  changed files {len(files)}  lane: {strictest(found)}")
    for gate in ALL_GATES:
        stamp = read_stamp(gate) or {}
        mark = "required" if gate in required else "-"
        state = gate_state(gate, files)
        print(f"  {gate:13} {state:8} {mark:9} {stamp.get('detail', '')}")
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
    """The checks that need no stamps: the coverage map, markers, config."""
    base = base_ref()
    files = changed_files(base)
    print(f"lane: {strictest(lanes(base, files))}")
    issues = static_problems(base, files)
    for issue in issues:
        print(f"- {issue}")
    print("diff checks pass" if not issues else "diff checks failed")
    return 1 if issues else 0


def cmd_verify(before_push: bool = False) -> int:
    issues = problems(before_push)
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
    touched = [p for p in PROTECTED if p.rstrip("/") in rest]
    touched += [str(u) for u in USER_SETTINGS if str(u) in rest or "~/.claude/settings" in rest]
    if touched and WRITE_OPS.search(rest):
        return deny(f"this command could change {', '.join(touched)}, which belong to the "
                    "feature gates; only the user changes them.")
    if re.search(r"\bgit\s+push\b", command):
        issues = problems(before_push=True)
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
    if not problems(before_push=True) and pr_pending(changed_files(base_ref())):
        counter.unlink(missing_ok=True)
        print(json.dumps({"systemMessage": "Pushed and the PR is open; its CI is still "
                          "running. The agent runs `feature_gate.py run pr` again when CI "
                          "reports."}))
        return 0
    # Block once per state of the work (the changes and what is missing), not on every turn:
    # while a gate cannot pass yet, blocking each reply 3 times made the agent loop on every
    # message. A new edit, or a gate passing or going stale, is a new state and blocks again.
    try:
        work = fingerprint(changed_files(base_ref()))
    except NothingToCompare:
        work = "unknown"
    key = hashlib.sha256((work + "\n" + "\n".join(issues)).encode()).hexdigest()
    try:
        seen = json.loads(counter.read_text())
    except (OSError, ValueError):
        seen = {}
    blocks = int(seen.get("blocks", 0)) if isinstance(seen, dict) and seen.get("key") == key else 0
    limit = int(os.environ.get("REFLOWFY_GATE_MAX_BLOCKS", "1"))
    STAMPS.mkdir(exist_ok=True)
    if blocks >= limit:
        print(json.dumps({"systemMessage": "Feature gates NOT satisfied (nothing changed since "
                          "the agent was last stopped for this):\n- " + "\n- ".join(issues)}))
        return 0
    counter.write_text(json.dumps({"key": key, "blocks": blocks + 1}))
    print(json.dumps({"decision": "block", "reason": (
        "The feature is not done: the feature gates (docs/feature-workflow.md) are not "
        "satisfied.\n- " + "\n- ".join(issues) + "\nPass them, or tell the user exactly which "
        "gate you cannot run here and why. Never edit the gates or weaken a test to pass."
    )}))
    return 0


def option(rest: list[str], flag: str) -> str | None:
    return rest[rest.index(flag) + 1] if flag in rest[:-1] else None


def main(argv: list[str]) -> int:
    if not argv:
        print(__doc__)
        return 2
    cmd, rest = argv[0], argv[1:]
    if cmd == "run" and rest[:1] == ["fast"]:
        return cmd_fast(option(rest, "--notes"))
    if cmd == "run" and rest:
        pages = [p.strip() for p in (option(rest, "--pages") or "").split(",") if p.strip()]
        return cmd_run(rest[0], option(rest, "--notes"), pages, option(rest, "--none"))
    if cmd == "summary":
        print(summary())
        return 0
    if cmd == "review-prompt":
        print(review_prompt(rest[0] if rest else "review"))
        return 0
    handlers: dict[str, Callable[[], int]] = {
        "status": cmd_status,
        "verify": lambda: cmd_verify("--before-push" in rest),
        "check": cmd_check,
        "install-git-hook": cmd_install_git_hook,
        "hook-edit": hook_edit,
        "hook-bash": hook_bash,
        "hook-stop": hook_stop,
    }
    if cmd in handlers:
        return handlers[cmd]()
    print(__doc__)
    return 2


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except NothingToCompare as exc:
        sys.exit(f"feature gates: cannot tell what changed: {exc}")
