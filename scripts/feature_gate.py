#!/usr/bin/env python3
"""Feature gates: what an agent must pass before it may finish or push a feature.

A *gate* is a set of real checks. Passing one writes a stamp in ``.feature-gates/``
tied to a fingerprint of every file changed since the base branch, so any later
edit makes every stamp stale and the gates must be passed again on the final code.

    python3 scripts/feature_gate.py status             # what is required, what is stale
    python3 scripts/feature_gate.py run quality        # ruff, black, pyright, mypy
    python3 scripts/feature_gate.py run unit           # unit suite + coverage gate
    python3 scripts/feature_gate.py run e2e            # changed tests/e2e files, Docker stack
    python3 scripts/feature_gate.py run e2e-dist       # changed tests/e2e_distributed files
    python3 scripts/feature_gate.py run ponytail --notes <file>   # record the /ponytail-review
    python3 scripts/feature_gate.py run all            # quality, unit, e2e, e2e-dist in order
    python3 scripts/feature_gate.py verify             # exit 1 listing what is missing

The hooks in .claude/settings.json call ``hook-edit``, ``hook-bash`` and ``hook-stop``.
Workflow: docs/feature-workflow.md. Stdlib only; runs on the system python3 (3.11+).

Settings (environment, set by the user in .claude/settings.json ``env``, never by an agent):
  REFLOWFY_REQUIRED_GATES       comma list, default "quality,unit,e2e,e2e-dist,ponytail"
  REFLOWFY_GATE_BASE            base ref to diff against, default merge-base with origin/main
  REFLOWFY_GATE_ALLOW_MARKERS=1 allow added skip/xfail/type: ignore/noqa/no-cover markers
  REFLOWFY_GATE_ALLOW_CONFIG=1  allow changes to pyproject's [tool.*] check settings
  REFLOWFY_GATE_MAX_BLOCKS      Stop blocks in a row before letting the agent stop, default 3
"""

from __future__ import annotations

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
ALL_GATES = ("quality", "unit", "e2e", "e2e-dist", "ponytail")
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


def changed_tests(files: list[str], prefix: str) -> list[str]:
    return [
        f
        for f in files
        if f.startswith(prefix)
        and Path(f).name.startswith("test_")
        and f.endswith(".py")
        and "/test_pipelines/" not in f
        and (ROOT / f).is_file()
    ]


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


def gate_state(gate: str, fp: str) -> str:
    stamp = read_stamp(gate)
    if stamp is None:
        return "missing"
    return "passed" if stamp.get("fingerprint") == fp else "stale"


# --------------------------------------------------------------------------- checks


def run(cmd: list[str], env: dict[str, str] | None = None) -> bool:
    print(f"\n$ {' '.join(cmd)}", flush=True)
    return subprocess.run(cmd, cwd=ROOT, env={**os.environ, **(env or {})}).returncode == 0


def junit_ok(path: Path) -> tuple[bool, str]:
    """At least one test passed, none failed or errored. A suite that skipped
    everything (no Docker stack, no deployment) proves nothing, so it fails."""
    try:
        root = ET.parse(path).getroot()
    except (OSError, ET.ParseError):
        return False, f"no test report at {path}"
    suites = [root] if root.tag == "testsuite" else list(root.iter("testsuite"))
    tests = sum(int(s.get("tests", 0)) for s in suites)
    bad = sum(int(s.get("failures", 0)) + int(s.get("errors", 0)) for s in suites)
    skipped = sum(int(s.get("skipped", 0)) for s in suites)
    passed = tests - bad - skipped
    summary = f"{passed} passed, {bad} failed/errored, {skipped} skipped"
    return bad == 0 and passed > 0, summary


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


def gate_unit(files: list[str]) -> tuple[bool, str]:
    if not any(f.startswith("tests/unit/") for f in files):
        return False, "no unit test added or changed under tests/unit/ for this feature"
    report = STAMPS / "unit-junit.xml"
    STAMPS.mkdir(exist_ok=True)
    ok = run(
        ["uv", "run", "--all-extras", "pytest", "tests/unit", "-q", "--cov", "--cov-report=term",
         "--timeout=300", "--timeout-method=thread", f"--junitxml={report}"]
    )
    good, summary = junit_ok(report)
    return ok and good, f"unit suite + coverage gate: {summary}"


def gate_e2e(files: list[str]) -> tuple[bool, str]:
    tests = changed_tests(files, "tests/e2e/")
    if not tests:
        return False, "no e2e test added or changed under tests/e2e/ (test_*.py)"
    if shutil.which("docker") is None or subprocess.run(
        ["docker", "info"], capture_output=True
    ).returncode != 0:
        return False, "Docker is not available: the e2e gate needs the Docker stack"
    summaries = []
    for i, test in enumerate(tests):
        report = STAMPS / f"e2e-{i}-junit.xml"
        STAMPS.mkdir(exist_ok=True)
        report.unlink(missing_ok=True)
        ok = run(["./scripts/run_e2e_tests.sh", "--test-file", test],
                 env={"PYTEST_ADDOPTS": f"--junitxml={report}"})
        good, summary = junit_ok(report)
        if not (ok and good):
            return False, f"{test}: {summary}"
        summaries.append(f"{test}: {summary}")
    return True, "; ".join(summaries)


def gate_e2e_dist(files: list[str]) -> tuple[bool, str]:
    tests = changed_tests(files, "tests/e2e_distributed/")
    if not tests:
        return False, "no distributed e2e test added or changed under tests/e2e_distributed/"
    missing = [v for v in ("E2E_DIST_MANAGER_URL", "E2E_DIST_SINK_URL") if not os.environ.get(v)]
    if missing:
        return False, (
            f"{', '.join(missing)} not set: bring up the distributed stack "
            "(docs/feature-workflow.md, stage 5) and export them"
        )
    report = STAMPS / "e2e-dist-junit.xml"
    STAMPS.mkdir(exist_ok=True)
    report.unlink(missing_ok=True)
    ok = run(["uv", "run", "--all-extras", "pytest", *tests, "-m", "not chaos", f"--junitxml={report}"])
    good, summary = junit_ok(report)
    return ok and good, f"{', '.join(tests)}: {summary}"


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


GATES: dict[str, Callable[[list[str]], tuple[bool, str]]] = {
    "quality": gate_quality,
    "unit": gate_unit,
    "e2e": gate_e2e,
    "e2e-dist": gate_e2e_dist,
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


def problems() -> list[str]:
    base = base_ref()
    files = changed_files(base)
    if not source_changed(files):
        return []
    fp = fingerprint(files)
    found = []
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
    for gate in required_gates():
        state = gate_state(gate, fp)
        if state != "passed":
            hint = " --notes <review file>" if gate == "ponytail" else ""
            found.append(f"gate '{gate}' {state}: run "
                         f"`python3 scripts/feature_gate.py run {gate}{hint}`")
    return found


# --------------------------------------------------------------------------- commands


def cmd_run(gate: str, notes: str | None) -> int:
    order = ["quality", "unit", "e2e", "e2e-dist"] if gate == "all" else [gate]
    for name in order:
        base = base_ref()
        files = changed_files(base)
        fp = fingerprint(files)
        if name == "ponytail":
            ok, detail = gate_ponytail(files, notes)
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
    return 0


def cmd_status() -> int:
    base = base_ref()
    files = changed_files(base)
    fp = fingerprint(files)
    required = required_gates()
    print(f"base {base[:12]}  changed files {len(files)}  source changed: {source_changed(files)}")
    for gate in ALL_GATES:
        stamp = read_stamp(gate) or {}
        mark = "required" if gate in required else "optional"
        print(f"  {gate:9} {gate_state(gate, fp):8} {mark:9} {stamp.get('detail', '')}")
    for issue in problems():
        print(f"  ! {issue}")
    return 0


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
    # Running the gate script is fine; only another mention of a gate file counts.
    rest = INVOCATION.sub(" ", command)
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
    issues = problems()
    counter = STAMPS / "stop-blocks"
    if not issues:
        counter.unlink(missing_ok=True)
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


def main(argv: list[str]) -> int:
    if not argv:
        print(__doc__)
        return 2
    cmd, rest = argv[0], argv[1:]
    if cmd == "run" and rest:
        notes = rest[rest.index("--notes") + 1] if "--notes" in rest[:-1] else None
        return cmd_run(rest[0], notes)
    handlers: dict[str, Callable[[], int]] = {
        "status": cmd_status,
        "verify": cmd_verify,
        "hook-edit": hook_edit,
        "hook-bash": hook_bash,
        "hook-stop": hook_stop,
    }
    if cmd in handlers:
        return handlers[cmd]()
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
