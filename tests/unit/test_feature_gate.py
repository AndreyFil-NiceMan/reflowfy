"""The feature gates: which ones a change needs, what proves it, and "nothing changed" kept
apart from "cannot tell what changed".

A base ref that a clone did not have made every changed file invisible, so for six days
`verify` answered "all feature gates pass" to any commit (2026-12-20 to 2026-12-26)."""

import fnmatch
import importlib.util
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
PUSH = json.dumps({"tool_input": {"command": "git push -u origin feature"}})


class Clone:
    def __init__(self, root: Path) -> None:
        self.root = root

    def git(self, *args: str) -> None:
        identity = ["-c", "user.name=t", "-c", "user.email=t@example.com"]
        subprocess.run(["git", *identity, *args], cwd=self.root, check=True, capture_output=True)

    def commit(self, name: str, text: str) -> None:
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        self.git("add", "-A")
        self.git("commit", "-qm", name)

    def gate(self, *args: str, base: "str | None" = None, stdin: str = "{}"):
        env = {k: v for k, v in os.environ.items() if not k.startswith("REFLOWFY_")}
        env.pop("GITHUB_OUTPUT", None)
        if base is not None:
            env["REFLOWFY_GATE_BASE"] = base
        return subprocess.run(
            [sys.executable, "scripts/feature_gate.py", *args],
            cwd=self.root,
            env=env,
            input=stdin,
            capture_output=True,
            text=True,
        )


@pytest.fixture
def clone(tmp_path: Path) -> Clone:
    """A branch off main with one commit that breaks the framework."""
    made = Clone(tmp_path)
    (tmp_path / "scripts").mkdir()
    shutil.copy(REPO / "scripts/feature_gate.py", tmp_path / "scripts/feature_gate.py")
    made.git("init", "-q", "-b", "main")
    (tmp_path / "pyproject.toml").write_text("")
    made.commit("reflowfy/planning.py", "def plan():\n    return 1\n")
    made.git("checkout", "-qb", "feature")
    made.commit("reflowfy/planning.py", "def plan():\n    return 1 / 0\n")
    return made


def test_a_committed_change_needs_the_gates(clone):
    verify = clone.gate("verify", "--before-push")
    assert verify.returncode == 1
    assert "gate 'unit' missing" in verify.stdout


def test_nothing_changed_still_passes(clone):
    clone.git("checkout", "-q", "main")
    assert clone.gate("verify").returncode == 0


@pytest.mark.parametrize("command", [["verify"], ["check"], ["status"], ["run", "quality"]])
def test_a_base_this_clone_does_not_have_fails_every_command(clone, command):
    result = clone.gate(*command, base="refs/gate-base/gone")
    assert result.returncode == 1
    assert "refs/gate-base/gone" in result.stdout + result.stderr
    assert "Traceback" not in result.stderr


def test_a_base_this_clone_does_not_have_blocks_the_push_and_the_stop(clone):
    push = clone.gate("hook-bash", base="refs/gate-base/gone", stdin=PUSH)
    decision = json.loads(push.stdout)["hookSpecificOutput"]
    assert decision["permissionDecision"] == "deny"
    assert "cannot tell what changed" in decision["permissionDecisionReason"]

    stop = json.loads(clone.gate("hook-stop", base="refs/gate-base/gone").stdout)
    assert stop["decision"] == "block"
    # Once for the same state of the work, as with any other gap.
    again = json.loads(clone.gate("hook-stop", base="refs/gate-base/gone").stdout)
    assert "NOT satisfied" in again["systemMessage"]


def test_a_clone_without_main_fails_and_says_what_to_fetch(clone):
    """It compared HEAD with itself, which hides every committed change."""
    clone.git("branch", "-qD", "main")
    verify = clone.gate("verify")
    assert verify.returncode == 1
    assert "git fetch origin main" in verify.stdout


def test_the_repository_names_no_base_of_its_own():
    """A ref in the shared settings exists in the clone it was made in, and in no other."""
    settings = json.loads((REPO / ".claude/settings.json").read_text())
    assert "REFLOWFY_GATE_BASE" not in settings.get("env", {})


# --------------------------------------------------------------------------- lanes


@pytest.fixture(scope="module")
def script():
    spec = importlib.util.spec_from_file_location("gate", REPO / "scripts/feature_gate.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def required(clone: Clone, **env: str) -> "tuple[str, list[str]]":
    lines = clone.gate("status", **env).stdout.splitlines()
    return lines[0].rpartition("lane: ")[2], [ln.split()[0] for ln in lines if " required" in ln]


SMALL = ["sync", "quality", "unit", "ci", "pr"]
NORMAL = "sync quality ponytail review unit ci proof e2e e2e-dist docs pr".split()


@pytest.mark.parametrize(
    "name, text, lane, gates",
    [
        ("CLAUDE.md", "x", "none", []),
        ("docs/x.md", "x", "none", []),
        ("tests/unit/test_x.py", "x = 1", "small", SMALL),
        ("reflowfy/__init__.py", '__version__ = "1.0.1"\n', "small", SMALL),
        ("ui/tests/unit/x.test.ts", "x", "small", SMALL),
        ("ui/src/App.tsx", "x", "console", ["sync", "console", "review", "docs", "pr"]),
        ("reflowfy/cli/main.py", "x = 1", "normal", NORMAL),
        ("reflowfy/helm/reflowfy/values.yaml", "replicas: 2\n", "normal", NORMAL),
        (
            "reflowfy/helm/reflowfy/templates/db.yaml",
            "volumeClaimTemplates: []\n",
            "protected",
            [*NORMAL[:-2], "faults", "second-review", "docs", "pr"],
        ),
        (
            "reflowfy/worker/job_store.py",
            "x = 1",
            "protected",
            [*NORMAL[:-2], "faults", "second-review", "docs", "pr"],
        ),
    ],
)
def test_the_files_a_change_touches_pick_its_gates(clone, name, text, lane, gates):
    clone.git("checkout", "-q", "main")
    clone.commit("reflowfy/__init__.py", '__version__ = "1.0.0"\n')
    clone.git("checkout", "-qb", "work")
    clone.commit(name, text)
    assert required(clone) == (lane, gates)


def test_a_version_bump_that_changes_more_is_not_one(clone):
    clone.git("checkout", "-q", "main")
    clone.commit("reflowfy/__init__.py", '__version__ = "1.0.0"\n')
    clone.git("checkout", "-qb", "work")
    clone.commit("reflowfy/__init__.py", '__version__ = "1.0.1"\nimport os\n')
    assert required(clone)[0] == "normal"


def test_a_mixed_change_takes_the_strictest_lane_and_the_gates_of_all(clone):
    clone.commit("ui/src/App.tsx", "x")
    lane, gates = required(clone)
    assert lane == "normal"
    assert set(gates) == {*NORMAL, "console"}


def test_every_protected_path_still_names_a_file(script):
    """A renamed module must not slip out of its lane."""
    files = [p.relative_to(REPO).as_posix() for p in (REPO / "reflowfy").rglob("*.py")]
    gone = [p for p in script.PROTECTED_LANE if not fnmatch.filter(files, p)]
    assert gone == []


# --------------------------------------------------------------------------- proofs

MAP = """
[[cover]]
what = "plan answers 2"
source = "reflowfy/planning.py"
unit = ["tests/unit/test_plan.py::test_plan"]
{extra}
[cover.observability]
none = "a pure function, nothing to observe"
"""
CROSSES_NOTHING = 'crosses = "nothing"'
PROOF = "from reflowfy.planning import plan\n\n\ndef test_plan():\n    assert plan() == 2\n"
GUARD = PROOF.replace("== 2", "> 0")


def planned(clone: Clone, extra: str, test: str = PROOF) -> None:
    clone.commit("reflowfy/planning.py", "def plan():\n    return 2\n")
    clone.commit("tests/unit/test_plan.py", test)
    clone.commit("docs/features/plan.toml", MAP.format(extra=extra))


@pytest.mark.parametrize(
    "extra, said",
    [
        (CROSSES_NOTHING, None),
        ("", "crosses must say"),
        ('crosses = "services"', "needs a new or changed e2e or e2e_dist test"),
        ('crosses = "workers"', "needs a new or changed e2e_dist test"),
        ('refactor = "same answers, one owner"', None),
        ('refactor = "x"', "refactor needs a real reason"),
        (
            CROSSES_NOTHING + '\nguards = {"tests/unit/test_plan.py::test_plan" = "stays"}',
            "needs a new or changed unit or e2e or e2e_dist test",
        ),
    ],
)
def test_a_promise_needs_a_new_test_only_where_the_behaviour_shows(clone, extra, said):
    planned(clone, extra)
    check = clone.gate("check")
    assert check.returncode == (1 if said else 0), check.stdout
    assert said is None or said in check.stdout


@pytest.fixture
def proof(clone, script, monkeypatch):
    """The proof gate on the clone, with this environment's pytest instead of `uv run`."""
    monkeypatch.setattr(script, "ROOT", clone.root)
    monkeypatch.setattr(script, "STAMPS", clone.root / ".feature-gates")
    monkeypatch.setattr(script, "OLD_CODE", clone.root / ".feature-gates/old-code")
    monkeypatch.delenv("REFLOWFY_GATE_BASE", raising=False)
    monkeypatch.delenv("REFLOWFY_GATE_LANE", raising=False)
    (clone.root / ".gitignore").write_text(".feature-gates/\n")

    def on_old_code(kind, tests, report):
        env = {**os.environ, "PYTHONPATH": str(script.OLD_CODE)}
        subprocess.run(
            [sys.executable, "-m", "pytest", *tests, "-q", "--continue-on-collection-errors"]
            + ["-p", "no:cacheprovider", "-p", "no:reflowfy_pytest", f"--junitxml={report}"],
            cwd=script.OLD_CODE,
            env=env,
            capture_output=True,
        )

    monkeypatch.setattr(script, "run_on_old_code", on_old_code)
    return lambda: script.gate_proof(script.changed_files(script.base_ref()))


def test_a_test_that_fails_on_the_old_code_is_a_proof(clone, proof):
    planned(clone, CROSSES_NOTHING)
    assert proof() == (True, "1 new test(s) fail on the old code")
    assert not (clone.root / ".feature-gates/old-code").exists()


def test_a_test_that_passes_on_the_old_code_is_refused(clone, proof):
    planned(clone, CROSSES_NOTHING, GUARD)
    ok, detail = proof()
    assert not ok
    assert "tests/unit/test_plan.py::test_plan: passed on the old code" in detail


def test_a_skipped_test_is_no_proof(clone, proof):
    skipped = PROOF.replace("def", "import pytest\n\n\n@pytest.mark.{}\ndef".format("skip"))
    planned(clone, CROSSES_NOTHING, skipped)
    ok, detail = proof()
    assert not ok
    assert "skipped on the old code" in detail


def test_a_test_of_new_code_is_told_apart_from_one_that_saw_the_old_code_fail(clone, proof):
    clone.commit("reflowfy/extra.py", "def more():\n    return 2\n")
    planned(
        clone, CROSSES_NOTHING, PROOF.replace("planning import plan", "extra import more as plan")
    )
    clone.commit(
        "docs/features/plan.toml",
        MAP.format(extra=CROSSES_NOTHING).replace(
            'source = "reflowfy/planning.py"',
            'source = ["reflowfy/planning.py", "reflowfy/extra.py"]',
        ),
    )
    ok, detail = proof()
    assert ok
    assert "1 could not run there" in detail
    assert "tests/unit/test_plan.py::test_plan" in detail


def test_a_fixture_that_needs_the_new_code_is_not_a_failure_of_the_test(clone, proof):
    """An `assert True` beside a fixture that patches something new used to count as a proof."""
    planned(clone, CROSSES_NOTHING, "def test_plan(new):\n    assert True\n")
    clone.commit(
        "tests/conftest.py",
        "import pytest\n\n\n@pytest.fixture\ndef new():\n    raise AttributeError('new')\n",
    )
    ok, detail = proof()
    assert ok
    assert "0 new test(s) fail on the old code, 1 could not run there" in detail


def test_a_file_that_moved_away_still_picks_the_lane(clone):
    clone.git("checkout", "-q", "main")
    clone.commit("reflowfy/worker/claim.py", "def claim():\n    return 1\n" * 9)
    clone.git("checkout", "-qb", "work")
    (clone.root / "docs").mkdir()
    clone.git("mv", "reflowfy/worker/claim.py", "docs/claim.md")
    clone.git("commit", "-qm", "moved")
    assert required(clone)[0] == "protected"


def test_a_name_outside_ascii_picks_the_lane_too(clone):
    clone.commit("reflowfy/worker/zoé.py", "x = 1\n")
    assert required(clone)[0] == "protected"


def test_a_change_to_the_console_and_the_framework_is_read_in_the_browser_too(clone):
    planned(clone, CROSSES_NOTHING)
    clone.commit("ui/src/App.tsx", "x")
    (clone.root / "notes.txt").write_text("I read it all. " * 20 + "\nverdict: pass\n")
    refused = clone.gate("run", "review", "--notes", "notes.txt")
    assert refused.returncode == 1
    assert "no `opened:" in refused.stdout


def test_the_console_is_read_by_someone_who_opened_it(clone, tmp_path):
    clone.git("checkout", "-q", "main")
    clone.git("checkout", "-qb", "work")
    clone.commit("ui/src/App.tsx", "x")
    notes = clone.root / "notes.txt"
    report = "I used the page and found nothing wrong with what the change says it does. " * 4
    notes.write_text(f"{report}\nverdict: pass\n")
    refused = clone.gate("run", "review", "--notes", "notes.txt")
    assert refused.returncode == 1
    assert "no `opened:" in refused.stdout
    notes.write_text(f"opened: /ui/executions 1440x900\n{report}\nverdict: pass\n")
    assert clone.gate("run", "review", "--notes", "notes.txt").returncode == 0


def test_the_second_review_is_not_the_first_one_again(clone):
    report = "Read the claim and the lease; ran the retry by hand; nothing to block it. " * 4
    (clone.root / ".feature-gates").mkdir()
    for name in (".feature-gates/review-notes.md", "again.md"):
        (clone.root / name).write_text(f"{report}\nverdict: pass\n")
    again = clone.gate("run", "second-review", "--notes", "again.md")
    assert again.returncode == 1
    assert "is the first review again" in again.stdout
    (clone.root / "again.md").write_text(f"Another reader. {report}\nverdict: pass\n")
    assert clone.gate("run", "second-review", "--notes", "again.md").returncode == 0
