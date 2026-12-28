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

    def gate(self, *args: str, base: "str | None" = None, stdin: str = "{}", docs=None):
        env = {k: v for k, v in os.environ.items() if not k.startswith("REFLOWFY_")}
        env.pop("GITHUB_OUTPUT", None)
        if base is not None:
            env["REFLOWFY_GATE_BASE"] = base
        if docs is not None:
            env["REFLOWFY_DOCS_DIR"] = str(docs.root)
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
    for script in ("feature_gate.py", "feature_plan.py"):
        shutil.copy(REPO / "scripts" / script, tmp_path / "scripts" / script)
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
    sys.path.insert(0, str(REPO / "scripts"))  # as when it is run: it imports a file beside it
    spec = importlib.util.spec_from_file_location("gate", REPO / "scripts/feature_gate.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    sys.path.remove(str(REPO / "scripts"))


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
no_plan = "not a feature: a test of the gates"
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
    notes.write_text(f"{report}\nran: the retry\nverdict: pass\n")
    refused = clone.gate("run", "review", "--notes", "notes.txt")
    assert refused.returncode == 1
    assert "no `opened:" in refused.stdout
    notes.write_text(f"opened: /ui/executions 1440x900\n{report}\nran: the retry\nverdict: pass\n")
    assert clone.gate("run", "review", "--notes", "notes.txt").returncode == 0


def test_the_second_review_is_not_the_first_one_again(clone):
    report = "Read the claim and the lease; ran the retry by hand; nothing to block it. " * 4
    (clone.root / ".feature-gates").mkdir()
    for name in (".feature-gates/review-notes.md", "again.md"):
        (clone.root / name).write_text(f"{report}\nran: the retry\nverdict: pass\n")
    again = clone.gate("run", "second-review", "--notes", "again.md")
    assert again.returncode == 1
    assert "is the first review again" in again.stdout
    assert not list((clone.root / ".feature-gates").glob("second-review-rounds-*"))  # no round
    (clone.root / "again.md").write_text(
        f"Another reader. {report}\nran: the retry\nverdict: pass\n"
    )
    assert clone.gate("run", "second-review", "--notes", "again.md").returncode == 0


def hand_in(clone: Clone, report: str, gate: str = "review"):
    (clone.root / "notes.txt").write_text(f"opened: /ui/x 1440x900\n{report}\nran: a script\n")
    return clone.gate("run", gate, "--notes", "notes.txt")


BLOCKER = (
    "[blocker] ui/src/App.tsx:1: a long name hides the button. Who meets it: {who}. " + "x" * 200
)


@pytest.fixture
def console(clone):
    clone.git("checkout", "-q", "main")
    clone.git("checkout", "-qb", "work")
    clone.commit("ui/src/App.tsx", "x")
    return clone


def test_a_report_says_what_was_run(console):
    (console.root / "notes.txt").write_text(f"opened: /ui/x 1x1\n{'x' * 200}\nverdict: pass\n")
    refused = console.gate("run", "review", "--notes", "notes.txt")
    assert refused.returncode == 1
    assert "no `ran:` line" in refused.stdout


def test_the_changed_docs_pages_are_held_against_the_code(console, tmp_path_factory):
    docs = Clone(tmp_path_factory.mktemp("docs"))
    docs.git("init", "-q", "-b", "main")
    docs.git("remote", "add", "origin", "https://github.com/x/reflowfy-docs")
    docs.commit("docs/a.md", "a")
    report = f"opened: /ui/x 1x1\n{'x' * 200}\nran: a script\n"
    (console.root / "notes.txt").write_text(f"{report}verdict: pass\n")
    review = ("run", "review", "--notes", "notes.txt")
    assert "The pages users read" not in console.gate("review-prompt", docs=docs).stdout
    assert console.gate(*review, docs=docs).returncode == 0

    docs.git("checkout", "-qb", "work")
    docs.commit("docs/a.md", "retry=5 by default")
    prompt = console.gate("review-prompt", docs=docs).stdout
    assert f"git -C {docs.root} diff" in prompt
    assert "-- docs/a.md`" in prompt
    refused = console.gate(*review, docs=docs)
    assert refused.returncode == 1
    assert "no `docs:` line" in refused.stdout
    (console.root / "notes.txt").write_text(f"{report}docs: docs/a.md\nverdict: pass\n")
    assert console.gate(*review, docs=docs).returncode == 0


def test_a_later_round_reads_the_fix_and_what_was_found(console):
    first = console.gate("review-prompt").stdout
    assert "Open the changed page" in first
    assert "This is round" not in first

    assert hand_in(console, BLOCKER.format(who="Dana")).returncode == 1
    console.commit("ui/src/Other.tsx", "y")
    (console.root / "ui/src/App.tsx").write_text("fixed, not committed")
    (console.root / "ui/src/New.tsx").write_text("a new file, not added")
    later = console.gate("review-prompt").stdout
    assert "This is round 2" in later
    assert "Who meets it: Dana" in later
    assert "-- ui/src/App.tsx ui/src/New.tsx ui/src/Other.tsx`" in later
    # The second reader is told nothing of it.
    assert "Dana" not in console.gate("review-prompt", "second-review").stdout


def test_after_three_failed_rounds_the_user_is_asked(console):
    for who in ("one", "two", "two", "three"):  # the same report twice is one round
        assert "Stop and ask the user" not in hand_in(console, BLOCKER.format(who=who)).stdout
    stopped = hand_in(console, f"{'x' * 200}\nverdict: pass")
    assert stopped.returncode == 1
    assert "3 rounds of review found blockers. Stop and ask the user" in stopped.stdout


def test_a_round_that_passed_starts_the_count_again(console):
    for who in ("one", "two"):
        hand_in(console, BLOCKER.format(who=who))
    assert hand_in(console, f"{'x' * 200}\nverdict: pass").returncode == 0
    for who in ("three", "four", "five"):
        assert "Stop and ask" not in hand_in(console, BLOCKER.format(who=who)).stdout
    assert "Stop and ask" in hand_in(console, BLOCKER.format(who="six")).stdout


def test_a_numbered_blocker_or_a_failed_verdict_is_a_round(console):
    hand_in(console, "1. " + BLOCKER.format(who="Dana"))
    assert "This is round 2" in console.gate("review-prompt").stdout
    hand_in(console, f"{'x' * 200}\nverdict: fail")
    assert "This is round 3" in console.gate("review-prompt").stdout


def test_a_branch_used_again_after_its_merge_starts_over(console):
    hand_in(console, BLOCKER.format(who="Dana"))
    console.git("checkout", "-q", "main")
    console.git("merge", "-q", "--no-ff", "work", "-m", "merged")
    console.git("checkout", "-qB", "work")
    console.commit("ui/src/App.tsx", "the next feature")
    assert "This is round" not in console.gate("review-prompt").stdout


def test_a_snapshot_git_has_cleaned_away_means_reading_it_all_again(console):
    hand_in(console, BLOCKER.format(who="Dana"))
    console.git("gc", "-q", "--prune=now")
    later = console.gate("review-prompt")
    assert later.returncode == 0, later.stderr
    assert "Dana" in later.stdout


# --------------------------------------------------------------------------- CLAUDE.md and rules

RULE = '---\npaths:\n  - "reflowfy/**/*.py"\n---\n\n# Planning\n'


def test_a_short_claude_md_and_a_rule_of_its_area_pass(clone):
    clone.commit("CLAUDE.md", "planning.md\n" * 200)
    clone.commit(".claude/rules/planning.md", RULE)
    assert "CLAUDE.md" not in clone.gate("check").stdout
    assert ".claude/rules" not in clone.gate("check").stdout


def test_a_claude_md_that_grows_past_its_limit_is_refused(clone):
    clone.git("checkout", "-q", "main")
    clone.commit("CLAUDE.md", "x\n" * 201)
    refused = clone.gate("check")
    assert refused.returncode == 1
    assert "CLAUDE.md has 201 lines" in refused.stdout


@pytest.mark.parametrize(
    "text, listed, why",
    [
        ("# Planning\n", "planning.md", "would load in every session"),
        (RULE.replace("reflowfy/**", "gone/**"), "planning.md", "no file matches 'gone/**/*.py'"),
        (RULE.replace("reflowfy/**", "*"), "planning.md", ""),
        (RULE, "nothing", "not in CLAUDE.md's table"),
    ],
)
def test_a_rules_file_loads_for_files_that_exist_and_is_listed(clone, text, listed, why):
    clone.commit("CLAUDE.md", listed)
    clone.commit(".claude/rules/planning.md", text)
    shown = [ln for ln in clone.gate("check").stdout.splitlines() if ".claude/rules/" in ln]
    assert [why in ln for ln in shown] == ([True] if why else [])


def test_the_line_for_the_pull_request_adds_up_what_the_gates_took(console):
    assert console.gate("summary").stdout == "Gates: 0 review rounds, 0 minutes\n"
    hand_in(console, BLOCKER.format(who="Dana"))
    with next((console.root / ".feature-gates").glob("times-*")).open("r+") as times:
        head = times.read().split()[2]
        times.write(f"unit 600.0 {head}\n")
    assert console.gate("summary").stdout == "Gates: 1 review rounds, 10 minutes\n"
