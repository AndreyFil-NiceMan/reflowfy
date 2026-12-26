"""The feature gates tell "nothing changed" from "cannot tell what changed".

A base ref that a clone did not have made every changed file invisible, so for six days
`verify` answered "all feature gates pass" to any commit (2026-12-20 to 2026-12-26)."""

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

# The gate script needs tomllib, as the machines that run it have.
pytestmark = pytest.mark.skipif(sys.version_info < (3, 11), reason="the gates run on 3.11+")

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
    assert "REFLOWFY_GATE_BASE" not in settings["env"]
