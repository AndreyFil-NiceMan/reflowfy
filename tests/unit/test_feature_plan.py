"""The plan of a new feature: complete, read by three, and approved before it is built."""

import importlib.util
import re
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts/feature_plan.py"
spec = importlib.util.spec_from_file_location("feature_plan", SCRIPT)
assert spec and spec.loader
feature_plan = importlib.util.module_from_spec(spec)
spec.loader.exec_module(feature_plan)

MAP = {"plan": "docs/plans/sql.md", "step": 1}


def finished() -> str:
    text = feature_plan.template()
    text = re.sub(r"\| <works.*?> \| <what happens> \|", "| works | As with any other. |", text)
    text = re.sub(r"<pass, or open.*?>", "pass", text)
    text = re.sub(r"^<1\. .*>$", "1. All of it.", text, flags=re.M)
    return re.sub(r"^<.*>$", "Written.", text, flags=re.M)


@pytest.fixture
def plan(tmp_path, monkeypatch):
    monkeypatch.setattr(feature_plan, "ROOT", tmp_path)
    path = tmp_path / MAP["plan"]
    path.parent.mkdir(parents=True)
    path.write_text(finished())
    return path


def test_an_empty_plan_lacks_every_part():
    found = "\n".join(feature_plan.plan_problems(feature_plan.template()))
    for part in (*feature_plan.FEATURES, *feature_plan.READERS, "The user story"):
        assert part in found
    assert len(feature_plan.plan_problems("")) == sum(
        map(len, (feature_plan.SECTIONS, feature_plan.FEATURES, feature_plan.READERS))
    )


def test_a_finished_plan_lacks_nothing():
    assert feature_plan.plan_problems(finished()) == []


@pytest.mark.parametrize(
    "old, new, said",
    [
        ("| Retries | works |", "| Retries | probably |", "'Retries': answer"),
        ("| DLQ | works | As with any other. |", "| DLQ | works | |", "'DLQ': say what"),
        ("- skeptic: pass", "- skeptic: fail", "reader 'skeptic'"),
        ("## The user story\n\nWritten.", "```\n## The user story\nx\n```", "The user story"),
        ("1. All of it.", "All of it at once.", "'## The steps': a line"),
        ("1. All of it.", "1. The table.\n3. The rest.", "'## The steps': a line"),
    ],
)
def test_what_is_missing_is_named(old, new, said):
    assert old in finished()
    assert said in "\n".join(feature_plan.plan_problems(finished().replace(old, new)))


def test_a_reader_still_against_it_is_fine_as_a_question():
    text = finished().replace("- skeptic: pass", "- skeptic: open: is upsert needed?")
    assert feature_plan.plan_problems(text) == []


def test_a_map_needs_a_plan_the_user_approved(plan):
    assert "not approved" in feature_plan.problems_of_map(MAP)[0]
    draft = plan.read_text()
    plan.write_text(draft.replace("draft", "approved by the user on 2026-12-27"))
    assert feature_plan.problems_of_map(MAP) == []


@pytest.mark.parametrize("step", [None, 0, 3, "1"])
def test_a_map_says_which_step_of_the_plan_it_is(plan, step):
    text = plan.read_text().replace("draft", "approved by the user on 2026-12-27")
    plan.write_text(text.replace("1. All of it.", "1. The table.\n2. The rest."))
    assert "which of its steps" in feature_plan.problems_of_map({**MAP, "step": step})[0]
    assert feature_plan.problems_of_map({**MAP, "step": 2}) == []


def test_a_map_without_a_plan_says_why(plan):
    assert "say which plan" in feature_plan.problems_of_map({})[0]
    assert "say which plan" in feature_plan.problems_of_map({"no_plan": "no"})[0]
    assert feature_plan.problems_of_map({"no_plan": "a bug fix: headers lost on a retry"}) == []
    assert "no such file" in feature_plan.problems_of_map({"plan": "docs/plans/gone.md"})[0]


def test_a_reader_is_told_its_part_and_there_are_two_rounds(capsys):
    assert feature_plan.main(["prompt", "skeptic", "docs/plans/sql.md"]) == 0
    first = capsys.readouterr().out
    assert "docs/plans/sql.md" in first and "should not be built" in first
    assert "round" not in first
    assert feature_plan.main(["prompt", "skeptic", "docs/plans/sql.md", "2"]) == 0
    assert "This is round 2" in capsys.readouterr().out
    assert feature_plan.main(["prompt", "skeptic", "docs/plans/sql.md", "3"]) == 1


def test_new_writes_a_plan_and_never_over_another(tmp_path, monkeypatch):
    monkeypatch.setattr(feature_plan, "ROOT", tmp_path)
    path = "docs/plans/sql.md"
    assert feature_plan.main(["new", path]) == 0
    assert feature_plan.main(["new", path]) == 1
    assert feature_plan.main(["check", path]) == 1
    assert (tmp_path / path).is_file()


def test_a_plan_that_does_not_exist_is_said_in_one_line(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(feature_plan, "ROOT", tmp_path)
    assert feature_plan.main(["check", "docs/plans/none.md"]) == 1
    assert "no such file" in capsys.readouterr().out


@pytest.mark.parametrize("command", ["new", "check"])
def test_a_plan_elsewhere_is_refused(command, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(feature_plan, "ROOT", tmp_path)
    assert feature_plan.main([command, "docs/plans/../sql.md"]) == 1
    assert "a file in docs/plans/" in capsys.readouterr().out
    assert not (tmp_path / "docs/sql.md").exists()
