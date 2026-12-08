"""Plan row 10: recording and replaying fixtures through the executable."""

import json

import pytest

PIPELINE = """
import random
import time
from typing import Any, Dict, List

from reflowfy import AbstractPipeline, Records, RuntimeParams, console_destination, mock_source, transformation


@transformation
def stamp(records: Records, runtime_params: Dict[str, Any]) -> Records:
    return [{**r, "processed_at": time.time()} for r in records]


@transformation
def roll(records: Records, runtime_params: Dict[str, Any]) -> Records:
    return [{**r, "lucky": random.random()} for r in records]


@transformation
def shout(records: Records, runtime_params: Dict[str, Any]) -> Records:
    return [{**r, "name": r["data"]["name"].upper()} for r in records]


class Fixtured(AbstractPipeline[RuntimeParams]):
    name = "fixtured"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        rows = [{"id": i, "name": f"user {i}", "email": f"u{i}@secret.example"} for i in range(3)]
        return mock_source(rows)

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [stamp, roll, shout]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
"""

FIXTURE = "tests/fixtures/fixtured.json"
GOOD = ["--ignore", "processed_at", "--freeze-step", "roll", "--redact", "data.email"]


@pytest.fixture
def proj(project):
    project.write_pipeline("fixtured", PIPELINE)
    return project


def save(proj, *args):
    return proj.cli("test", "fixtured", "--no-input", "--save-fixture", FIXTURE, *args)


def test_unstable_output_is_refused_naming_what_to_ignore(proj):
    result = save(proj)
    assert result.code != 0, str(result)
    assert "processed_at" in result.text and "--ignore" in result.text
    assert not (proj.path / FIXTURE).exists()


def test_save_then_replay_offline(proj):
    saved = save(proj, *GOOD)
    assert saved.code == 0, str(saved)
    assert "Fixture written" in saved.out
    text = (proj.path / FIXTURE).read_text()
    assert "secret.example" not in text  # --redact
    data = json.loads(text)
    assert data["pipeline"] == "fixtured"

    replay = proj.cli("test", "fixtured", "--fixture", FIXTURE)
    assert replay.code == 0, str(replay)
    assert f"Matches {FIXTURE}" in replay.out

    # And as a pytest test in the project, through the plugin.
    tests = proj.pytest("tests/fixtures")
    assert tests.code == 0, str(tests)
    assert "1 passed" in tests.out


def test_a_changed_step_fails_the_replay_with_a_diff_until_updated(proj):
    assert save(proj, *GOOD).code == 0
    module = proj.path / "src/pipelines/fixtured.py"
    module.write_text(module.read_text().replace(".upper()", ".title()"))

    replay = proj.cli("test", "fixtured", "--fixture", FIXTURE)
    assert replay.code == 1, str(replay)
    assert "difference(s)" in replay.out and "name" in replay.out

    assert proj.pytest("tests/fixtures").code == 1

    updated = proj.cli("test", "fixtured", "--fixture", FIXTURE, "--update-fixture")
    assert updated.code == 0, str(updated)
    assert "Fixture updated" in updated.out
    assert proj.cli("test", "fixtured", "--fixture", FIXTURE).code == 0


def test_update_fixture_needs_a_fixture(proj):
    result = proj.cli("test", "fixtured", "--no-input", "--update-fixture")
    assert result.code == 2, str(result)
    assert "--update-fixture needs --fixture" in result.out


def test_a_fixture_of_another_pipeline_is_refused(proj):
    assert save(proj, *GOOD).code == 0
    result = proj.cli("test", "my_pipeline", "--fixture", FIXTURE)
    assert result.code != 0, str(result)
    assert "fixtured" in result.text
