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


def test_a_name_is_kept_where_the_pipeline_is(project):
    """`--save-fixture eu`: no path to type, in the root and inside src/ alike."""
    options = ("--no-input", *GOOD)
    project.write_pipeline("sales_file", PIPELINE, folder="pipelines/shop/sales")
    fixtures = project.path / "tests/fixtures"

    saved = project.cli("test", "fixtured", "--save-fixture", "eu", *options)
    assert saved.code == 0, str(saved)
    assert "tests/fixtures/shop/sales/fixtured/eu.json" in saved.out
    assert "reflowfy test fixtured --fixture eu\n" in saved.out
    in_src = project.path / "src"
    again = project.cli("test", "fixtured", "--save-fixture", "v1.2", *options, cwd=in_src)
    assert again.code == 0, str(again)
    kept = sorted(p.relative_to(fixtures).as_posix() for p in fixtures.rglob("*.json"))
    assert kept == ["shop/sales/fixtured/eu.json", "shop/sales/fixtured/v1.2.json"]

    for cwd in (project.path, in_src):
        replay = project.cli("test", "fixtured", "--fixture", "eu", cwd=cwd)
        assert replay.code == 0, str(replay)
        assert "shop/sales/fixtured/eu.json" in replay.out
    updated = project.cli("test", "fixtured", "--fixture", "eu", "--update-fixture")
    assert updated.code == 0, str(updated)

    tests = project.pytest("tests/fixtures")
    assert "2 passed" in tests.out, str(tests)


def test_a_name_pytest_would_not_find_is_refused(project):
    """pytest looks in no folder called build or dist: saved there, nothing would run it."""
    named = PIPELINE.replace('"fixtured"', '"builds"')
    project.write_pipeline("builds", named, folder="pipelines/dist")
    save = ("test", "builds", "--no-input", *GOOD, "--save-fixture")

    refused = project.cli(*save, "eu")
    assert refused.code == 2, str(refused)
    assert "pytest does not look in folders called 'dist'" in refused.out
    assert not list((project.path / "tests").rglob("eu.json"))

    # The path it offers is the pipeline's own, and pytest finds it, from src/ too.
    for cwd, path in (
        (project.path, "tests/fixtures/builds_eu.json"),
        (project.path / "src", "../tests/fixtures/builds_eu.json"),
    ):
        offered = project.cli(*save, "eu", cwd=cwd)
        assert offered.out.rstrip().endswith(f"e.g. {path}"), str(offered)
        assert project.cli(*save, path, cwd=cwd).code == 0
        assert "1 passed" in project.pytest("tests/fixtures").out
        (project.path / "tests/fixtures/builds_eu.json").unlink()


def test_what_is_no_name_is_refused_and_a_name_needs_the_project(proj, tmp_path):
    odd = proj.cli("test", "fixtured", "--no-input", "--save-fixture", "a b")
    assert odd.code == 2, str(odd)
    assert "is not a fixture name" in odd.out

    lost = proj.cli(
        "test", "fixtured.py", "--no-input", "--save-fixture", "eu", cwd=proj.path / "src/pipelines"
    )
    assert lost.code == 1, str(lost)
    assert "not the root of a Reflowfy project" in lost.out
    assert not list((proj.path / "src").rglob("eu.json"))

    # A file from outside the project has no folder in it.
    outside = tmp_path / "loose.py"
    text = PIPELINE.replace('"fixtured"', '"loose"')
    for step in ("stamp", "roll", "shout"):
        text = text.replace(step, f"loose_{step}")
    outside.write_text(text)
    options = ("--ignore", "processed_at", "--freeze-step", "loose_roll")
    kept = proj.cli("test", str(outside), "--no-input", "--save-fixture", "eu", *options)
    assert kept.code == 0, str(kept)
    assert (proj.path / "tests/fixtures/loose/eu.json").is_file()


def test_update_fixture_needs_a_fixture(proj):
    result = proj.cli("test", "fixtured", "--no-input", "--update-fixture")
    assert result.code == 2, str(result)
    assert "--update-fixture needs --fixture" in result.out


def test_a_fixture_of_another_pipeline_is_refused(proj):
    assert save(proj, *GOOD).code == 0
    result = proj.cli("test", "my_pipeline", "--fixture", FIXTURE)
    assert result.code != 0, str(result)
    assert "fixtured" in result.text


FETCHER = """
import os
from typing import Any, Dict, List

import httpx

from reflowfy import AbstractPipeline, Records, RuntimeParams, console_destination, mock_source, transformation


@transformation
def lookup(records: Records, runtime_params: Dict[str, Any]) -> Records:
    body = httpx.get(os.environ["CLI_TEST_URL"], trust_env=False).text
    return [{**r, "size": len(body)} for r in records]


class Fetcher(AbstractPipeline[RuntimeParams]):
    name = "fetcher"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [lookup]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
"""


@pytest.fixture
def big_answer():
    """A local server answering every GET with 3 KB."""
    import http.server
    import threading

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            body = b"x" * 3 * 1024
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args: object) -> None:
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_address[1]}/big"
    server.shutdown()


def test_max_body_kb_caps_what_a_fixture_stores(project, big_answer):
    project.write_pipeline("fetcher", FETCHER)
    env = {"CLI_TEST_URL": big_answer}
    args = ("test", "fetcher", "--no-input", "--save-fixture", FIXTURE)

    refused = project.cli(*args, "--max-body-kb", "2", env=env)
    assert refused.code != 0, str(refused)
    assert "3 KB" in refused.text and "--max-body-kb" in refused.text
    assert not (project.path / FIXTURE).exists()

    stored = project.cli(*args, "--max-body-kb", "4", env=env)
    assert stored.code == 0, str(stored)
    assert "xxxx" in (project.path / FIXTURE).read_text()
