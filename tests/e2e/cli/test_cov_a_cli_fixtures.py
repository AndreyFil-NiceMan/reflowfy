"""Recording a fixture from the real services and replaying it offline.

``reflowfy test --save-fixture`` runs ``cov_a_fix`` against Elasticsearch, the mock
API (httpx and aiohttp), the Elasticsearch client inside a step and a SQL source a
step fetches itself, and writes what came back. ``--fixture`` replays that offline,
``--update-fixture`` rewrites the expectation, and the project's own pytest suite
(``reflowfy.testing`` + the ``reflowfy_pytest`` plugin) runs against the file.
"""

import json
import os
import sys

import pytest

from tests.cli.conftest import run
from tests.e2e.cli import cov_a_project as P
from tests.e2e.cli.conftest import live_env
from tests.e2e.cli.cov_a_data import seed_elasticsearch, seed_sql

MOCK_API = os.getenv("E2E_MOCK_API_URL", "http://localhost:8092")
FIXTURE = "tests/fixtures/cov_a_fix.json"
SAVE = [
    "--save-fixture",
    FIXTURE,
    "--redact",
    "email,user_email",
    "--ignore",
    "processed_at",
    "--freeze-step",
    "lucky",
    "--limit",
    "8",
]


@pytest.fixture(scope="module", autouse=True)
def _data() -> None:
    seed_elasticsearch()
    seed_sql()


def env():
    return {**live_env(), "MOCK_API_URL": MOCK_API}


def write(project, tag: str = "v1") -> None:
    project.write_pipeline("cov_a_fix", P.FIXTURE_PIPELINE.replace("__TAG__", tag))


def cli(project, *args: str):
    return project.cli("test", *args, "--no-input", env=env())


def project_pytest(project, *args: str):
    """The project's own tests (as ``Project.pytest``), with the services' settings."""
    argv = [sys.executable, "-m", "pytest", "-q", "-p", "reflowfy_pytest"]
    argv += ["-p", "no:cacheprovider", "-p", "no:randomly", *args]
    return run(argv, project.path, {**project.env, **env()})


def flat(result) -> str:
    return " ".join(result.text.split())


def test_record_replay_update(project):
    write(project)
    saved = cli(project, "cov_a_fix", *SAVE)
    assert saved.code == 0, str(saved)
    text = flat(saved)
    assert "Fixture written" in text and "HTTP call(s)" in text, text
    assert "source call(s)" in text and "Frozen step(s): lucky" in text, text
    assert "skipped" in text, text  # seq 21 is a multiple of seven

    data = json.loads((project.path / FIXTURE).read_text())
    assert data["pipeline"] == "cov_a_fix" and data["redacted"] == ["email", "user_email"]
    assert all(r["data"]["email"] == "<redacted>" for r in data["jobs"][0])
    assert data["source_calls"] and data["step_outputs"]["lucky"]

    replayed = cli(project, "cov_a_fix", "--fixture", FIXTURE)
    assert replayed.code == 0, str(replayed)
    assert "Matches" in flat(replayed)

    write(project, tag="v2")  # the pipeline now outputs something else
    differs = cli(project, "cov_a_fix", "--fixture", FIXTURE)
    assert differs.code == 1, str(differs)
    assert "difference(s)" in flat(differs) and "'v1' → 'v2'" in flat(differs), str(differs)

    updated = cli(project, "cov_a_fix", "--fixture", FIXTURE, "--update-fixture")
    assert updated.code == 0, str(updated)
    assert "Expected output updated" in flat(updated), str(updated)
    again = cli(project, "cov_a_fix", "--fixture", FIXTURE, "--update-fixture")
    assert again.code == 0 and "Nothing changed" in flat(again), str(again)

    # The project's own tests: the plugin collects the fixture file as a test, and
    # tests/test_cov_a_fix.py drives the toolkit against it and the live services.
    project.write("tests/test_cov_a_fix.py", P.FIXTURE_TESTS)
    tested = project_pytest(project, "tests/test_cov_a_fix.py", FIXTURE)
    assert tested.code == 0, str(tested)
    assert "11 passed" in tested.text, str(tested)

    # A fixture that no longer matches fails as a collected test, with the difference.
    write(project, tag="v3")
    broken = project_pytest(project, FIXTURE)
    assert broken.code == 1, str(broken)
    assert "'v2' → 'v3'" in broken.text, str(broken)


def test_fixture_errors(project):
    write(project)
    assert cli(project, "cov_a_fix", *SAVE).code == 0

    no_file = cli(project, "cov_a_fix", "--update-fixture")
    assert no_file.code == 2 and "needs --fixture" in flat(no_file), str(no_file)

    other = cli(project, "cov_a_fix_other", "--fixture", FIXTURE)
    assert other.code == 1 and "was recorded for pipeline" in flat(other), str(other)

    (project.path / "not_a_fixture.json").write_text('{"x": 1}')
    bad = cli(project, "cov_a_fix", "--fixture", "not_a_fixture.json")
    assert bad.code == 1 and "is not a reflowfy fixture" in flat(bad), str(bad)

    unstable = cli(project, "cov_a_fix", "--save-fixture", "u.json", "--limit", "3")
    assert unstable.code == 1, str(unstable)
    assert "changes from one run to the next" in flat(unstable), str(unstable)

    no_step = cli(
        project,
        "cov_a_fix",
        "--save-fixture",
        "n.json",
        "--ignore",
        "processed_at,lucky",
        "--freeze-step",
        "nope",
        "--limit",
        "3",
    )
    assert no_step.code == 1 and "no step of that name ran" in flat(no_step), str(no_step)

    nothing = cli(project, "cov_a_fix", "--save-fixture", "e.json", "-p", "group=none")
    assert nothing.code == 1 and "fetched no records" in flat(nothing), str(nothing)

    bad_param = cli(project, "cov_a_fix", "--save-fixture", "p.json", "-p", "group=1", "-p", "x=2")
    assert bad_param.code != 0, str(bad_param)
