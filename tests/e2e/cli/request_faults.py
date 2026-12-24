"""What both suites check of the CLI (``test_request_faults_cli.py`` here and
``tests/e2e_distributed/test_request_faults.py``): the faults of the 2026-12-23 bug hunt in
recorded fixtures and in ``deploy``."""

import json
from pathlib import Path

from tests.cli.conftest import Project
from tests.e2e.cli.test_cov_a_cli_commands import DEPLOY, _tools, flat

FROZEN = """
import random
from typing import Any, List

from reflowfy import (
    AbstractPipeline, Records, RuntimeParams, console_destination, job, transformation,
)

CALLS: List[int] = []


@transformation
def add(records: Records, runtime_params: Any, *, field: str) -> Records:
    runtime_params[f"made_{field}"] = random.random()
    return [{**r, field: random.random()} for r in records]


@transformation
def between(records: Records, runtime_params: RuntimeParams) -> Records:
    return [{**r, "seen": sorted(k for k in r if k in "ab")} for r in records]


@transformation
def after(records: Records, runtime_params: Any) -> Records:
    made = [runtime_params["made_a"], runtime_params["made_b"]]
    return [{**r, "from_params": made} for r in records]


@transformation
def first_call(records: Records, runtime_params: RuntimeParams) -> Records:
    CALLS.append(1)
    return [{**r, "first": len(CALLS) == 1} for r in records]


class Twice(AbstractPipeline[RuntimeParams]):
    name = "cli_frozen_twice"

    def define_jobs(self, runtime_params: RuntimeParams) -> Any:
        for i in range(2):
            yield job([{"id": i}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [add(field="a"), between, add(field="b"), after]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()


class FirstCall(Twice):
    name = "cli_first_call"

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [first_call]
"""


def check_a_step_frozen_twice(project: Project) -> None:
    """One output was kept for both uses of the step, and what it wrote to the params lost."""
    project.write_pipeline("cli_frozen", FROZEN)
    fixture = "tests/fixtures/twice.json"
    args = ("test", "cli_frozen_twice", "--no-input")
    saved = project.cli(*args, "--save-fixture", fixture, "--freeze-step", "add")
    assert saved.code == 0, str(saved)
    stored = json.loads((project.path / fixture).read_text())
    assert sorted(stored["step_outputs"]) == ["add", "add#2"], stored["step_outputs"]
    written = stored["step_params"]
    for i, [record] in enumerate(stored["expected"]["sent"]):
        assert record["seen"] == ["a"], record
        made = [written["add"][i]["made_a"], written["add#2"][i]["made_b"]]
        assert record["from_params"] == made, record
    again = project.cli(*args, "--fixture", fixture)
    assert again.code == 0, str(again)


def check_the_options_of_a_database_url(project: Project, tmp_path: Path) -> str:
    """Everything after the ? was dropped: a database that asks for TLS refused the services.
    Returns what helm was called with."""
    called = tmp_path / "called"
    env = _tools(tmp_path, helm=f'printf "%s\\n" "$@" > {called}', oc="exit 0", kubectl="exit 0")
    ask = (*DEPLOY, "--no-kafka-sasl", "--no-deploy-postgres")
    address = "postgresql://u:pw-e2e@db/d?sslmode=verify-full&sslrootcert=/ca/ca.crt"
    done = project.cli(*ask, cwd=tmp_path, env={**env, "DATABASE_URL": address})
    ran = called.read_text()
    assert done.code == 0, str(done)
    options = "postgresql.external.options=sslmode=verify-full&sslrootcert=/ca/ca.crt"
    assert options in ran.splitlines(), ran
    assert "pw-e2e" not in ran + flat(done), str(done)

    called.unlink()
    hidden = "postgresql://u@db/d?sslmode=require&password=pw-hidden"
    refused = project.cli(*ask, cwd=tmp_path, env={**env, "DATABASE_URL": hidden})
    assert refused.code == 1 and "password after the ?" in flat(refused), str(refused)
    assert not called.exists() and "pw-hidden" not in flat(refused), str(refused)
    return ran
