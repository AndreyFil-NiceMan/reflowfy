"""What ``reflowfy test`` prints of an error that quotes a connection URL."""

import json
from typing import Any

from tests.cli.conftest import Project
from tests.e2e.cli.conftest import live_env

FAILS = """
from typing import Any, List

from reflowfy import AbstractPipeline, RuntimeParams, SkipRecord, console_destination, mock_source
from reflowfy import SkipJob, destination, transformation

URL = "postgresql://u:SEKRET1@db/x"


@transformation("cli_pw_step")
def cli_pw_step(records: List[Any], runtime_params: RuntimeParams) -> List[Any]:
    raise SkipRecord(f"cannot use {URL}")


class CliPwStep(AbstractPipeline):
    name = "cli_pw_step"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [cli_pw_step]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()


@destination("cli_pw_route", per_record=True)
def cli_pw_route(record: Any, runtime_params: RuntimeParams) -> Any:
    raise ValueError(f"cannot use {URL}")


class CliPwRoute(CliPwStep):
    name = "cli_pw_route"

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return cli_pw_route()


class CliPwDrop(CliPwStep):
    name = "cli_pw_drop"

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        raise SkipJob("nothing at postgresql://u:SEKRET1@db/x")


class CliPwParams(CliPwStep):
    name = "cli_pw_params"

    def define_parameters(self) -> Any:
        raise ValueError("cannot use postgresql://u:SEKRET1@db/x")
"""

#: Saves a fixture as it is; then each of the two hooks is made to raise.
REPLAYED = """
from typing import Any

from reflowfy import AbstractPipeline, console_destination, mock_source
from reflowfy import start_pipeline, transformation


@transformation("cli_pw_replay_step")
def step(records: Any, runtime_params: Any) -> Any:
    STEP


class CliPwReplay(AbstractPipeline):
    name = "cli_pw_replay"

    def define_parameters(self) -> Any:
        PARAMS

    def validate_parameters(self, params: Any) -> Any:
        CHECK

    def define_source(self, runtime_params: Any) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return [step]

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return console_destination()


class CliPwChild(CliPwReplay):
    name = "cli_pw_child"
"""
STEP = "start_pipeline('cli_pw_child', params={'api_keys': ['a', 'b']}); return records"
RAISES = "raise RuntimeError('cannot use postgresql://u:SEKRET1@db/x')"


def test_a_failed_test_run_prints_no_password(project: Project) -> None:
    project.write_pipeline("cli_pw", FAILS)
    broken = project.path / "broken.py"
    broken.write_text("raise RuntimeError('[db] postgresql://u:SEKRET1@db/x')\n")

    runs = [
        project.cli("test", *args, "--no-input", env=live_env())
        for args in (
            ("cli_pw_step", "--json"),
            ("cli_pw_step", "-vv"),
            ("cli_pw_route",),
            ("cli_pw_route", "--json"),
            ("cli_pw_params",),
            ("cli_pw_step", "--save-fixture", "pw.json"),
            (str(broken),),
        )
    ]

    dropped = project.cli("test", "cli_pw_drop", "--json", "--no-input", env=live_env())
    assert dropped.code == 0, str(dropped)
    project.write_pipeline("cli_pw_broken", "raise RuntimeError('postgresql://u:SEKRET1@db/x')\n")
    runs.append(project.cli("test", "cli_pw_step", "--no-input", env=live_env()))

    for run in runs:
        assert run.code != 0, str(run)
    for run in (*runs, dropped):
        assert "SEKRET1" not in run.text, str(run)
        assert "postgresql://u:***@db" in run.text.replace("\n", ""), str(run)


def test_a_replay_that_fails_prints_no_password(project: Project) -> None:
    def run(
        *args: str, step: str = STEP, params: str = "return []", check: str = "return []"
    ) -> Any:
        text = REPLAYED.replace("STEP", step).replace("PARAMS", params).replace("CHECK", check)
        project.write_pipeline("cli_pw_replay", text)
        return project.cli("test", "cli_pw_replay", *args, env=live_env())

    saved = run("--no-input", "--save-fixture", "ok.json")
    assert saved.code == 0, str(saved)
    # An earlier release showed the first of two keys.
    fixture = project.path / "ok.json"
    fixture.write_text(fixture.read_text().replace('"***"', '"a"', 1))
    same = run("--fixture", "ok.json")
    assert same.code == 0, str(same)

    # 1.3.0 cut a reason to skip at 200 characters as it was: here before the @ of a URL.
    old = json.loads(fixture.read_text())
    cut = ("y" * 177 + " postgresql://u:SEKRET1@db/x")[:200]
    old["expected"]["skip_reasons"] = {cut: 1}
    # The pipeline wrote somewhere else then.
    old["expected"]["destinations"] = [{"url": "https://u:SEKRET1@old.example/x"}]
    (project.path / "old.json").write_text(json.dumps(old))
    differs = run("--fixture", "old.json")
    assert differs.code == 1 and "yyy" in differs.text, str(differs)
    assert "old.example" in differs.text, str(differs)
    assert "SEKRET" not in differs.text, str(differs)

    for failed in (
        run("--fixture", "ok.json", step=RAISES),
        run("--fixture", "ok.json", params=RAISES),
        run("--fixture", "ok.json", "--update-fixture", step=RAISES),
        run("--no-input", "--json", step=RAISES),
        run("--no-input", "--save-fixture", "none.json", check=RAISES),
    ):
        assert failed.code == 1, str(failed)
        assert "SEKRET1" not in failed.text, str(failed)
        assert "postgresql://u:***@db" in failed.text.replace("\n", ""), str(failed)
