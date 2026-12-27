"""What ``reflowfy test`` prints of an error that quotes a connection URL."""

from tests.cli.conftest import Project
from tests.e2e.cli.conftest import live_env

FAILS = """
from typing import Any, List

from reflowfy import AbstractPipeline, RuntimeParams, SkipRecord, console_destination, mock_source
from reflowfy import destination, transformation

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
"""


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
            ("cli_pw_step", "--save-fixture", "pw.json"),
            ("cli_pw_step", "--fixture", "postgresql://u:SEKRET1@db/none.json"),
            (str(broken),),
        )
    ]

    for run in runs:
        assert run.code != 0, str(run)
        assert "SEKRET1" not in run.text, str(run)
        assert "postgresql://u:***@db" in run.text.replace("\n", ""), str(run)
