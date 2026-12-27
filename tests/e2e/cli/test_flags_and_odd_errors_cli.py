"""Through ``reflowfy test``: the words of a flag, a source that says nothing of its
health, an error that no record holds as a key, and a dry run of a request that is not JSON."""

from typing import Any

import pytest

from tests.cli.conftest import Project
from tests.e2e.cli.conftest import live_env

PIPELINE = """
from typing import Any, List

from typing_extensions import Annotated, NotRequired

from reflowfy import AbstractPipeline, BaseSource, RuntimeParams, api_destination
from reflowfy import console_destination, fan_out, transformation
from reflowfy.core.runtime_params import Param


class CliFlagParams(RuntimeParams, total=False):
    flag: Annotated[NotRequired[bool], Param(default=False)]


class Plain(BaseSource):
    def fetch(self, runtime_params: Any, limit: Any = None) -> Any:
        return [{"n": 1}]


@transformation("cli_flag_health")
def say_health(records: List[Any], runtime_params: Any) -> List[Any]:
    return [{**r, "healthy": Plain({}).health_check()} for r in records]


@transformation("cli_flag_odd_error", per_record=True)
def odd_error(record: Any, runtime_params: Any) -> Any:
    raise KeyError(["a", "list"])


class CliFlag(AbstractPipeline[CliFlagParams]):
    name = "cli_flag"

    def define_source(self, runtime_params: CliFlagParams) -> Any:
        return Plain({})

    def define_transformations(self, records: List[Any], runtime_params: CliFlagParams) -> Any:
        return [say_health]

    def define_destination(self, records: List[Any], runtime_params: CliFlagParams) -> Any:
        return console_destination()


class CliOddError(CliFlag):
    name = "cli_odd_error"

    def define_transformations(self, records: List[Any], runtime_params: CliFlagParams) -> Any:
        return [odd_error]


class CliNotJson(CliFlag):
    name = "cli_not_json"

    def define_destination(self, records: List[Any], runtime_params: CliFlagParams) -> Any:
        refused = api_destination(url="http://localhost:1/x", body={"at": object()})
        optional = [refused] if runtime_params["flag"] else []
        return fan_out(console_destination(), refused, optional=optional)
"""


@pytest.fixture
def cli(project: Project) -> Any:
    project.write_pipeline("cli_flag", PIPELINE)
    return lambda *args: project.cli("test", *args, "--no-input", env=live_env())


@pytest.mark.parametrize("text, value", [("YES", "True"), ("off", "False")])
def test_a_word_for_a_flag_is_the_flag(cli: Any, text: str, value: str) -> None:
    done = cli("cli_flag", "-p", f"flag={text}")
    assert done.code == 0 and f"'flag': {value}" in " ".join(done.text.split()), str(done)


def test_a_source_needs_no_health_check(cli: Any) -> None:
    done = cli("cli_flag", "--json")
    assert done.code == 0 and '"healthy": true' in done.text, str(done)


def test_an_error_that_names_a_list_fails_its_step(cli: Any) -> None:
    failed = cli("cli_odd_error")
    assert failed.code == 1 and "KeyError" in failed.text, str(failed)
    assert "cli_flag_odd_error" in failed.text, str(failed)


@pytest.mark.parametrize("optional, code", [("yes", 0), ("no", 1)])
def test_a_dry_run_builds_the_request_of_a_batch_api(cli: Any, optional: str, code: int) -> None:
    done = cli("cli_not_json", "--dry-run", "-p", f"flag={optional}")
    assert done.code == code and "Invalid request: TypeError" in done.text, str(done)
    failed_alone = "records processed, but 1 optional destination(s) failed" in done.text
    assert failed_alone is (code == 0), str(done)


def test_a_dry_run_counts_an_optional_destination_that_refuses(cli: Any) -> None:
    done = cli("cli_not_json", "--dry-run", "--json", "-p", "flag=yes")
    assert done.code == 0 and '"destinations_failed_optional": 1' in done.out, str(done)
