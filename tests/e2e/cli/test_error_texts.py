"""What a project's own log lines show of an error, in both formats of the log."""

import pytest

from tests.cli.conftest import Project
from tests.e2e.cli.conftest import live_env

LOGS_AN_ERROR = """
import logging
from typing import Any, List

from reflowfy import (
    AbstractPipeline,
    RuntimeParams,
    SkipRecord,
    console_destination,
    mock_source,
    transformation,
)

logger = logging.getLogger("reflowfy.project")


@transformation("cli_error_texts")
def cli_error_texts(records: List[Any], runtime_params: RuntimeParams) -> List[Any]:
    exc = RuntimeError("no table at postgresql://u:SEKRET1@db/x\\n[parameters: ('SEKRET2',)]")
    fields = {"cause": exc, "tried": "postgresql://u:SEKRET1@db/y", "rate": float("nan")}
    logger.warning("refused: %s", exc, extra=fields)
    return records


@transformation("cli_error_skips", per_record=True)
def cli_error_skips(record: Any, runtime_params: RuntimeParams) -> Any:
    if record["data"]["id"] == 2:
        raise SkipRecord("no database", extra={"tried": "postgresql://u:SEKRET3@db/z"})
    return record


class CliErrorTexts(AbstractPipeline):
    name = "cli_error_texts"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return mock_source([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [cli_error_texts, cli_error_skips]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
"""


@pytest.mark.parametrize("as_json", ["true", "false"])
def test_a_line_quotes_no_password_and_no_bound_value(project: Project, as_json: str) -> None:
    project.write_pipeline("cli_error_texts", LOGS_AN_ERROR)

    env = {**live_env(), "LOG_JSON": as_json, "LOG_DESTINATION": "stdout"}
    result = project.cli("test", "cli_error_texts", "--no-input", env=env)

    assert result.code == 0, str(result)
    assert "refused: no table at postgresql://u:***@db/x" in result.text, str(result)
    assert "postgresql://u:***@db/z" in result.text, str(result)
    assert "SEKRET" not in result.text, str(result)
