"""``reflowfy analytics`` and ``reflowfy test --save-fixture`` on what they used to hide."""

import json

import pytest

from tests.cli.conftest import Project
from tests.e2e.cli.conftest import WEBHOOK, live_env
from tests.e2e.clickhouse_history import CLICKHOUSE_URL

ASKS = """
import os
import uuid
from typing import Any, List

import httpx

from reflowfy import (
    AbstractPipeline, Records, RuntimeParams, console_destination, mock_source, transformation,
)

ANSWERS = ['{"email": "a@hidden"}\\n{"email": "b@hidden"}', 'email,c@hidden']


@transformation
def ask(records: Records, runtime_params: RuntimeParams) -> Records:
    address = f"{os.environ['WEBHOOK_URL']}/gaps/cli/{records[0]['data']['id']}"
    for i, answer in enumerate(ANSWERS):
        said = httpx.post(address, params={"answer": answer}, content=str(i))
        records[0][f"answer_{i}"] = len(said.text.splitlines())
    return records


class AskParams(RuntimeParams, total=False):
    max_tokens: int
    page_token: str


class Asks(AbstractPipeline[AskParams]):
    name = "cli_service_asks"

    def define_source(self, runtime_params: AskParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: AskParams) -> Any:
        if runtime_params.get("max_tokens") != 512:
            raise ValueError("no number")
        return [ask]

    def define_destination(self, records: List[Any], runtime_params: AskParams) -> Any:
        return console_destination()
"""


def test_a_refusal_of_clickhouse_says_why_and_hides_the_password(project: Project):
    """Both said "Cannot reach ClickHouse"."""
    env = {**live_env(), "ANALYTICS_ENABLED": "true"}
    wrong = {**env, "CLICKHOUSE_URL": CLICKHOUSE_URL, "CLICKHOUSE_PASSWORD": "hidden-wrong"}
    refused = project.cli("analytics", "status", env=wrong)
    assert refused.code == 1 and "ClickHouse refused" in refused.text, str(refused)
    assert "hidden-wrong" not in refused.text, str(refused)
    address = {**env, "CLICKHOUSE_URL": "clickhouse://admin:hidden-pw@localhost:9000"}
    bad = project.cli("analytics", "status", env=address)
    assert bad.code == 2 and "admin:***@localhost" in bad.text, str(bad)
    assert "hidden-pw" not in bad.text, str(bad)


def test_a_fixture_masks_text_answers_and_says_what_it_could_not(project: Project):
    project.write_pipeline("cli_service_asks", ASKS)
    params = ("-p", "max_tokens=512", "-p", "page_token=abcdef")
    args = ("test", "cli_service_asks", "--no-input", *params)
    fixture = "tests/fixtures/asks.json"
    env = {**live_env(), "WEBHOOK_URL": WEBHOOK}
    saved = project.cli(*args, "--save-fixture", fixture, "--redact", "email", env=env)
    assert saved.code == 0, str(saved)
    stored = json.loads((project.path / fixture).read_text())
    assert stored["params"] == {"max_tokens": 512, "page_token": "<redacted>"}, stored["params"]
    bodies = [exchange["response"]["body"] for exchange in stored["http"]]
    assert "hidden" not in bodies[0], bodies
    said = " ".join(saved.text.split())
    assert "is not JSON, so email could not be masked in it" in said, str(saved)
    assert "page_token are named like a credential" in said, str(saved)


ODD_ONES = """
import os
from typing import Any, List

from reflowfy import (
    AbstractPipeline, BaseDestination, RuntimeParams, api_destination, destination, job,
    transformation,
)


@transformation
def convert(records: List[Any], runtime_params: RuntimeParams) -> List[Any]:
    return [r if isinstance(r, str) else {**r, "rate": r["currency"]} for r in records]


@destination(per_record=True)
async def with_key(record: Any, runtime_params: RuntimeParams) -> BaseDestination:
    return api_destination(
        f"{os.environ['WEBHOOK_URL']}/gaps/keyed/{record['id']}",
        body=record,
        auth_type="apikey",
        auth_token="key-of-the-test",
    )


@destination(per_record=True, timeout=30)
async def in_time(record: Any, runtime_params: RuntimeParams) -> BaseDestination:
    return api_destination(f"{os.environ['WEBHOOK_URL']}/gaps/timed/{record['id']}", body=record)


class Odd(AbstractPipeline[RuntimeParams]):
    name = "cli_service_odd"

    def define_jobs(self, runtime_params: RuntimeParams) -> Any:
        yield job(["a line of text", {"id": 1, "currency": "eur"}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [convert]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return with_key


class Keyed(Odd):
    name = "cli_service_keyed"

    def define_jobs(self, runtime_params: RuntimeParams) -> Any:
        yield job([{"id": 1, "currency": "eur"}])

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [with_key, in_time]
"""

EITHER = """
from typing import Any, List, Union

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, mock_source


class EitherParams(RuntimeParams, total=False):
    what: Union[int, List[int]]


class EitherOne(AbstractPipeline[EitherParams]):
    name = "cli_service_either"

    def define_source(self, runtime_params: EitherParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: EitherParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: EitherParams) -> Any:
        return console_destination()
"""


def test_the_record_without_the_field_is_named_past_one_that_is_text(project: Project):
    project.write_pipeline("cli_service_odd", ODD_ONES)
    env = {**live_env(), "WEBHOOK_URL": WEBHOOK}
    failed = project.cli("test", "cli_service_odd", "--no-input", env=env)
    said = " ".join(failed.text.split())
    assert failed.code == 1 and "currency" in said, str(failed)
    assert "record 2" in said or "Record 2" in said or "index 2" in said, str(failed)
    sent = project.cli("test", "cli_service_keyed", "--no-input", env=env)
    assert sent.code == 0, str(sent)


def test_a_parameter_no_text_can_be_read_as_is_refused(project: Project):
    """It was offered as text, and every run got the text."""
    project.write_pipeline("cli_service_either", EITHER)
    refused = project.cli("validate", env=live_env())
    said = " ".join(refused.text.split())
    assert refused.code == 1 and "EitherParams.what is annotated" in said, str(refused)


SCHEDULED = """
from datetime import date
from typing import Any, List

from reflowfy import (
    AbstractPipeline, RuntimeParams, ScheduledRun, console_destination, mock_source,
)


class Daily(AbstractPipeline[RuntimeParams]):
    name = "cli_service_scheduled"
    schedules = [ScheduledRun(NAME, "0 9 * * *", PARAMS)]

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
"""


@pytest.mark.parametrize(
    ("name", "params", "said"),
    [
        ('"daily"', '{"since": date(2026, 1, 1)}', "has params that are not JSON"),
        ('"d" * 300', "{}", "at most 255 fit"),
        ('"a" + chr(7)', "{}", "control character"),
    ],
)
def test_a_schedule_the_database_cannot_hold_is_refused(
    project: Project, name: str, params: str, said: str
):
    """One of them kept every schedule of the project from firing."""
    code = SCHEDULED.replace("NAME", name).replace("PARAMS", params)
    project.write_pipeline("cli_service_scheduled", code)
    refused = project.cli("validate", env=live_env())
    assert refused.code == 1 and said in " ".join(refused.text.split()), str(refused)
