"""E2E: ``Param(format=)``. A wrong day starts nothing; a right one reaches the hooks as text."""

import os
import time
from typing import Any, Dict, Iterator, List

import httpx
import pytest
from tests.e2e.polling import POLL_INTERVAL

API_URL = os.getenv("E2E_API_URL", "http://localhost:8003")
MOCK_HTTP_URL = os.getenv("MOCK_HTTP_URL", "http://localhost:8091")
NAME = "e2e_date_params"
ZONED = "e2e_zoned_params"
MAX_WAIT = 90


@pytest.fixture(scope="module")
def api(check_reflow_manager: Any, check_mock_http: Any) -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as client:
        yield client


def _runs(api: httpx.Client) -> int:
    answer = api.get("/executions", params={"pipeline": NAME})
    assert answer.status_code == 200, answer.text
    return len(answer.json())


def _started(api: httpx.Client, name: str, sent: Dict[str, str]) -> str:
    answer = api.post(f"/pipelines/{name}/run", params=sent)
    assert answer.status_code in (200, 202), answer.text
    execution_id: str = answer.json()["execution_id"]
    return execution_id


def _destination_got(execution_id: str) -> Dict[str, Any]:
    """The params the run's destination was built from."""
    seen: List[Dict[str, Any]] = []
    deadline = time.monotonic() + MAX_WAIT
    while not seen and time.monotonic() < deadline:
        batches = httpx.get(f"{MOCK_HTTP_URL}/stats", timeout=10.0).json().get("batches", [])
        params = [b.get("extra_body_fields", {}).get("runtime_params", {}) for b in batches]
        seen = [p for p in params if p.get("execution_id") == execution_id]
        time.sleep(POLL_INTERVAL)
    assert seen, "nothing of this run arrived"
    return seen[0]


def test_a_right_day_and_moment_reach_the_hooks_as_they_were_sent(api: httpx.Client) -> None:
    sent = {"from_day": "2026-12-27", "since": "2026-12-27T15:30:00Z"}
    got = _destination_got(_started(api, NAME, sent))
    assert {key: got[key] for key in sent} == sent


def test_every_hook_gets_a_moment_in_the_pipelines_zone(api: httpx.Client) -> None:
    sent, there = "2026-12-27T15:30:00Z", "2026-12-27T17:30:00+02:00"
    execution_id = _started(api, ZONED, {"since": sent})

    got = _destination_got(execution_id)
    assert (got["at_source"], got["since"]) == (there, there)
    # The hook at the run's end reads the stored params, which hold what was sent.
    at_the_end: List[Dict[str, Any]] = []
    deadline = time.monotonic() + MAX_WAIT
    while not at_the_end and time.monotonic() < deadline:
        url = f"{MOCK_HTTP_URL}/gaps/{execution_id}/zoned"
        at_the_end = httpx.get(url, timeout=10.0).json()["requests"]
        time.sleep(POLL_INTERVAL)
    assert [request["body"] for request in at_the_end] == [{"since": there}]
    assert api.get(f"/executions/{execution_id}/stats").json()["runtime_params"]["since"] == sent


@pytest.mark.parametrize(
    "sent",
    ["9999-12-31T23:59:59Z", "1900-01-01T00:00:00Z"],  # the year 10000 there; +02:20:40
)
def test_a_moment_that_cannot_be_written_in_the_zone_starts_no_run(
    api: httpx.Client, sent: str
) -> None:
    answer = api.post(f"/pipelines/{ZONED}/run", params={"since": sent})
    assert answer.status_code == 422, answer.text
    assert "Parameter 'since' cannot be written in Asia/Jerusalem time" in answer.text


def test_a_wrong_day_is_refused_and_starts_no_run(api: httpx.Client) -> None:
    before = _runs(api)
    answer = api.post(f"/pipelines/{NAME}/run", params={"from_day": "2026-02-30"})

    assert answer.status_code == 422, answer.text
    assert "Parameter 'from_day' must be a date as YYYY-MM-DD, got '2026-02-30'" in answer.text
    assert _runs(api) == before


def test_a_wrong_moment_is_not_queued_for_later(api: httpx.Client) -> None:
    payload = {"from_day": "2026-12-27", "since": "2026-12-27 15:30:00"}
    answer = api.post(
        "/dlq/schedule",
        json={"pipeline_name": NAME, "job_payload": payload, "delay_minutes": 120},
    )

    assert answer.status_code == 422, answer.text
    assert "must be a date and time with a zone" in answer.text
    queued = api.get("/dlq/jobs", params={"pipeline_name": NAME, "status_filter": "pending"})
    assert queued.status_code == 200 and queued.json()["jobs"] == [], queued.text


def test_the_api_says_which_parameters_are_dates(api: httpx.Client) -> None:
    (listed,) = [p for p in api.get("/pipelines").json()["pipelines"] if p["name"] == NAME]
    formats = {p["name"]: p.get("format") for p in listed["parameters"]}
    assert formats == {"from_day": "date", "since": "date-time"}


def test_the_api_says_in_which_zone_the_pipeline_gets_a_moment(api: httpx.Client) -> None:
    (listed,) = [p for p in api.get("/pipelines").json()["pipelines"] if p["name"] == ZONED]
    assert [p["timezone"] for p in listed["parameters"]] == ["Asia/Jerusalem"]
