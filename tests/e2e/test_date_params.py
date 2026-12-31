"""E2E: ``Param(format=)``. A wrong day starts nothing; a right one reaches the hooks as text."""

import json
import os
import time
import uuid
from pathlib import Path
from typing import Any, Dict, Iterator, List

import httpx
import pytest
from typer.testing import CliRunner

from reflowfy.cli.main import app
from tests.e2e.polling import POLL_INTERVAL
from tests.e2e.test_round2_fixes import _log_line

API_URL = os.getenv("E2E_API_URL", "http://localhost:8003")
MOCK_HTTP_URL = os.getenv("MOCK_HTTP_URL", "http://localhost:8091")
NAME = "e2e_date_params"
ZONED = "e2e_zoned_params"
WRITTEN = "e2e_written_params"
OBJECTS = "e2e_date_objects"
MOMENTS = "e2e_moment_objects"
WINDOWS = "e2e_moment_windows"
PARKED = "e2e_parked_date"
MAX_WAIT = 90
FIFTEEN = sorted(str(number) for number in range(1, 16))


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
    """The params the run's destination was built from, and what else it sent."""
    seen: List[Dict[str, Any]] = []
    deadline = time.monotonic() + MAX_WAIT
    while not seen and time.monotonic() < deadline:
        batches = httpx.get(f"{MOCK_HTTP_URL}/stats", timeout=10.0).json().get("batches", [])
        sent: List[Dict[str, Any]] = [b.get("extra_body_fields", {}) for b in batches]
        seen = [
            {**fields, **fields["runtime_params"]}
            for fields in sent
            if fields.get("runtime_params", {}).get("execution_id") == execution_id
        ]
        time.sleep(POLL_INTERVAL)
    assert seen, "nothing of this run arrived"
    return seen[0]


def _end_hook_got(execution_id: str) -> Any:
    """What the run's ``on_execution_complete`` posted."""
    posted: List[Dict[str, Any]] = []
    deadline = time.monotonic() + MAX_WAIT
    while not posted and time.monotonic() < deadline:
        url = f"{MOCK_HTTP_URL}/gaps/{execution_id}/zoned"
        posted = httpx.get(url, timeout=10.0).json()["requests"]
        time.sleep(POLL_INTERVAL)
    assert len(posted) == 1
    return posted[0]["body"]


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
    assert _end_hook_got(execution_id) == {"since": there}
    assert api.get(f"/executions/{execution_id}/stats").json()["runtime_params"]["since"] == sent


def test_every_hook_gets_a_moment_written_the_pipelines_way(api: httpx.Client) -> None:
    sent = {"since": "2026-12-27T15:30:00Z", "until": "2026-12-28T15:30:00+05:30"}
    execution_id = _started(api, WRITTEN, sent)

    got = _destination_got(execution_id)
    assert (got["since"], got["until"]) == ("2026-12-27 17:30:00", "28/12/2026 12:00+0200")
    assert [row["data"]["clock"] for row in got["rows"]] == [
        "17:30"
    ]  # the query read it as local time
    assert _end_hook_got(execution_id) == {"since": "2026-12-27 17:30:00"}
    row = api.get(f"/executions/{execution_id}/stats").json()["runtime_params"]
    assert {key: row[key] for key in sent} == sent


def test_every_hook_gets_a_declared_date_as_a_date(api: httpx.Client) -> None:
    execution_id = _started(api, OBJECTS, {"day": "2026-12-27"})

    got = _destination_got(execution_id)
    # The query was planned and read with the day as text; the hooks counted with a date.
    assert [(row["data"]["id"], row["before"]) for row in got["rows"]] == [(2, "26/12/2026")]
    assert (got["at_source"], got["day"], got["week"]) == ("Sunday", "2026-12-27", 52)
    assert _end_hook_got(execution_id) == {"after": "2026-12-28"}
    stored = api.get(f"/executions/{execution_id}/stats").json()["runtime_params"]
    assert stored["day"] == "2026-12-27"


def test_every_hook_gets_a_declared_datetime_on_the_pipelines_clock(api: httpx.Client) -> None:
    sent = "2026-12-27T15:30:00Z"
    execution_id = _started(api, MOMENTS, {"since": sent})

    got = _destination_got(execution_id)
    # Only the row after it, from both kinds of column; the hooks counted with a datetime.
    rows = [(row["data"]["id"], row["after"]) for row in got["rows"]]
    assert rows == [(2, "27/12/2026 18:30+0200")]
    assert (got["at_source"], got["zone"]) == ("Sunday 17:30", "Asia/Jerusalem")
    assert got["since"] == "2026-12-27T17:30:00+02:00"
    assert _end_hook_got(execution_id) == {"before": "2026-12-27T16:30:00+02:00"}
    stored = api.get(f"/executions/{execution_id}/stats").json()["runtime_params"]
    assert stored["since"] == sent


def test_a_datetime_without_a_zone_starts_no_run(api: httpx.Client) -> None:
    answer = api.post(f"/pipelines/{MOMENTS}/run", params={"since": "2026-12-27 17:30:00"})
    assert answer.status_code == 422, answer.text
    assert "Parameter 'since' must be a date and time with a zone" in answer.text


def test_a_job_for_each_real_hour_of_the_night_the_clock_goes_back(api: httpx.Client) -> None:
    night = {"since": "2026-10-25T01:00:00+03:00", "until": "2026-10-25T03:00:00+02:00"}
    execution_id = _started(api, WINDOWS, night)

    assert _run_ended(api, execution_id)["state"] == "completed"
    # Three hours, 01:00 twice: no window is empty and none is missing.
    assert _received(execution_id) == ["0100-02", "0100-03", "0200-02"]


@pytest.mark.parametrize(
    ("wrong", "said"),
    [
        ("no zone", "got a datetime without one: datetime(..., tzinfo="),
        ("a day", "as 2026-12-27T15:30:00Z, got a day"),
        ("a moment", "got a datetime object: use .date()"),
        ("too old", "'since' cannot be written in Asia/Jerusalem time"),
        ("before year 1", "'since' cannot be written in Asia/Jerusalem time"),
        ("a number", "unsupported operand type(s) for +"),
    ],
)
def test_a_wrong_date_put_in_a_job_fails_the_run_while_it_is_planned(
    api: httpx.Client, wrong: str, said: str
) -> None:
    sent = {"since": "2026-12-27T15:30:00Z", "until": "2026-12-27T16:30:00Z", "wrong": wrong}
    execution_id = _started(api, WINDOWS, sent)

    ended = _run_ended(api, execution_id)
    assert ended["state"] == "failed" and said in ended["error_message"], ended
    assert api.get(f"/executions/{execution_id}/jobs").json() == []


def _run_ended(api: httpx.Client, execution_id: str) -> Dict[str, Any]:
    deadline = time.monotonic() + MAX_WAIT
    stats: Dict[str, Any] = {}
    while stats.get("state") not in ("completed", "failed") and time.monotonic() < deadline:
        stats = api.get(f"/executions/{execution_id}/stats").json()
        time.sleep(POLL_INTERVAL)
    return stats


def _ended(api: httpx.Client, execution_id: str) -> Dict[str, Any]:
    """The run's only job, once the run has ended."""
    stats = _run_ended(api, execution_id)
    jobs = api.get(f"/executions/{execution_id}/jobs").json()
    assert len(jobs) == 1, stats
    return {**jobs[0], "run_state": stats["state"]}


def _received(folder: str) -> List[str]:
    items = httpx.get(f"{MOCK_HTTP_URL}/items/{folder}", timeout=10.0).json()["received"]
    return sorted(item["item_id"] for item in items)


@pytest.mark.parametrize(
    ("how", "sent_for", "sliced"),
    [("slices", "2026-12-27", True), ("whole", "2026-12-26", False), ("job", "2026-01-01", True)],
)
def test_a_job_parked_with_a_date_goes_on_with_it(
    api: httpx.Client, how: str, sent_for: str, sliced: bool
) -> None:
    run = uuid.uuid4().hex[:8]
    execution_id = _started(api, PARKED, {"day": "2026-12-27", "run": run, "how": how})

    ended = _ended(api, execution_id)
    assert ended["run_state"] == "completed", ended
    # Each delivery built its address from the date; the second read it back from the job's row.
    assert _received(f"{run}-{sent_for}") == FIFTEEN
    assert ended["stats"]["record_rate_parks"] == 1, ended["stats"]
    assert bool(ended["stats"].get("transformed_per_slice")) is sliced
    # The run its end hook started with the date itself, after this one was saved as completed.
    parents: List[Any] = []
    deadline = time.monotonic() + MAX_WAIT
    while execution_id not in parents and time.monotonic() < deadline:
        children = api.get("/executions", params={"pipeline": OBJECTS, "limit": 200}).json()
        parents = [child.get("parent_execution_id") for child in children]
        time.sleep(POLL_INTERVAL)
    assert execution_id in parents


@pytest.mark.parametrize("how", ["text", "key", "fetch"])
def test_a_date_that_cannot_be_saved_keeps_the_job_in_one_delivery(
    api: httpx.Client, how: str
) -> None:
    """The step or the source put text in the declared date, or a date under an own key."""
    run = uuid.uuid4().hex[:8]
    execution_id = _started(api, PARKED, {"day": "2026-12-27", "run": run, "how": how})

    ended = _ended(api, execution_id)
    assert ended["run_state"] == "completed", ended
    assert _received(f"{run}-2026-12-27") == FIFTEEN
    assert not ended["stats"].get("record_rate_parks"), ended["stats"]
    assert _log_line("record_rate_park_unavailable", execution_id)["log.level"] == "warning"


def test_a_job_with_text_that_is_no_day_fails_and_names_it(api: httpx.Client) -> None:
    sent = {"day": "2026-12-27", "run": uuid.uuid4().hex[:8], "how": "job_text"}
    ended = _ended(api, _started(api, PARKED, sent))
    assert ended["run_state"] == "failed", ended
    assert "Parameter 'day' must be a date as YYYY-MM-DD" in ended["error_message"]


def test_a_datetime_without_a_zone_starts_no_other_pipeline(api: httpx.Client) -> None:
    sent = {"day": "2026-12-27", "run": uuid.uuid4().hex[:8], "how": "start"}
    ended = _ended(api, _started(api, PARKED, sent))
    assert ended["run_state"] == "failed", ended
    assert "'since' must be a date and time with a zone, got a datetime" in ended["error_message"]


def test_reflowfy_test_gives_the_hooks_the_date(check_postgres: Any) -> None:
    args = ["test", OBJECTS, "--dry-run", "--no-input", "--json", "-p", "day=2026-12-27"]
    env = {"PIPELINE_MODULE": "tests.e2e.test_pipelines"}
    result = CliRunner().invoke(app, args, env=env)
    assert result.exit_code == 0, result.output
    # Its step counts with the day: text there would have failed it.
    (batch,) = json.loads(result.stdout)["batches"]
    assert (batch["records_fetched"], batch["records_out"]) == (1, 1)


def test_a_fixture_saves_a_moment_a_job_and_a_step_made(
    check_postgres: Any, tmp_path: Path
) -> None:
    saved = tmp_path / "windows.json"
    night = ["-p", "since=2026-10-24T23:00:00Z", "-p", "until=2026-10-25T01:00:00Z"]
    record = ["--save-fixture", str(saved), "--freeze-step", "e2e_windows_hour", *night]
    for args in (record, ["--fixture", str(saved)]):
        command = ["test", WINDOWS, "--dry-run", "--no-input", *args]
        result = CliRunner().invoke(
            app, command, env={"PIPELINE_MODULE": "tests.e2e.test_pipelines"}
        )
        assert result.exit_code == 0, result.output
    fixture = json.loads(saved.read_text())
    two = "2026-10-25T02:00:00+02:00"
    assert fixture["job_params"] == [{"until": two}, {"since": two}]
    written = [{"until": "2026-10-25T01:59:59+02:00"}, {"until": "2026-10-25T02:59:59+02:00"}]
    assert fixture["step_params"] == {"e2e_windows_hour": written}


def test_a_wrong_declared_date_starts_no_run(api: httpx.Client) -> None:
    answer = api.post(f"/pipelines/{OBJECTS}/run", params={"day": "2026-02-30"})
    assert answer.status_code == 422, answer.text
    assert "Parameter 'day' must be a date as YYYY-MM-DD, got '2026-02-30'" in answer.text


def test_text_already_written_the_pipelines_way_starts_no_run(api: httpx.Client) -> None:
    answer = api.post(f"/pipelines/{WRITTEN}/run", params={"since": "2026-12-27 17:30:00"})
    assert answer.status_code == 422, answer.text
    assert "Parameter 'since' must be a date and time with a zone" in answer.text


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


def test_the_api_says_how_the_pipeline_gets_a_moment(api: httpx.Client) -> None:
    (listed,) = [p for p in api.get("/pipelines").json()["pipelines"] if p["name"] == WRITTEN]
    ways = [p["text_format"] for p in listed["parameters"]]
    assert ways == ["%Y-%m-%d %H:%M:%S", "%d/%m/%Y %H:%M%z"]
