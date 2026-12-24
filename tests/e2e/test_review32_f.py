"""E2E: review-32 group F on a running stack.

Pipelines: ``tests/e2e/test_pipelines/review32_f_pipelines.py`` (and
``e2e_r10_optional_dedup`` of ``round10_fixes_pipelines.py``).

1. One ``fan_out`` instance returned by ``define_destination`` for every job of a run starts
   each job afresh (``RecordDestination.route`` → ``_start_job``): the job whose optional
   destination failed counts it, the later jobs of the same process do not (they used to
   report the first job's failure too);
2. a job claimed after its execution was paused is handed back unstarted, logged as
   ``job_paused``; ``/resume`` delivers the rest, each record once. The local stack runs the
   jobs in the manager, one after another: a job that pauses its own execution is followed
   by jobs claimed before the dispatch loop's next state check (about once a second);
3. content dedup with an optional destination that failed (``e2e_r10_optional_dedup``) or
   was skipped as unhealthy (``e2e_r32f_unhealthy_dedup``): its claims are given back,
   logged as ``dedup_optional_released``, and the next run writes the records there.

The manager's logs are read from the stack's Elasticsearch (``reflowfy-logs-*``,
``LOG_DESTINATION=elastic``), as ``test_review32_c.py`` does.
"""

import os
import time
import uuid
from typing import Any, Callable, Dict, Iterator, List, Tuple

import httpx
import pytest

from tests.e2e.conftest import API_URL, ELASTICSEARCH_URL, REFLOW_MANAGER_URL
from tests.e2e.held_claim import refused_claims_held
from tests.e2e.polling import POLL_INTERVAL

MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
# The manager as the job sees it: the local stack runs jobs in the manager's own process.
MANAGER_INTERNAL_URL = os.getenv("E2E_R32F_MANAGER_URL", "http://localhost:8001")
MAX_WAIT = 120
TERMINAL = ("completed", "failed", "cancelled")
PIPELINES = ("e2e_r32f_reused_fan_out", "e2e_r32f_pause_self", "e2e_r32f_unhealthy_dedup")

DATABASE_URL = os.getenv(
    "E2E_DATABASE_URL", "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)


@pytest.fixture(scope="module")
def manager(check_reflow_manager: None) -> Iterator[httpx.Client]:
    client = httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=30)
    yield client
    client.close()


def _run_key(name: str) -> str:
    return f"{name}-{uuid.uuid4().hex[:8]}"


def _start(manager: httpx.Client, pipeline: str, params: Dict[str, Any]) -> str:
    resp = manager.post("/run", json={"pipeline_name": pipeline, "runtime_params": params})
    assert resp.status_code == 202, resp.text
    return str(resp.json()["execution_id"])


def _stats(manager: httpx.Client, execution_id: str) -> Dict[str, Any]:
    response = manager.get(f"/executions/{execution_id}/stats")
    assert response.status_code == 200, response.text
    return dict(response.json())


def _wait(manager: httpx.Client, execution_id: str, states: Any = TERMINAL) -> Dict[str, Any]:
    deadline = time.time() + MAX_WAIT
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = _stats(manager, execution_id)
        if stats.get("state") in states:
            return stats
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"{execution_id} not {states} after {MAX_WAIT}s: {stats}")


def _jobs(manager: httpx.Client, execution_id: str) -> List[Dict[str, Any]]:
    response = manager.get(f"/executions/{execution_id}/jobs")
    assert response.status_code == 200, response.text
    return list(response.json())


def _one_job(manager: httpx.Client, pipeline: str, params: Dict[str, Any]) -> Any:
    execution_id = _start(manager, pipeline, params)
    stats = _wait(manager, execution_id)
    assert stats["state"] == "completed", stats
    (job,) = _jobs(manager, execution_id)
    assert job["state"] == "completed", job
    return execution_id, stats, job


def _gaps(run: str, name: str) -> List[Dict[str, Any]]:
    return list(httpx.get(f"{MOCK_URL}/gaps/{run}/{name}", timeout=10).json()["requests"])


def _ok_ids(run: str, name: str) -> List[Any]:
    """The ids of the records the mock accepted (200) at ``/gaps/{run}/{name}``."""
    return sorted(r["body"]["id"] for r in _gaps(run, name) if r["status"] == 200)


def _log_lines(event: str, execution_id: str, timeout: float = 40) -> List[Dict[str, Any]]:
    """Every log line with ``event.action == event`` for the execution, as shipped to the
    stack's Elasticsearch (the handler ships in batches, so it is polled)."""
    query = {
        "bool": {
            "filter": [
                {"match_phrase": {"event.action": event}},
                {"match_phrase": {"execution_id": execution_id}},
            ]
        }
    }
    deadline = time.time() + timeout
    hits: List[Dict[str, Any]] = []
    while True:
        httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_refresh", timeout=10)
        body = {"query": query, "size": 100}
        response = httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_search", json=body, timeout=10)
        if response.status_code == 200:
            hits = list(response.json()["hits"]["hits"])
        if hits or time.time() > deadline:
            break
        time.sleep(1)
    assert hits, f"no {event} log for {execution_id} at {ELASTICSEARCH_URL}"
    return [dict(hit["_source"]) for hit in hits]


def test_this_groups_pipelines_load_with_no_problem() -> None:
    with httpx.Client(base_url=API_URL, timeout=60.0) as api:
        body = api.get("/pipelines").json()
    names = {p["name"] for p in body["pipelines"]}
    assert set(PIPELINES) <= names, sorted(names)
    problems = [
        p for p in body.get("problems", []) if "review32_f" in str(p) or "e2e_r32f" in str(p)
    ]
    assert problems == [], problems


# ---------------------------------------------------------------------------
# 1. one fan_out instance for every job: each job starts afresh
# ---------------------------------------------------------------------------


class TestReusedFanOut:
    def test_one_fan_out_instance_used_for_every_job_starts_each_job_afresh(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("r32freuse")
        jobs = 3

        execution_id = _start(manager, "e2e_r32f_reused_fan_out", {"run": run, "jobs": jobs})
        stats = _wait(manager, execution_id)

        assert stats["state"] == "completed", stats
        rows = _jobs(manager, execution_id)
        assert [j["state"] for j in rows] == ["completed"] * jobs, rows
        job_stats: List[Dict[str, Any]] = [dict(j["stats"] or {}) for j in rows]
        failed = [int(s["destinations_failed_optional"]) for s in job_stats]
        # The optional destination refused only the first job each process sent it; every
        # job routed to both destinations.
        assert [s["destinations"] for s in job_stats] == [2] * jobs, job_stats
        requests = _gaps(run, "req")
        assert sorted(r["body"]["id"] for r in requests) == list(range(1, jobs + 1)), requests
        processes = {r["body"]["host"] for r in requests}
        assert len(processes) < jobs, processes  # some process ran two jobs or more
        # One failure per process: the later jobs of a process used to report it again.
        assert sorted(failed) == [0] * (jobs - len(processes)) + [1] * len(processes), failed
        line = _log_lines("destination_optional_failed", execution_id)
        assert len(line) == len(processes), line


# ---------------------------------------------------------------------------
# 2. a job of a paused execution is handed back: job_paused
# ---------------------------------------------------------------------------


def _paused_with_a_refused_claim(
    manager: httpx.Client, jobs: int, meanwhile: Callable[[str], None] = lambda _: None
) -> Tuple[str, str]:
    """``(run, execution_id)`` of a run that paused itself with its loop claiming the next
    job. ``meanwhile`` is called before that claim's hand-back. Nothing makes the loop claim
    before it sees the pause, so a run where it did not is cancelled and another started."""
    for _ in range(10):
        run = _run_key("r32fpause")
        params = {"run": run, "jobs": jobs, "manager_url": MANAGER_INTERNAL_URL}
        with refused_claims_held(DATABASE_URL, run, local=True) as wait_for_refused_claim:
            execution_id = _start(manager, "e2e_r32f_pause_self", params)
            if wait_for_refused_claim(60):
                meanwhile(execution_id)
                return run, execution_id
        manager.post(f"/executions/{execution_id}/cancel")
    raise AssertionError("no run was paused while its loop claimed the next job")


class TestPausedHandBack:
    def test_a_job_claimed_after_its_execution_paused_is_handed_back_and_logged(
        self, manager: httpx.Client
    ) -> None:
        jobs = 6
        run, execution_id = _paused_with_a_refused_claim(manager, jobs)
        try:
            paused = _wait(manager, execution_id, states=("paused", *TERMINAL))
            assert paused["state"] == "paused", paused
            deadline = time.time() + 60
            states = [j["state"] for j in _jobs(manager, execution_id)]
            while ("running" in states or "dispatched" in states) and time.time() < deadline:
                time.sleep(POLL_INTERVAL)
                states = [j["state"] for j in _jobs(manager, execution_id)]
            assert set(states) <= {"completed", "pending"}, states
            assert "pending" in states, states  # handed back, not run

            lines = _log_lines("job_paused", execution_id)
            assert all(
                line["message"]
                == "Execution is paused — job handed back unstarted; resume sends it"
                for line in lines
            ), lines
            assert {line["log.level"] for line in lines} == {"info"}, lines
            assert len({line["job_id"] for line in lines}) >= 1, lines

            resumed = manager.post(f"/executions/{execution_id}/resume")
            assert resumed.status_code == 200, resumed.text
            done = _wait(manager, execution_id)
        finally:
            manager.post(f"/executions/{execution_id}/cancel")  # 409 once finished

        assert done["state"] == "completed", done
        assert done["jobs_completed"] == jobs, done
        # Each record once: a handed-back job ran only after /resume.
        assert _ok_ids(run, "paused") == list(range(1, jobs + 1))

    def test_a_resume_that_lands_while_a_job_is_handed_back_does_not_strand_it(
        self, manager: httpx.Client
    ) -> None:
        """The claim was refused for the pause, /resume committed, and the hand-back found
        no paused execution: the job stayed dispatched, unsent, and the run never ended."""
        jobs = 4

        def resume(execution_id: str) -> None:
            resumed = manager.post(f"/executions/{execution_id}/resume")
            assert resumed.status_code == 200, resumed.text

        run, execution_id = _paused_with_a_refused_claim(manager, jobs, resume)
        try:
            done = _wait(manager, execution_id)
        finally:
            manager.post(f"/executions/{execution_id}/cancel")  # 409 once finished

        assert done["state"] == "completed", done
        assert done["jobs_completed"] == jobs, done
        assert _ok_ids(run, "paused") == list(range(1, jobs + 1))


# ---------------------------------------------------------------------------
# 3. content dedup: an optional destination's claims are given back
# ---------------------------------------------------------------------------


class TestOptionalClaimsReleased:
    def test_a_failed_optional_destinations_claims_are_given_back_and_logged(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("r32foptfail")

        execution_id, _, job = _one_job(
            manager, "e2e_r10_optional_dedup", {"run": run, "opt_down": True}
        )

        assert job["stats"]["destinations_failed_optional"] == 1, job["stats"]
        (line,) = _log_lines("dedup_optional_released", execution_id)
        assert line["claims"] == 3, line
        assert (
            line["message"] == "Gave back 3 content-dedup claims of failed optional destinations"
        ), line
        assert line["log.level"] == "info", line

    def test_an_unhealthy_optional_destination_gives_back_its_claims(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("r32foptsick")

        first_id, _, first = _one_job(
            manager, "e2e_r32f_unhealthy_dedup", {"run": run, "opt_down": True}
        )

        # Not sent to: its health probe answered 503.
        assert first["stats"]["destinations_failed_optional"] == 1, first["stats"]
        assert _gaps(run, "opt") == []
        assert _ok_ids(run, "req") == [1, 2, 3]
        unhealthy = _log_lines("destination_optional_unhealthy", first_id)
        assert "not sending to it" in unhealthy[0]["message"], unhealthy
        (released,) = _log_lines("dedup_optional_released", first_id)
        assert released["claims"] == 3, released

        _, _, second = _one_job(manager, "e2e_r32f_unhealthy_dedup", {"run": run})

        # Kept, the claims made this run drop every record as already written there.
        assert second["stats"]["destinations_failed_optional"] == 0, second["stats"]
        assert _ok_ids(run, "opt") == [1, 2, 3]
        assert _ok_ids(run, "req") == [1, 2, 3]  # each once over both runs
