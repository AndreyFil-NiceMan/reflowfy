"""E2E: the round-8 fixes on a running stack.

Pipelines: ``tests/e2e/test_pipelines/round8_fixes_pipelines.py``. They send to the mock
HTTP server's ``/gaps/{run}/{name}``, per-test keys, so no test here reads the shared
``/webhook``.

1. a ``kafka_destination`` whose broker is unreachable when the producer starts fails with
   a ``DestinationError`` ("Could not start a producer for topic …"): the destination's
   own retry and the pipeline's ``job_retry`` both retry it, where aiokafka's
   ``KafkaConnectionError`` failed the job at once (9319da2);
2. ``start_pipeline`` and ``pipeline_destination`` refuse a param the target does not
   declare (with a did-you-mean hint) and a negative ``rate_limit``: the job fails and no
   child run is started; ``run_pipeline`` from a hook refuses the same, kept as the hook's
   error, and starts nothing (32c4b8a);
3. ``api_destination(timeout="bad")`` fails the job with a ``ValueError`` naming
   ``timeout=``, not "Invalid request: TypeError" at the first request (0a7641c);
4. ``POST /dlq/schedule`` answers ``warnings`` for a ``job_payload`` key the pipeline does
   not declare, and none when every key is declared (65cff4c);
5. this round's pipelines load with no problem reported.

Not here: the API's 502 without an ``execution_id`` when the manager refuses the API's
token (0a7641c) — on this stack the API and the manager read one ``REFLOWFY_API_TOKEN``,
so the manager never refuses the API; ``tests/unit/test_api_routes_unit.py`` and
``tests/unit/test_distributed_executor.py`` cover it. The CLI fixes of this round are in
``tests/e2e/cli/test_round8_cli.py``.
"""

import os
import time
import uuid
from typing import Any, Dict, Iterator, List

import httpx
import pytest

from tests.e2e.conftest import API_URL, REFLOW_MANAGER_URL
from tests.e2e.polling import POLL_INTERVAL

MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
MAX_WAIT = 120
TERMINAL = ("completed", "failed", "cancelled")
R8_PIPELINES = (
    "e2e_r8_kafka_down",
    "e2e_r8_push_child",
    "e2e_r8_child",
    "e2e_r8_start",
    "e2e_r8_api_timeout",
)
NO_CHILDREN: Dict[str, Any] = {"counts": {}, "runs": []}


@pytest.fixture(scope="module")
def manager(check_reflow_manager: None) -> Iterator[httpx.Client]:
    client = httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=30)
    yield client
    client.close()


@pytest.fixture(scope="module")
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as http:
        assert http.get("/health").status_code == 200, f"the API at {API_URL} is not healthy"
        yield http


def _run_key(name: str) -> str:
    return f"{name}-{uuid.uuid4().hex[:8]}"


def _start(manager: httpx.Client, pipeline: str, params: Dict[str, Any]) -> str:
    body = {"pipeline_name": pipeline, "runtime_params": params}
    resp = manager.post("/run", json=body)
    assert resp.status_code == 202, resp.text
    return str(resp.json()["execution_id"])


def _stats(manager: httpx.Client, execution_id: str) -> Dict[str, Any]:
    response = manager.get(f"/executions/{execution_id}/stats")
    assert response.status_code == 200, response.text
    return dict(response.json())


def _wait(manager: httpx.Client, execution_id: str, timeout: float = MAX_WAIT) -> Dict[str, Any]:
    deadline = time.time() + timeout
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = _stats(manager, execution_id)
        if stats.get("state") in TERMINAL:
            return stats
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"{execution_id} did not finish in {timeout}s: {stats}")


def _wait_hooks(manager: httpx.Client, execution_id: str, timeout: float = 60) -> Dict[str, Any]:
    """Stats once the execution's end-of-run hook has returned."""
    deadline = time.time() + timeout
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = _stats(manager, execution_id)
        if stats["hooks"]["finished_at"]:
            return stats
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"hooks of {execution_id} not finished after {timeout}s: {stats}")


def _jobs(manager: httpx.Client, execution_id: str) -> List[Dict[str, Any]]:
    response = manager.get(f"/executions/{execution_id}/jobs")
    assert response.status_code == 200, response.text
    return list(response.json())


def _gaps(run: str, name: str) -> List[Dict[str, Any]]:
    return list(httpx.get(f"{MOCK_URL}/gaps/{run}/{name}", timeout=10).json()["requests"])


def _one_job(manager: httpx.Client, pipeline: str, params: Dict[str, Any], state: str) -> Any:
    """Run a one-job pipeline; its execution id, stats and job row, the job in ``state``."""
    execution_id = _start(manager, pipeline, params)
    stats = _wait(manager, execution_id)
    assert stats["state"] == state, stats
    (job,) = _jobs(manager, execution_id)
    assert job["state"] == state, job
    return execution_id, stats, job


# ---------------------------------------------------------------------------
# 1. a broker down at producer start is retried
# ---------------------------------------------------------------------------


class TestKafkaBrokerDownAtStart:
    def test_job_retry_retries_a_producer_that_cannot_start(self, manager: httpx.Client) -> None:
        run = _run_key("kafkadown")

        _, _, job = _one_job(manager, "e2e_r8_kafka_down", {"run": run}, "failed")

        # It failed at once with aiokafka's KafkaConnectionError: "none of
        # KafkaConnectionError is in retry_on", retry_count 0.
        stats: Dict[str, Any] = job["stats"] or {}
        assert stats["retry_count"] == 1, stats  # job_retry's one retry was scheduled
        history = stats["error_history"]
        assert [e["type"] for e in history] == ["DestinationError", "DestinationError"], history
        for entry in history:
            assert "Could not start a producer for topic 'e2e-r8-kafka-down'" in entry["message"]
        assert stats["error_type"] == "DestinationError", stats
        assert "Could not start a producer for topic 'e2e-r8-kafka-down'" in (
            job["error_message"] or ""
        ), job
        assert "KafkaConnectionError" not in [e["type"] for e in history], history
        # The destination's own retry_config (2 attempts) retried it too, inside the job.
        assert stats["step_retries"] == {"destination:E2ER8UnprobedKafka": 1}, stats


# ---------------------------------------------------------------------------
# 2. start_pipeline / pipeline_destination / run_pipeline refuse a typo and a bad rate
# ---------------------------------------------------------------------------


class TestStartPipelineChecksParams:
    def test_declared_params_start_the_child(self, manager: httpx.Client) -> None:
        run = _run_key("startok")

        execution_id, _, _ = _one_job(manager, "e2e_r8_start", {"run": run}, "completed")

        # The control: the same call with the declared key starts one child run.
        deadline = time.time() + 60
        runs: List[Dict[str, Any]] = []
        # The row is listed from the parent job's commit; its execution exists once the
        # manager's start poller has staged it ("started").
        while time.time() < deadline and not (runs and runs[0]["status"] != "pending"):
            runs = _stats(manager, execution_id)["child_pipelines"]["runs"]
            time.sleep(POLL_INTERVAL)
        assert [r["pipeline_name"] for r in runs] == ["e2e_r8_push_child"], runs
        assert runs[0]["status"] == "started", runs
        child = _wait(manager, runs[0]["execution_id"])
        assert child["state"] == "completed", child
        received = sorted((r["body"]["id"], r["body"]["region"]) for r in _gaps(run, "child"))
        assert received == [(1, "us"), (2, "us")], received

    @pytest.mark.parametrize(
        "scenario,owner",
        [
            ("typo", "start_pipeline('e2e_r8_push_child')"),
            ("destination_typo", "pipeline_destination('e2e_r8_push_child')"),
        ],
    )
    def test_an_undeclared_param_fails_the_job_and_starts_nothing(
        self, manager: httpx.Client, scenario: str, owner: str
    ) -> None:
        run = _run_key(scenario)

        execution_id, stats, job = _one_job(
            manager, "e2e_r8_start", {"run": run, "scenario": scenario}, "failed"
        )

        # The child ran on region's default with nothing said.
        message = job["error_message"] or ""
        assert owner in message, job
        assert "not declared by e2e_r8_push_child" in message, job
        assert "'regoin' (did you mean 'region'?)" in message, job
        assert stats["child_pipelines"] == NO_CHILDREN, stats
        time.sleep(2 * POLL_INTERVAL)
        assert _stats(manager, execution_id)["child_pipelines"] == NO_CHILDREN
        assert _gaps(run, "child") == []
        assert _gaps(run, "parent") == []

    def test_a_negative_rate_limit_fails_the_job_and_starts_nothing(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("negrate")

        _, stats, job = _one_job(
            manager, "e2e_r8_start", {"run": run, "scenario": "negative_rate"}, "failed"
        )

        # It was stored on the start row and dropped: the child ran unlimited.
        message = job["error_message"] or ""
        assert "rate_limit must be >= 0" in message, job
        assert "got -1" in message, job
        assert stats["child_pipelines"] == NO_CHILDREN, stats
        assert _gaps(run, "child") == []

    @pytest.mark.parametrize(
        "scenario,expected",
        [
            ("hook_typo", ["not declared by e2e_r8_child", "'regoin' (did you mean 'region'?)"]),
            ("hook_negative_rate", ["run_pipeline('e2e_r8_child')", "rate_limit must be >= 0"]),
        ],
    )
    def test_run_pipeline_from_a_hook_refuses_and_starts_nothing(
        self, manager: httpx.Client, scenario: str, expected: List[str]
    ) -> None:
        run = _run_key(scenario)
        execution_id = _start(manager, "e2e_r8_start", {"run": run, "scenario": scenario})
        assert _wait(manager, execution_id)["state"] == "completed"

        stats = _wait_hooks(manager, execution_id)

        # The hook's run_pipeline call is refused; the execution keeps its state.
        assert stats["state"] == "completed", stats
        error = stats["hooks"]["error"] or ""
        assert error.startswith("on_execution_complete raised "), error
        for text in expected:
            assert text in error, error
        listed = manager.get("/executions", params={"pipeline": "e2e_r8_child", "limit": 200})
        assert listed.status_code == 200, listed.text
        assert [e for e in listed.json() if e.get("parent_execution_id") == execution_id] == []
        assert _gaps(run, "plain_child") == []


# ---------------------------------------------------------------------------
# 3. api_destination(timeout="bad")
# ---------------------------------------------------------------------------


class TestApiDestinationTimeout:
    def test_a_bad_timeout_fails_the_job_naming_the_option(self, manager: httpx.Client) -> None:
        run = _run_key("timeout")

        _, _, job = _one_job(
            manager, "e2e_r8_api_timeout", {"run": run, "scenario": "bad"}, "failed"
        )

        # It failed at the first request as "Invalid request: TypeError", naming nothing.
        message = job["error_message"] or ""
        expected = "raised ValueError: api_destination: timeout= must be a number of seconds > 0"
        assert expected in message, job
        assert "got str 'bad'" in message, job
        assert "Invalid request: TypeError" not in message, job
        assert job["attempts"] == 1, job
        assert _gaps(run, "timeout") == []

    def test_a_number_sends(self, manager: httpx.Client) -> None:
        run = _run_key("timeoutok")

        _one_job(manager, "e2e_r8_api_timeout", {"run": run}, "completed")

        assert [r["body"]["id"] for r in _gaps(run, "timeout")] == [1]


# ---------------------------------------------------------------------------
# 4. /dlq/schedule warns about undeclared job_payload keys
# ---------------------------------------------------------------------------


class TestDlqScheduleWarnings:
    def _schedule(self, manager: httpx.Client, payload: Dict[str, Any]) -> Dict[str, Any]:
        response = manager.post(
            "/dlq/schedule",
            json={"job_payload": payload, "pipeline_name": "e2e_r8_child", "delay_minutes": 120},
        )
        assert response.status_code == 201, response.text
        job = dict(response.json())
        # Far in the future; cancelled so it never runs.
        cancelled = manager.delete(f"/dlq/jobs/{job['id']}")
        assert cancelled.status_code == 200, cancelled.text
        return job

    def test_an_undeclared_key_is_answered_as_a_warning(self, manager: httpx.Client) -> None:
        run = _run_key("dlqwarn")

        job = self._schedule(manager, {"run": run, "regoin": "us"})

        # It was accepted silently and the deferred run ignored the key.
        warnings: List[str] = job["warnings"] or []
        assert len(warnings) == 1, job
        assert warnings[0].startswith("parameters ignored, not declared by e2e_r8_child: "), job
        assert "'regoin' (did you mean 'region'?)" in warnings[0], job
        stored = manager.get(f"/dlq/jobs/{job['id']}")
        assert stored.status_code == 200, stored.text
        assert stored.json()["warnings"] is None  # in the answer only

    def test_declared_keys_have_no_warning(self, manager: httpx.Client) -> None:
        run = _run_key("dlqok")

        job = self._schedule(manager, {"run": run, "region": "us"})

        assert job["warnings"] is None, job


# ---------------------------------------------------------------------------
# 5. this round's pipelines load
# ---------------------------------------------------------------------------


def test_this_rounds_pipelines_load_with_no_problem(api: httpx.Client) -> None:
    body = api.get("/pipelines").json()
    names = {p["name"] for p in body["pipelines"]}

    assert set(R8_PIPELINES) <= names, sorted(set(R8_PIPELINES) - names)
    problems = [line for line in body["problems"] if "round8_fixes" in line or "e2e_r8" in line]
    assert problems == [], problems
