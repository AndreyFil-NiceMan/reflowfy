"""The round-8 fixes over Kafka and real workers.

Pipelines: ``pipelines/dist_round8_fixes_pipelines.py``.

1. a ``kafka_destination`` whose broker is unreachable when the worker's send starts the
   producer fails with a ``DestinationError`` that ``job_retry`` retries (one retry
   scheduled, both errors in ``error_history``), not aiokafka's ``KafkaConnectionError``
   failing the job at once (9319da2);
2. ``start_pipeline`` and ``pipeline_destination`` on a worker refuse a param the target
   does not declare and a negative ``rate_limit``: the job fails, no child run starts;
   ``run_pipeline`` from a hook on the manager refuses the same (32c4b8a);
3. ``api_destination(timeout="bad")`` fails the worker's job naming ``timeout=``
   (0a7641c);
4. ``POST /dlq/schedule`` answers ``warnings`` for an undeclared ``job_payload`` key
   (65cff4c);
5. a pause stops the backlog already in Kafka: the workers hand its jobs back to
   ``pending`` unstarted, deliveries stop at what was running, and ``/resume`` delivers
   the rest exactly once (59043d6);
6. (chaos) Kafka down when a run starts: the run stays ``running`` with its jobs
   ``pending``, and once Kafka is back it completes, each record delivered once
   (760d36b). Needs ``E2E_DIST_STOP_KAFKA_CMD`` and ``E2E_DIST_START_KAFKA_CMD``;
7. this round's pipelines load on the API with no problem reported.

Not here: the logs ``job_paused`` and ``dispatch_queue_unavailable`` (the distributed
stack's services log to stdout only); the API's 502 without an ``execution_id`` when the
manager refuses the API's token (one token for both services on these stacks); a missing
pipeline naming the project files that failed to import (46569b9) — it needs a pipeline
file that fails to import in the deployed images, which would put a problem in every
suite's ``problems == []`` check (``tests/e2e/cli/test_round8_cli.py`` covers it in a
project of its own).
"""

import os
import time
from typing import Any, Callable, Dict, Iterator, List

import httpx
import pytest

from tests.e2e_distributed.helpers import (
    Manager,
    Sink,
    assert_exactly_once,
    job_states,
    wait_until_nothing_in_flight,
)

API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")
TERMINAL = ("completed", "failed", "cancelled")
R8_PIPELINES = (
    "dist_r8_kafka_down",
    "dist_r8_push_child",
    "dist_r8_child",
    "dist_r8_start",
    "dist_r8_api_timeout",
    "dist_r8_backlog",
)
NO_CHILDREN: Dict[str, Any] = {"counts": {}, "runs": []}

Params = Callable[..., Dict[str, Any]]


@pytest.fixture(scope="module")
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as http:
        try:
            http.get("/health")
        except httpx.HTTPError as exc:
            pytest.fail(f"public API not reachable at {API_URL} (E2E_DIST_API_URL): {exc}")
        yield http


@pytest.fixture
def side_channels(channel: str, sink: Sink) -> Iterator[None]:
    """The children's ``<run>.<region>`` and the parent's ``<run>.parent`` channels."""
    yield
    for suffix in ("us", "eu", "parent"):
        sink.reset(f"{channel}.{suffix}")


def _one_job(manager: Manager, pipeline: str, params: Dict[str, Any], state: str) -> Any:
    """Run a one-job pipeline on the workers; its execution id, stats and job row."""
    execution = manager.run(pipeline, params)
    stats = manager.wait(execution, states=TERMINAL, timeout=180)
    assert stats["state"] == state, stats
    (job,) = manager.jobs(execution)
    assert job["state"] == state, job
    return execution, stats, job


def _children(manager: Manager, execution: str, timeout: float = 60) -> List[Dict[str, Any]]:
    deadline = time.time() + timeout
    runs: List[Dict[str, Any]] = []
    while time.time() < deadline and not runs:
        listed = manager.stats(execution)["child_pipelines"]["runs"]
        runs = [run for run in listed if run["state"]]  # none until the manager starts it
        time.sleep(1)
    return runs


# --------------------------------------------------------------------------------
# 1. a broker down at producer start is retried
# --------------------------------------------------------------------------------


def test_job_retry_retries_a_producer_that_cannot_start_on_a_worker(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _, _, job = _one_job(manager, "dist_r8_kafka_down", params(), "failed")

    # It failed at once with KafkaConnectionError: "none of KafkaConnectionError is in
    # retry_on", retry_count 0.
    stats: Dict[str, Any] = job["stats"] or {}
    assert stats["retry_count"] == 1, stats
    history = stats["error_history"]
    assert [e["type"] for e in history] == ["DestinationError", "DestinationError"], history
    for entry in history:
        assert "Could not start a producer for topic 'dist-r8-kafka-down'" in entry["message"]
    assert stats["step_retries"] == {"destination:DistR8UnprobedKafka": 1}, stats
    assert "Could not start a producer" in (job["error_message"] or ""), job
    assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 2. start_pipeline / pipeline_destination / run_pipeline refuse a typo and a bad rate
# --------------------------------------------------------------------------------


@pytest.mark.usefixtures("side_channels")
class TestStartChecks:
    def test_declared_params_start_the_child_on_the_workers(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ) -> None:
        execution, _, _ = _one_job(manager, "dist_r8_start", params(), "completed")

        runs = _children(manager, execution)
        assert [r["pipeline_name"] for r in runs] == ["dist_r8_push_child"], runs
        child = manager.wait(runs[0]["execution_id"], states=TERMINAL, timeout=180)
        assert child["state"] == "completed", child
        # The child got region "us" (its channel says so), each record once.
        assert_exactly_once(sink, f"{channel}.us", [1, 2])
        assert sink.ids(f"{channel}.eu") == []

    @pytest.mark.parametrize(
        "scenario,owner",
        [
            ("typo", "start_pipeline('dist_r8_push_child')"),
            ("destination_typo", "pipeline_destination('dist_r8_push_child')"),
        ],
    )
    def test_an_undeclared_param_fails_the_job_and_starts_nothing(
        self, manager: Manager, sink: Sink, channel: str, params: Params, scenario: str, owner: str
    ) -> None:
        execution, stats, job = _one_job(
            manager, "dist_r8_start", params(scenario=scenario), "failed"
        )

        # The child ran on region's default ("eu") with nothing said.
        message = job["error_message"] or ""
        assert owner in message, job
        assert "not declared by dist_r8_push_child" in message, job
        assert "'regoin' (did you mean 'region'?)" in message, job
        assert stats["child_pipelines"] == NO_CHILDREN, stats
        time.sleep(3)  # the start poller runs every 2 s
        assert manager.stats(execution)["child_pipelines"] == NO_CHILDREN
        for suffix in ("us", "eu", "parent"):
            assert sink.ids(f"{channel}.{suffix}") == [], suffix

    def test_a_negative_rate_limit_fails_the_job_and_starts_nothing(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ) -> None:
        _, stats, job = _one_job(
            manager, "dist_r8_start", params(scenario="negative_rate"), "failed"
        )

        # It was stored on the start row and dropped: the child ran unlimited.
        message = job["error_message"] or ""
        assert "rate_limit must be >= 0" in message, job
        assert stats["child_pipelines"] == NO_CHILDREN, stats
        assert sink.ids(f"{channel}.eu") == []

    def test_run_pipeline_from_a_hook_refuses_an_undeclared_param(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ) -> None:
        execution, _, _ = _one_job(
            manager, "dist_r8_start", params(scenario="hook_typo"), "completed"
        )

        deadline = time.time() + 60
        stats = manager.stats(execution)
        while time.time() < deadline and not stats["hooks"]["finished_at"]:
            time.sleep(1)
            stats = manager.stats(execution)

        assert stats["state"] == "completed", stats
        error = stats["hooks"]["error"] or ""
        assert error.startswith("on_execution_complete raised "), error
        assert "not declared by dist_r8_child" in error, error
        assert "'regoin' (did you mean 'region'?)" in error, error
        listed = manager.http.get("/executions", params={"pipeline": "dist_r8_child"})
        assert listed.status_code == 200, listed.text
        assert [e for e in listed.json() if e.get("parent_execution_id") == execution] == []
        assert sink.ids(f"{channel}.eu") == []


# --------------------------------------------------------------------------------
# 3. api_destination(timeout="bad")
# --------------------------------------------------------------------------------


def test_a_bad_api_timeout_fails_the_workers_job_naming_the_option(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _, _, job = _one_job(manager, "dist_r8_api_timeout", params(scenario="bad"), "failed")

    # It failed at the first request as "Invalid request: TypeError".
    message = job["error_message"] or ""
    assert "raised ValueError: api_destination: timeout= must be a number" in message, job
    assert "Invalid request: TypeError" not in message, job
    assert job["attempts"] == 1, job
    assert sink.ids(channel) == []


def test_a_numeric_api_timeout_delivers(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _one_job(manager, "dist_r8_api_timeout", params(scenario="ok"), "completed")

    assert_exactly_once(sink, channel, [1])


# --------------------------------------------------------------------------------
# 4. /dlq/schedule warns about undeclared job_payload keys
# --------------------------------------------------------------------------------


@pytest.mark.parametrize("extra,warned", [({"regoin": "us"}, True), ({"region": "us"}, False)])
def test_dlq_schedule_warns_about_an_undeclared_key(
    manager: Manager, channel: str, extra: Dict[str, Any], warned: bool
) -> None:
    response = manager.post(
        "/dlq/schedule",
        json={
            "job_payload": {"run": channel, **extra},
            "pipeline_name": "dist_r8_child",
            "delay_minutes": 120,
        },
    )

    assert response.status_code == 201, response.text
    job = response.json()
    assert manager.http.delete(f"/dlq/jobs/{job['id']}").status_code == 200
    if not warned:
        assert job["warnings"] is None, job
        return
    # It was accepted silently, and the deferred run would have ignored the key.
    (warning,) = job["warnings"]
    assert warning.startswith("parameters ignored, not declared by dist_r8_child: "), job
    assert "'regoin' (did you mean 'region'?)" in warning, job


# --------------------------------------------------------------------------------
# 5. a pause stops the backlog already in Kafka
# --------------------------------------------------------------------------------


def test_a_pause_stops_the_backlog_on_the_workers_and_resume_delivers_the_rest_once(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    total = 60
    execution = manager.run("dist_r8_backlog", params(total=total, slow_s=2.0))
    # No rate limit: the manager sends the whole backlog to Kafka within seconds.
    manager.wait_jobs(execution, at_least=3)

    assert manager.post(f"/executions/{execution}/pause").status_code == 200
    wait_until_nothing_in_flight(manager, execution)

    # The workers took every job already in Kafka: done went on growing while paused,
    # and the whole run finished with no pending job left.
    settled = sink.report(channel)["records"]
    time.sleep(6)  # three jobs' worth per worker: a worker still taking jobs delivers more
    assert sink.report(channel)["records"] == settled, "jobs ran while paused"
    assert settled < total, f"the whole backlog ran while paused ({settled} of {total})"
    states = job_states(manager, execution)
    assert states.get("dispatched", 0) == 0 and states.get("running", 0) == 0, states
    assert states.get("pending", 0) == total - states.get("completed", 0), states
    assert states.get("completed", 0) == settled, states
    assert manager.stats(execution)["state"] == "paused"

    assert manager.post(f"/executions/{execution}/resume").status_code == 200
    stats = manager.wait(execution, states=TERMINAL, timeout=600)
    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, range(1, total + 1))


# --------------------------------------------------------------------------------
# 6. Kafka down when a run starts (chaos)
# --------------------------------------------------------------------------------


@pytest.mark.chaos
def test_a_run_started_while_kafka_is_down_completes_once_kafka_is_back(
    manager: Manager, sink: Sink, channel: str, params: Params, chaos: Any
) -> None:
    total = 10
    chaos.stop_kafka()
    try:
        execution = manager.run("dist_r8_backlog", params(total=total))
        time.sleep(15)  # several dispatch attempts, each refused by the missing broker

        # It ended the drive loop: the run went failed with every job still pending, and
        # /retry-failed (failed jobs only) could not bring it back.
        stats = manager.stats(execution)
        assert stats["state"] == "running", stats
        states = job_states(manager, execution)
        assert states == {"pending": total}, states
        assert sink.ids(channel) == []
    finally:
        chaos.start_kafka()

    stats = manager.wait(execution, states=TERMINAL, timeout=600)
    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, range(1, total + 1))


# --------------------------------------------------------------------------------
# 7. this round's pipelines load
# --------------------------------------------------------------------------------


def test_this_rounds_pipelines_load_with_no_problem(api: httpx.Client) -> None:
    body = api.get("/pipelines").json()
    names = {p["name"] for p in body["pipelines"]}

    assert set(R8_PIPELINES) <= names, sorted(set(R8_PIPELINES) - names)
    problems = [line for line in body["problems"] if "round8_fixes" in line or "dist_r8" in line]
    assert problems == [], problems
