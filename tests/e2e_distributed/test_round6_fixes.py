"""The round-6 fixes over Kafka and real workers.

Pipelines: ``pipelines/dist_round6_fixes_pipelines.py``.

1. a source template naming a parameter the run lacks fails the worker's job (an
   ``id_based_api_source`` query parameter) or the run at planning (an
   ``elastic_source`` query, ``E2E_DIST_ES=1``) with "Missing required parameter",
   instead of rendering "" (1339215);
2. ``elastic_source`` (``E2E_DIST_ES=1``): ``docs_per_job=0`` fails the run; a
   ``max_slices`` cap plans no empty job, the workers deliver every document once and the
   manager logs ``max_slices_capped``; ``window_mode="range"`` on a sort field the index
   does not map fails at planning (743e9d5);
3. ``PATCH /executions/{id}/state {"state": "failed"}`` on a slow run cancels the jobs no
   worker started, those already in Kafka included: none is left ``pending`` or
   ``dispatched`` (3551983);
4. ``POST /dlq/schedule`` with params the pipeline refuses answers 422; valid ones are
   still stored (4c6e207);
5. a worker's failed destination health check names its cause in the job's error (the
   sink answers HEAD with ``?head_status=``); a ``kafka_destination`` with a topic name
   Kafka refuses fails the worker's job at once, not retried (2b821c3);
6. a hook that runs its own pipeline again stops at ``PIPELINE_START_MAX_DEPTH``: each run
   one deeper than its parent, every run delivered by the workers once, and the last
   hook's error names the limit (890a80d);
7. this round's pipelines load on the API with no problem reported.

Not here: ``GET /pipelines`` ``problems`` for a reserved parameter name or refused schedule
params (0bf9245, 372cda5): a deployed pipeline with a problem would fail every "no
problems" check (``tests/e2e/cli/test_round6_validate.py`` covers it through
``reflowfy validate``). The API's 502 when the manager refuses its token (18ade1a) needs
the deployment's API and manager started with different ``REFLOWFY_API_TOKEN`` values.

2 reads the manager's logs from the stack's Elasticsearch (``E2E_DIST_LOGS_ES_URL``, index
``reflowfy-logs-*``).
"""

import os
import time
from math import ceil
from typing import Any, Callable, Dict, Iterator, List, Optional

import httpx
import pytest

from tests.e2e_distributed.helpers import (
    Manager,
    Sink,
    assert_exactly_once,
    job_states,
    wait_until_nothing_in_flight,
    wait_until_sent,
)

API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")
LOGS_ES_URL = os.getenv("E2E_DIST_LOGS_ES_URL", "http://localhost:9201")
TERMINAL = ("completed", "failed", "cancelled")
R6_PIPELINES = (
    "dist_r6_template",
    "dist_r6_elastic",
    "dist_r6_slow",
    "dist_r6_dlq",
    "dist_r6_health",
    "dist_r6_kafka",
    "dist_r6_chain",
)

Params = Callable[..., Dict[str, Any]]


@pytest.fixture(scope="module")
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as http:
        try:
            http.get("/health")
        except httpx.HTTPError as exc:
            pytest.fail(f"public API not reachable at {API_URL} (E2E_DIST_API_URL): {exc}")
        yield http


def _failed_job(manager: Manager, pipeline: str, params: Dict[str, Any]) -> Dict[str, Any]:
    """Run a one-job pipeline that must fail on a worker; its job row."""
    execution = manager.run(pipeline, params)
    stats = manager.wait(execution, states=TERMINAL, timeout=120)
    assert stats["state"] == "failed", stats
    (job,) = manager.jobs(execution)
    assert job["state"] == "failed", job
    return job


def _planning_failed(manager: Manager, pipeline: str, params: Dict[str, Any]) -> Dict[str, Any]:
    """Run a pipeline whose planning must fail on the manager; its stats."""
    execution = manager.run(pipeline, params)
    stats = manager.wait(execution, states=TERMINAL, timeout=120)
    assert stats["state"] == "failed", stats
    assert manager.jobs(execution) == [], "a job was planned"
    return stats


def _log_line(event: str, execution_id: str, timeout: float = 40) -> Dict[str, Any]:
    """The first log line with ``event.action == event`` for the execution, as shipped to
    the stack's Elasticsearch (the handler ships in batches, so it is polled)."""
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
        httpx.post(f"{LOGS_ES_URL}/reflowfy-logs-*/_refresh", timeout=10)
        body = {"query": query, "size": 1}
        response = httpx.post(f"{LOGS_ES_URL}/reflowfy-logs-*/_search", json=body, timeout=10)
        if response.status_code == 200:
            hits = list(response.json()["hits"]["hits"])
        if hits or time.time() > deadline:
            break
        time.sleep(1)
    assert hits, f"no {event} log for {execution_id} at {LOGS_ES_URL}"
    return dict(hits[0]["_source"])


# --------------------------------------------------------------------------------
# 1. a source template naming a parameter the run lacks
# --------------------------------------------------------------------------------


def test_a_template_naming_a_missing_param_fails_the_workers_job(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    job = _failed_job(manager, "dist_r6_template", params(scenario="api"))

    # Rendered when the worker fetches: it sent ?env= and the job completed.
    message = job["error_message"] or ""
    assert "Missing required parameter: 'r6_env' is undefined" in message, job
    assert job["attempts"] == 1, job  # a ValueError: not retried
    assert sink.ids(channel) == []


def test_the_template_renders_on_the_worker_when_the_param_is_given(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution = manager.run("dist_r6_template", params(scenario="api", r6_env="dev"))
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [1])


@pytest.mark.needs_es
def test_an_elastic_query_naming_a_missing_param_fails_planning(
    manager: Manager, sink: Sink, channel: str, es_params: Params
) -> None:
    stats = _planning_failed(manager, "dist_r6_template", es_params(scenario="elastic"))

    # It rendered "": the range's bound was "" and the run ended without the data.
    assert not stats.get("no_data"), stats
    message = stats.get("error_message") or ""
    assert "Missing required parameter: 'r6_env' is undefined" in message, stats
    assert sink.ids(channel) == []


@pytest.mark.needs_es
def test_the_elastic_query_runs_when_the_param_is_given(
    manager: Manager, sink: Sink, channel: str, es_params: Params
) -> None:
    execution = manager.run("dist_r6_template", es_params(scenario="elastic", r6_env="20"))
    stats = manager.wait(execution, states=TERMINAL, timeout=300)

    assert stats["state"] == "completed", stats
    assert stats["total_jobs"] == 2, stats  # 20 docs at 10 per job
    assert_exactly_once(sink, channel, range(1, 21))


# --------------------------------------------------------------------------------
# 2. elastic_source planning
# --------------------------------------------------------------------------------


@pytest.mark.needs_es
class TestElasticPlanning:
    def test_docs_per_job_zero_fails_the_run(
        self, manager: Manager, sink: Sink, channel: str, es_params: Params
    ) -> None:
        stats = _planning_failed(manager, "dist_r6_elastic", es_params(docs_per_job=0))

        # It planned one job for the whole query, silently.
        expected = "elastic_source: docs_per_job must be an int >= 1, got 0"
        assert expected in (stats.get("error_message") or ""), stats
        assert sink.ids(channel) == []

    def test_a_max_slices_cap_plans_no_empty_job_and_is_logged(
        self, manager: Manager, sink: Sink, channel: str, es_params: Params
    ) -> None:
        docs, max_slices = 100, 40
        size = ceil(docs / max_slices)  # 3 documents per window
        expected_jobs = ceil(docs / size)  # 34, not 40 with the last 6 empty

        execution = manager.run(
            "dist_r6_elastic",
            es_params(max_seq=docs, docs_per_job=1, max_slices=max_slices),
        )
        stats = manager.wait(execution, states=TERMINAL, timeout=300)

        assert stats["state"] == "completed", stats
        assert stats["total_jobs"] == expected_jobs, stats
        assert job_states(manager, execution) == {"completed": expected_jobs}
        inputs = sorted(j["stats"]["records_input"] for j in manager.jobs(execution))
        assert inputs[0] > 0, inputs  # no empty job
        assert_exactly_once(sink, channel, range(1, docs + 1))
        line = _log_line("max_slices_capped", execution)
        assert (line["jobs_wanted"], line["jobs"]) == (docs, expected_jobs), line

    def test_range_on_an_unmapped_sort_field_fails_at_planning(
        self, manager: Manager, sink: Sink, channel: str, es_params: Params
    ) -> None:
        stats = _planning_failed(
            manager, "dist_r6_elastic", es_params(docs_per_job=10, scenario="unmapped")
        )

        # It planned one job, which failed on the worker on its sort ("No mapping found").
        expected = "the sort field 'dist_r6_unmapped' is not mapped in 'docs'"
        assert expected in (stats.get("error_message") or ""), stats
        assert sink.ids(channel) == []


# --------------------------------------------------------------------------------
# 3. force-failing a slow run cancels the jobs not started
# --------------------------------------------------------------------------------


def test_force_failing_leaves_no_job_pending_or_dispatched(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    # 30 jobs at one per second: most are still pending when it is failed.
    execution = manager.run("dist_r6_slow", params(job_count=30, slow_s=0.5), rate_limit=60)
    wait_until_sent(manager, execution, at_least=2)

    response = manager.http.patch(
        f"/executions/{execution}/state",
        json={"state": "failed", "error_message": "dist_r6 operator stopped it"},
    )

    assert response.status_code == 200, response.text
    assert response.json()["state"] == "failed"
    states = wait_until_nothing_in_flight(manager, execution)
    # They stayed pending with no loop to run them, and /cancel said "already finished".
    assert not states.get("pending") and not states.get("dispatched"), states
    assert states.get("cancelled", 0) >= 1, states
    stats = manager.stats(execution)
    assert stats["state"] == "failed", stats
    assert stats["error_message"] == "dist_r6 operator stopped it", stats
    assert stats["jobs_cancelled"] == states["cancelled"], stats
    time.sleep(3)  # nothing is delivered afterwards, and nothing twice
    delivered = sink.ids(channel)
    assert len(delivered) == states.get("completed", 0), (delivered, states)
    assert len(set(delivered)) == len(delivered), delivered
    assert manager.post(f"/executions/{execution}/cancel").status_code == 409


# --------------------------------------------------------------------------------
# 4. /dlq/schedule refuses params the pipeline refuses
# --------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "extra,drop_run,expected",
    [
        ({"size": "many"}, False, "size"),
        ({"size": 2}, True, "run"),
    ],
)
def test_dlq_schedule_refuses_params_the_pipeline_refuses(
    manager: Manager, params: Params, extra: Dict[str, Any], drop_run: bool, expected: str
) -> None:
    payload = params(**extra)
    if drop_run:
        payload.pop("run")

    response = manager.post(
        "/dlq/schedule",
        json={"job_payload": payload, "pipeline_name": "dist_r6_dlq", "delay_minutes": 120},
    )

    # It answered 201 and failed every retry once due, until archived.
    assert response.status_code == 422, response.text
    detail = str(response.json()["detail"])
    assert detail.startswith("Invalid parameters:"), detail
    assert expected in detail, detail


def test_dlq_schedule_still_stores_valid_params(manager: Manager, params: Params) -> None:
    created = manager.post(
        "/dlq/schedule",
        json={
            "job_payload": params(size=2),
            "pipeline_name": "dist_r6_dlq",
            "delay_minutes": 120,  # never due: deleted below
        },
    )
    assert created.status_code == 201, created.text
    deleted = manager.http.delete(f"/dlq/jobs/{created.json()['id']}")
    assert deleted.status_code == 200, deleted.text


# --------------------------------------------------------------------------------
# 5. destination health and Kafka topic names, on a worker
# --------------------------------------------------------------------------------


def test_a_healthy_destination_delivers(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    execution = manager.run("dist_r6_health", params(head_status=200))
    stats = manager.wait(execution, states=TERMINAL, timeout=120)

    assert stats["state"] == "completed", stats
    assert_exactly_once(sink, channel, [1, 2])


def test_a_failed_health_check_names_the_probes_answer(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    job = _failed_job(manager, "dist_r6_health", params(head_status=503))

    # It was "Destination health check failed" alone; the cause only in a warning.
    message = job["error_message"] or ""
    assert message.startswith("Destination health check failed: "), job
    assert "API destination: HEAD http" in message, job
    assert "answered HTTP 503" in message, job
    stats: Dict[str, Any] = job["stats"] or {}
    assert "answered HTTP 503" in str(stats.get("error")), job
    assert sink.ids(channel) == []  # nothing sent


def test_an_invalid_kafka_topic_fails_the_workers_job_at_once(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    started = time.time()

    job = _failed_job(manager, "dist_r6_kafka", params(topic="dist r6/bad topic"))

    # It waited out the metadata timeout, then failed as a retryable error.
    message = job["error_message"] or ""
    assert "'dist r6/bad topic' is not a valid Kafka topic name" in message, job
    assert "UnknownTopicOrPartition" not in message, job
    assert job["attempts"] == 1, job
    assert time.time() - started < 60, "the job waited for Kafka's metadata"


# --------------------------------------------------------------------------------
# 6. a hook that runs its own pipeline again stops at PIPELINE_START_MAX_DEPTH
# --------------------------------------------------------------------------------


def _chain_of(manager: Manager, root: str) -> List[Dict[str, Any]]:
    """The executions chained from ``root``, root first, each the child of the one before."""
    response = manager.http.get("/executions", params={"pipeline": "dist_r6_chain", "limit": 500})
    assert response.status_code == 200, response.text
    rows: List[Dict[str, Any]] = list(response.json())
    children: Dict[str, List[Dict[str, Any]]] = {}
    for row in rows:
        if row["parent_execution_id"]:
            children.setdefault(row["parent_execution_id"], []).append(row)
    chain = [row for row in rows if row["execution_id"] == root]
    while chain:
        below = children.get(chain[-1]["execution_id"], [])
        assert len(below) <= 1, f"{chain[-1]['execution_id']} chained {len(below)} runs"
        if not below:
            break
        chain.append(below[0])
    return chain


def _hook_failed(row: Optional[Dict[str, Any]]) -> bool:
    return bool(row and row["hooks_finished_at"] and row["hook_error"])


def test_a_hook_that_runs_its_own_pipeline_stops_at_the_depth_limit(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    root = manager.run("dist_r6_chain", params())

    deadline = time.time() + 600
    chain: List[Dict[str, Any]] = []
    while time.time() < deadline:
        chain = _chain_of(manager, root)
        if _hook_failed(chain[-1] if chain else None):
            break
        time.sleep(2)
    else:
        raise AssertionError(f"the chain from {root} did not end in 600s: {chain}")

    # It started one execution per completion for ever, each at depth 0.
    limit = len(chain) - 1
    assert limit >= 1, chain
    assert [row["depth"] for row in chain] == list(range(limit + 1)), chain
    assert all(row["state"] == "completed" for row in chain), chain
    assert all(row["hook_error"] is None for row in chain[:-1]), chain
    error = chain[-1]["hook_error"]
    assert error.startswith("on_execution_complete raised PipelineStartError:"), error
    assert f"PIPELINE_START_MAX_DEPTH ({limit})" in error, error
    assert f"already {limit} pipelines deep" in error, error
    time.sleep(5)  # and no run starts after it
    assert len(_chain_of(manager, root)) == len(chain)
    assert sink.ids(channel) == [1] * len(chain)  # each run delivered once by a worker


# --------------------------------------------------------------------------------
# 7. this round's pipelines load
# --------------------------------------------------------------------------------


def test_this_rounds_pipelines_load_with_no_problem(api: httpx.Client) -> None:
    body = api.get("/pipelines").json()
    names = {p["name"] for p in body["pipelines"]}

    assert set(R6_PIPELINES) <= names, sorted(set(R6_PIPELINES) - names)
    problems = [line for line in body["problems"] if "round6_fixes" in line or "dist_r6" in line]
    assert problems == [], problems
