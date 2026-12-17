"""E2E: the round-6 fixes on a running stack.

Pipelines: ``tests/e2e/test_pipelines/round6_fixes_pipelines.py``. They send to the mock
HTTP server's ``/gaps/{run}/{name}``, per-test keys, so no test here reads the shared
``/webhook``.

1. a source template naming a parameter the run lacks fails the run (an
   ``elastic_source`` query, rendered at planning) or the job (an
   ``id_based_api_source`` query parameter, rendered at fetch) with "Missing required
   parameter", instead of rendering "" and completing with no data (1339215);
2. ``elastic_source``: ``docs_per_job=0`` fails the run; a ``max_slices`` cap plans no
   empty job and logs ``max_slices_capped``; ``window_mode="range"`` on a sort field the
   index does not map fails at planning, not in every job (743e9d5);
3. ``PATCH /executions/{id}/state {"state": "failed"}`` on a slow run cancels the jobs no
   worker started: none is left ``pending`` or ``dispatched`` (3551983);
4. ``POST /dlq/schedule`` with params the pipeline refuses answers 422 (4c6e207);
5. a failed destination health check names its cause in the job's error (the API
   destination's 503, reusing ``e2e_r5_health``); a ``kafka_destination`` with a topic
   name Kafka refuses fails its job at once, not retried (2b821c3);
6. a hook that runs its own pipeline again stops at ``PIPELINE_START_MAX_DEPTH``: each
   run one deeper than its parent, and the last hook's error names the limit (890a80d);
7. this round's pipelines load with no problem reported.

Not here: ``GET /pipelines`` ``problems`` for a reserved parameter name or a schedule with
refused params (0bf9245, 372cda5) — a pipeline that has a problem in
``tests/e2e/test_pipelines`` would break every "no problems" check of the suite; it is
tested through ``reflowfy validate`` in ``tests/e2e/cli/test_round6_validate.py``. The API
answering 502 when the manager refuses its token (18ade1a) needs the two services started
with different ``REFLOWFY_API_TOKEN`` values, which the stack cannot do (one variable feeds
both).

2 reads the manager's logs from the stack's Elasticsearch (``reflowfy-logs-*``,
``LOG_DESTINATION=elastic``), as ``test_round5_fixes.py`` does.
"""

import os
import time
import uuid
from math import ceil
from typing import Any, Dict, Iterator, List, Optional

import httpx
import pytest

from reflowfy import (
    AbstractPipeline,
    RuntimeParams,
    SkipRecord,
    console_destination,
    job,
    kafka_destination,
    mock_source,
    transformation,
)
from reflowfy.core.exceptions import TransformationError
from reflowfy.testing import (
    UnmockedCallError,
    apply_transformation,
    assert_skipped,
    mock_network,
    record_fixture,
    run_fixture,
    run_pipeline,
)
from tests.e2e.conftest import API_URL, ELASTICSEARCH_URL, REFLOW_MANAGER_URL
from tests.e2e.polling import POLL_INTERVAL

MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
MAX_WAIT = 120
TERMINAL = ("completed", "failed", "cancelled")
R6_PIPELINES = (
    "e2e_r6_template",
    "e2e_r6_elastic",
    "e2e_r6_slow",
    "e2e_r6_dlq",
    "e2e_r6_kafka",
    "e2e_r6_chain",
)
#: The test index: ``n`` = 0..DOCS-1 (long), ``tag`` "a" for even ``n``, "b" for odd.
DOCS = 100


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


@pytest.fixture(scope="module")
def es_index(check_elasticsearch: None) -> Iterator[str]:
    """An index of its own: ``DOCS`` documents, ``n`` mapped as long, ``tag`` as keyword."""
    from elasticsearch import Elasticsearch, helpers

    index = f"e2e-r6-{uuid.uuid4().hex[:8]}"
    es = Elasticsearch(hosts=[ELASTICSEARCH_URL])
    try:
        es.indices.create(
            index=index,
            mappings={"properties": {"n": {"type": "long"}, "tag": {"type": "keyword"}}},
            settings={"number_of_shards": 1, "number_of_replicas": 0},
        )
        helpers.bulk(
            es,
            (
                {"_index": index, "_source": {"n": n, "tag": "a" if n % 2 == 0 else "b"}}
                for n in range(DOCS)
            ),
            refresh=True,
        )
        yield index
        es.options(ignore_status=404).indices.delete(index=index)
    finally:
        es.close()


def _run_key(name: str) -> str:
    return f"{name}-{uuid.uuid4().hex[:8]}"


def _start(manager: httpx.Client, pipeline: str, params: Dict[str, Any], **options: Any) -> str:
    body = {"pipeline_name": pipeline, "runtime_params": params, **options}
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


def _jobs(manager: httpx.Client, execution_id: str) -> List[Dict[str, Any]]:
    response = manager.get(f"/executions/{execution_id}/jobs")
    assert response.status_code == 200, response.text
    return list(response.json())


def _job_states(manager: httpx.Client, execution_id: str) -> Dict[str, int]:
    counts: Dict[str, int] = {}
    for item in _jobs(manager, execution_id):
        counts[item["state"]] = counts.get(item["state"], 0) + 1
    return counts


def _gaps(run: str, name: str) -> List[Dict[str, Any]]:
    return list(httpx.get(f"{MOCK_URL}/gaps/{run}/{name}", timeout=10).json()["requests"])


def _failed_job(manager: httpx.Client, pipeline: str, params: Dict[str, Any]) -> Dict[str, Any]:
    """Run a one-job pipeline that must fail; its job row."""
    execution_id = _start(manager, pipeline, params)
    stats = _wait(manager, execution_id)
    assert stats["state"] == "failed", stats
    (job,) = _jobs(manager, execution_id)
    assert job["state"] == "failed", job
    return job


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
        httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_refresh", timeout=10)
        body = {"query": query, "size": 1}
        response = httpx.post(f"{ELASTICSEARCH_URL}/reflowfy-logs-*/_search", json=body, timeout=10)
        if response.status_code == 200:
            hits = list(response.json()["hits"]["hits"])
        if hits or time.time() > deadline:
            break
        time.sleep(1)
    assert hits, f"no {event} log for {execution_id} at {ELASTICSEARCH_URL}"
    return dict(hits[0]["_source"])


# ---------------------------------------------------------------------------
# 1. a source template naming a parameter the run lacks
# ---------------------------------------------------------------------------


class TestUndefinedTemplateParameter:
    def test_an_elastic_query_naming_a_missing_param_fails_planning(
        self, manager: httpx.Client, es_index: str
    ) -> None:
        run = _run_key("tplmiss")

        execution_id = _start(
            manager, "e2e_r6_template", {"run": run, "scenario": "elastic", "index": es_index}
        )
        stats = _wait(manager, execution_id)

        # It rendered "": a term query for "" matched nothing and the run completed as
        # no_data, as if the index were empty.
        assert stats["state"] == "failed", stats
        assert not stats.get("no_data"), stats
        message = stats.get("error_message") or ""
        assert "Missing required parameter: 'r6_env' is undefined" in message, stats
        assert _jobs(manager, execution_id) == []
        assert _gaps(run, "template") == []

    def test_the_same_elastic_query_runs_when_the_param_is_given(
        self, manager: httpx.Client, es_index: str
    ) -> None:
        run = _run_key("tplok")

        execution_id = _start(
            manager,
            "e2e_r6_template",
            {"run": run, "scenario": "elastic", "index": es_index, "r6_env": "a"},
        )
        stats = _wait(manager, execution_id)

        assert stats["state"] == "completed", stats
        assert not stats.get("no_data"), stats
        tags = [r["body"]["data"]["tag"] for r in _gaps(run, "template")]
        assert tags == ["a"] * (DOCS // 2), tags

    def test_an_api_source_param_naming_a_missing_param_fails_the_job(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("tplapi")

        job = _failed_job(manager, "e2e_r6_template", {"run": run, "scenario": "api"})

        # Rendered when the job fetches: it sent ?env= and the job completed.
        message = job["error_message"] or ""
        assert "Missing required parameter: 'r6_env' is undefined" in message, job
        assert job["attempts"] == 1, job  # a ValueError: not retried
        assert _gaps(run, "template") == []

    def test_the_api_source_runs_when_the_param_is_given(self, manager: httpx.Client) -> None:
        run = _run_key("tplapiok")

        execution_id = _start(
            manager, "e2e_r6_template", {"run": run, "scenario": "api", "r6_env": "dev"}
        )
        stats = _wait(manager, execution_id)

        assert stats["state"] == "completed", stats
        assert len(_gaps(run, "template")) == 1


# ---------------------------------------------------------------------------
# 2. elastic_source planning
# ---------------------------------------------------------------------------


class TestElasticPlanning:
    def test_docs_per_job_zero_fails_the_run(self, manager: httpx.Client, es_index: str) -> None:
        run = _run_key("eszero")

        execution_id = _start(
            manager, "e2e_r6_elastic", {"run": run, "index": es_index, "docs_per_job": 0}
        )
        stats = _wait(manager, execution_id)

        # It planned one job for the whole query, silently.
        assert stats["state"] == "failed", stats
        expected = "elastic_source: docs_per_job must be an int >= 1, got 0"
        assert expected in (stats.get("error_message") or ""), stats
        assert _jobs(manager, execution_id) == []
        assert _gaps(run, "es") == []

    def test_a_max_slices_cap_plans_no_empty_job_and_is_logged(
        self, manager: httpx.Client, es_index: str
    ) -> None:
        run = _run_key("escap")
        max_slices = 40
        size = ceil(DOCS / max_slices)  # 100 docs in at most 40 windows: 3 per window
        expected_jobs = ceil(DOCS / size)  # 34, not 40 with the last 6 empty

        execution_id = _start(
            manager,
            "e2e_r6_elastic",
            {"run": run, "index": es_index, "docs_per_job": 1, "max_slices": max_slices},
        )
        stats = _wait(manager, execution_id)

        assert stats["state"] == "completed", stats
        assert stats["total_jobs"] == expected_jobs, stats
        jobs = _jobs(manager, execution_id)
        assert len(jobs) == expected_jobs
        inputs = sorted(j["stats"]["records_input"] for j in jobs)
        assert inputs[0] > 0, inputs  # no empty job
        assert sum(inputs) == DOCS, inputs
        requests = _gaps(run, "es")
        assert len(requests) == expected_jobs, requests
        assert sorted(i for r in requests for i in r["body"]["ids"]) == list(range(DOCS))
        line = _log_line("max_slices_capped", execution_id)
        assert (line["jobs_wanted"], line["jobs"]) == (DOCS, expected_jobs), line
        assert "max_slices=40 caps them at" in line["message"], line

    def test_range_on_an_unmapped_sort_field_fails_at_planning(
        self, manager: httpx.Client, es_index: str
    ) -> None:
        run = _run_key("esunmapped")

        execution_id = _start(
            manager,
            "e2e_r6_elastic",
            {"run": run, "index": es_index, "docs_per_job": 10, "scenario": "unmapped"},
        )
        stats = _wait(manager, execution_id)

        # It planned one job, which failed on its sort ("No mapping found").
        assert stats["state"] == "failed", stats
        expected = f"the sort field 'e2e_r6_unmapped' is not mapped in '{es_index}'"
        assert expected in (stats.get("error_message") or ""), stats
        assert _jobs(manager, execution_id) == []
        assert _gaps(run, "es") == []


# ---------------------------------------------------------------------------
# 3. force-failing a slow run cancels the jobs not started
# ---------------------------------------------------------------------------


class TestForceFail:
    def test_force_failing_leaves_no_job_pending_or_dispatched(self, manager: httpx.Client) -> None:
        run = _run_key("forcefail")
        # 30 jobs at one per second: most are still pending when it is failed.
        execution_id = _start(
            manager, "e2e_r6_slow", {"run": run, "job_count": 30, "slow_s": 0.5}, rate_limit=60
        )
        deadline = time.time() + 60
        states: Dict[str, int] = {}
        while time.time() < deadline:
            states = _job_states(manager, execution_id)
            started = sum(n for state, n in states.items() if state != "pending")
            if started >= 2 and states.get("pending"):
                break
            time.sleep(POLL_INTERVAL)
        else:
            raise AssertionError(f"no job started with others pending within 60s: {states}")

        response = manager.patch(
            f"/executions/{execution_id}/state",
            json={"state": "failed", "error_message": "e2e_r6 operator stopped it"},
        )

        assert response.status_code == 200, response.text
        assert response.json()["state"] == "failed"
        deadline = time.time() + 60
        while time.time() < deadline:
            states = _job_states(manager, execution_id)
            if not states.get("running"):
                break
            time.sleep(POLL_INTERVAL)
        # They stayed pending with no loop to run them, and /cancel said "already finished".
        assert not states.get("pending") and not states.get("dispatched"), states
        assert states.get("cancelled", 0) >= 1, states
        stats = _stats(manager, execution_id)
        assert stats["state"] == "failed", stats
        assert stats["error_message"] == "e2e_r6 operator stopped it", stats
        assert stats["jobs_cancelled"] == states["cancelled"], stats
        time.sleep(3)  # nothing is sent afterwards
        assert len(_gaps(run, "slow")) == states.get("completed", 0)
        assert manager.post(f"/executions/{execution_id}/cancel").status_code == 409


# ---------------------------------------------------------------------------
# 4. /dlq/schedule refuses params the pipeline refuses
# ---------------------------------------------------------------------------


class TestDlqScheduleParams:
    @pytest.mark.parametrize(
        "payload,expected",
        [
            ({"run": "x", "size": "many"}, "size"),
            ({"size": 2}, "run"),
        ],
    )
    def test_params_the_pipeline_refuses_answer_422(
        self, manager: httpx.Client, payload: Dict[str, Any], expected: str
    ) -> None:
        response = manager.post(
            "/dlq/schedule",
            json={"job_payload": payload, "pipeline_name": "e2e_r6_dlq", "delay_minutes": 120},
        )

        # It answered 201 and failed every retry once due, until archived.
        assert response.status_code == 422, response.text
        detail = str(response.json()["detail"])
        assert detail.startswith("Invalid parameters:"), detail
        assert expected in detail, detail
        pending = manager.get(
            "/dlq/jobs", params={"pipeline_name": "e2e_r6_dlq", "status_filter": "pending"}
        )
        assert pending.status_code == 200, pending.text
        assert pending.json()["jobs"] == []  # nothing was stored

    def test_an_unknown_pipeline_is_still_404(self, manager: httpx.Client) -> None:
        response = manager.post(
            "/dlq/schedule",
            json={"job_payload": {"run": "x"}, "pipeline_name": "e2e_r6_no_such_pipeline"},
        )

        assert response.status_code == 404, response.text


# ---------------------------------------------------------------------------
# 5. destination health and Kafka topic names
# ---------------------------------------------------------------------------


class TestDestinationErrors:
    def test_a_failed_health_check_names_the_probes_answer(self, manager: httpx.Client) -> None:
        run = _run_key("h503")

        job = _failed_job(manager, "e2e_r5_health", {"run": run, "head_status": 503})

        # It was "Destination health check failed" alone.
        message = job["error_message"] or ""
        assert message.startswith("Destination health check failed: "), job
        assert "API destination: HEAD http" in message, job
        assert "answered HTTP 503" in message, job
        stats: Dict[str, Any] = job["stats"] or {}
        assert "answered HTTP 503" in str(stats.get("error")), job
        assert _gaps(run, "health") == []

    def test_an_invalid_kafka_topic_fails_the_job_at_once(self, manager: httpx.Client) -> None:
        run = _run_key("ktopic")
        started = time.time()

        job = _failed_job(manager, "e2e_r6_kafka", {"run": run, "topic": "e2e r6/bad topic"})

        # It waited out the metadata timeout, then failed as a retryable error.
        message = job["error_message"] or ""
        assert "'e2e r6/bad topic' is not a valid Kafka topic name" in message, job
        assert "UnknownTopicOrPartition" not in message, job
        assert job["attempts"] == 1, job
        assert time.time() - started < 60, "the job waited for Kafka's metadata"


# ---------------------------------------------------------------------------
# 6. a hook that runs its own pipeline again stops at PIPELINE_START_MAX_DEPTH
# ---------------------------------------------------------------------------


def _chain_of(manager: httpx.Client, root: str) -> List[Dict[str, Any]]:
    """The executions chained from ``root``, root first, each the child of the one before."""
    response = manager.get("/executions", params={"pipeline": "e2e_r6_chain", "limit": 500})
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


def _hook_finished(row: Optional[Dict[str, Any]]) -> bool:
    return bool(row and row["hooks_finished_at"])


class TestChainedRunDepth:
    def test_a_hook_that_runs_its_own_pipeline_stops_at_the_depth_limit(
        self, manager: httpx.Client
    ) -> None:
        run = _run_key("chain")

        root = _start(manager, "e2e_r6_chain", {"run": run})

        deadline = time.time() + 300
        chain: List[Dict[str, Any]] = []
        while time.time() < deadline:
            chain = _chain_of(manager, root)
            last = chain[-1] if chain else None
            if _hook_finished(last) and last is not None and last["hook_error"]:
                break
            time.sleep(1)
        else:
            raise AssertionError(f"the chain from {root} did not end in 300s: {chain}")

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
        assert len(_gaps(run, "chain")) == len(chain)  # each run sent its record once


# ---------------------------------------------------------------------------
# 7. this round's pipelines load
# ---------------------------------------------------------------------------


def test_this_rounds_pipelines_load_with_no_problem(api: httpx.Client) -> None:
    body = api.get("/pipelines").json()
    names = {p["name"] for p in body["pipelines"]}

    assert set(R6_PIPELINES) <= names, sorted(set(R6_PIPELINES) - names)
    problems = [line for line in body["problems"] if "round6_fixes" in line or "e2e_r6" in line]
    assert problems == [], problems


# ---------------------------------------------------------------------------------------
# Gaps A: ``reflowfy.testing`` in this process, as a pipeline author's own test runs it.
# The pipelines below register here only (not on the services). Recording a fixture makes
# real requests to the mock API's ``/gaps/{run}/{name}``; everything else is offline.
# ---------------------------------------------------------------------------------------

GA_KAFKA = os.getenv("E2E_KAFKA_SERVERS", "localhost:9095")
#: What ``e2e_ga_post`` does, changed by a test between recording and replaying.
GA_STEP: Dict[str, Any] = {"body": "recorded", "fetch": False, "query": ""}


def _ga_client() -> httpx.Client:
    return httpx.Client(timeout=10, trust_env=False)


@transformation("e2e_ga_lookup", per_record=True)
def e2e_ga_lookup(record: Dict[str, Any], runtime_params: Dict[str, Any]) -> Dict[str, Any]:
    with _ga_client() as http:
        answer = http.get(f"{MOCK_URL}/ga/lookup?id={record['id']}")
    return {**record, "status": answer.status_code}


@transformation("e2e_ga_lookup_or_skip", per_record=True, on_error="skip")
def e2e_ga_lookup_or_skip(record: Dict[str, Any], runtime_params: Dict[str, Any]) -> Dict[str, Any]:
    with _ga_client() as http:
        http.get(f"{MOCK_URL}/ga/lookup?id={record['id']}")
    return record


@transformation("e2e_ga_sevens", per_record=True)
def e2e_ga_sevens(record: Dict[str, Any], runtime_params: Dict[str, Any]) -> Dict[str, Any]:
    if record["id"] == 7:
        raise SkipRecord("e2e_ga seven")
    if record["id"] == 99:
        raise ValueError("e2e_ga record 99 is broken")
    return record


@transformation("e2e_ga_post")
def e2e_ga_post(records: List[Dict[str, Any]], runtime_params: Dict[str, Any]) -> List[Any]:
    url = f"{MOCK_URL}/gaps/{runtime_params['run']}/fixture{GA_STEP['query']}"
    with _ga_client() as http:
        http.post(url, json={"body": GA_STEP["body"]}).raise_for_status()
    if GA_STEP["fetch"]:
        return [*records, *mock_source([{"id": 1000}]).fetch(dict(runtime_params))]
    return records


class E2eGaParams(RuntimeParams, total=False):
    run: str


class E2eGaFixture(AbstractPipeline[E2eGaParams]):
    name = "e2e_ga_fixture"

    def define_jobs(self, runtime_params: E2eGaParams) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: E2eGaParams) -> Any:
        return [e2e_ga_post]

    def define_destination(self, records: List[Any], runtime_params: E2eGaParams) -> Any:
        return console_destination()


class E2eGaSkips(AbstractPipeline[RuntimeParams]):
    name = "e2e_ga_skips"

    def define_jobs(self, runtime_params: RuntimeParams) -> Any:
        yield job([{"id": 1}, {"id": 7}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [e2e_ga_sevens]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()


class E2eGaPlanBreaks(AbstractPipeline[RuntimeParams]):
    name = "e2e_ga_plan_breaks"

    def define_jobs(self, runtime_params: RuntimeParams) -> Any:
        yield job([{"id": 99}])
        raise RuntimeError("e2e_ga the plan broke after its first job")

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [e2e_ga_sevens]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()


class E2eGaKafka(AbstractPipeline[RuntimeParams]):
    name = "e2e_ga_kafka"

    def define_jobs(self, runtime_params: RuntimeParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return kafka_destination(bootstrap_servers=GA_KAFKA, topic="e2e-ga-never-written")


@pytest.fixture
def ga_step() -> Iterator[Dict[str, Any]]:
    GA_STEP.update(body="recorded", fetch=False, query="")
    yield GA_STEP
    GA_STEP.update(body="recorded", fetch=False, query="")


def _ga_gap_bodies(run: str) -> List[Any]:
    with _ga_client() as http:
        answer = http.get(f"{MOCK_URL}/gaps/{run}/fixture")
    answer.raise_for_status()
    return [r["body"] for r in answer.json()["requests"]]


class TestGaApplyTransformation:
    def test_a_per_record_step_returns_its_records_and_skip_reasons(self) -> None:
        out, skips = apply_transformation(
            e2e_ga_sevens, [{"id": 1}, {"id": 7}, {"id": 2}, {"id": 7}]
        )

        assert out == [{"id": 1}, {"id": 2}]
        assert skips == {"e2e_ga seven": 2}

    def test_a_failing_step_raises_transformation_error_with_the_cause(self) -> None:
        with pytest.raises(TransformationError) as caught:
            apply_transformation(e2e_ga_sevens(), [{"id": 1}, {"id": 99}])

        assert isinstance(caught.value.original_error, ValueError)
        assert "e2e_ga record 99 is broken" in str(caught.value.original_error)

    def test_an_unmocked_request_is_refused_not_sent(self) -> None:
        with pytest.raises(UnmockedCallError) as caught:
            apply_transformation(e2e_ga_lookup, [{"id": 5}])

        assert f"GET {MOCK_URL}/ga/lookup?id=5" in str(caught.value)

    def test_a_refusal_the_step_swallowed_is_still_raised(self) -> None:
        # on_error="skip" turns the refused call into a skipped record; the test still
        # learns that a request went unanswered.
        with pytest.raises(UnmockedCallError) as caught:
            apply_transformation(e2e_ga_lookup_or_skip, [{"id": 5}])

        assert f"GET {MOCK_URL}/ga/lookup?id=5" in str(caught.value)

    def test_inside_mock_network_its_mocks_answer(self) -> None:
        with mock_network() as net:
            net.http.get(f"{MOCK_URL}/ga/lookup?id=5", status=204)
            out, skips = apply_transformation(e2e_ga_lookup, [{"id": 5}])

        assert out == [{"id": 5, "status": 204}]
        assert skips == {}
        assert [call.url for call in net.http.calls] == [f"{MOCK_URL}/ga/lookup?id=5"]

    def test_an_unmocked_request_names_only_the_mocks_close_to_it(self) -> None:
        with mock_network() as net:
            net.http.post(f"{MOCK_URL}/ga/lookup?id=5", json={})  # another method
            net.http.get(f"{MOCK_URL}/ga/other?id=5", json={})  # another path
            net.http.get(f"{MOCK_URL}/ga/lookup?id=6", json={})  # another query
            with pytest.raises(UnmockedCallError) as caught:
                apply_transformation(e2e_ga_lookup, [{"id": 5}])

        close = str(caught.value).split("Close:", 1)[1]
        assert f"mock_http answers GET {MOCK_URL}/ga/lookup?id=6 with another query" in close
        assert "/ga/other" not in close and "POST" not in close, close


class TestGaRunPipeline:
    def test_an_undeclared_param_is_refused(self) -> None:
        with pytest.raises(ValueError) as caught:
            run_pipeline("e2e_ga_fixture", params={"run": "x", "rnu": "y"})

        message = str(caught.value)
        assert message.startswith("Invalid parameters: not declared by e2e_ga_fixture"), message
        assert "'rnu' (did you mean 'run'?)" in message, message

    def test_a_misspelt_destination_is_refused(self) -> None:
        with pytest.raises(ValueError) as caught:
            run_pipeline("e2e_ga_skips", destination="reel")

        assert "destination must be 'capture', 'real' or a destination instance" in str(
            caught.value
        )

    def test_jobs_run_one_job_per_list_and_a_dict_is_refused(self) -> None:
        result = run_pipeline(
            "e2e_ga_skips", jobs=[[{"id": 1}, {"id": 7}], [{"id": 2}]], wrap=False
        )

        assert result.ok, result.error
        assert len(result.jobs) == 2
        assert result.sent == [{"id": 1}, {"id": 2}]
        with pytest.raises(ValueError) as caught:
            run_pipeline("e2e_ga_skips", jobs=[[{"id": 1}], {"id": 2}])
        assert "jobs[1] must be a list of records, got dict" in str(caught.value)

    def test_a_plan_that_breaks_after_a_failed_job_counts_as_more_jobs(self) -> None:
        result = run_pipeline("e2e_ga_plan_breaks")

        # The job's own error is the run's, not the plan's.
        assert isinstance(result.error, TransformationError), result.error
        assert "e2e_ga record 99 is broken" in str(result.error)
        assert result.jobs_not_run is True

    def test_a_count_assert_on_a_run_that_succeeded_blames_no_failure(self) -> None:
        result = run_pipeline("e2e_ga_skips")

        assert result.ok, result.error
        with pytest.raises(AssertionError) as caught:
            assert_skipped(result, reason="e2e_ga seven", count=3)
        message = str(caught.value)
        assert message.startswith("expected 3 record(s) skipped"), message
        assert "failed (" not in message, message

    def test_a_real_kafka_destination_is_refused_without_allow_network(self) -> None:
        with pytest.raises(UnmockedCallError) as caught:
            run_pipeline("e2e_ga_kafka", destination="real")

        message = str(caught.value)
        assert f"a Kafka connection to {GA_KAFKA}" in message, message
        assert "Kafka is not mocked" in message, message


class TestGaFixtures:
    def test_a_redacted_query_value_is_masked_in_the_file_and_still_replays(
        self, ga_step: Dict[str, Any], tmp_path: Any
    ) -> None:
        run = f"ga-{uuid.uuid4().hex[:8]}"
        ga_step["query"] = "?tenant=acme&page=1"

        fixture = record_fixture("e2e_ga_fixture", {"run": run}, redact_fields=["tenant"])
        path = fixture.save(tmp_path / "ga_redacted.json")

        stored = fixture.http[0]["request"]["url"]
        assert stored == f"{MOCK_URL}/gaps/{run}/fixture?tenant=***&page=1", stored
        assert "acme" not in path.read_text()
        # The live request is masked the same way before it is looked up.
        result = run_fixture(path)
        assert result.ok, result.error
        # Recording reached the mock once; the replay did not.
        assert _ga_gap_bodies(run) == [{"body": "recorded"}]

    def test_a_replay_names_a_recorded_request_with_another_body(
        self, ga_step: Dict[str, Any], tmp_path: Any
    ) -> None:
        run = f"ga-{uuid.uuid4().hex[:8]}"
        path = record_fixture("e2e_ga_fixture", {"run": run}).save(tmp_path / "ga_body.json")

        ga_step["body"] = "changed"
        with pytest.raises(UnmockedCallError) as caught:
            run_fixture(path)

        message = str(caught.value)
        assert f"POST {MOCK_URL}/gaps/{run}/fixture" in message, message
        assert (
            f"Close: the fixture recorded POST {MOCK_URL}/gaps/{run}/fixture "
            "with another request body" in message
        ), message

    def test_a_replay_refuses_a_source_fetch_the_fixture_does_not_hold(
        self, ga_step: Dict[str, Any], tmp_path: Any
    ) -> None:
        run = f"ga-{uuid.uuid4().hex[:8]}"
        path = record_fixture("e2e_ga_fixture", {"run": run}).save(tmp_path / "ga_fetch.json")

        ga_step["fetch"] = True
        with pytest.raises(UnmockedCallError) as caught:
            run_fixture(path)

        message = str(caught.value)
        assert "step 'e2e_ga_post' made a fetch on MockSource" in message, message
        assert "Re-record the fixture, or stub it (mock_source)." in message, message
