"""E2E: sources read inside transformations, and record values that look like templates.

Pipelines: ``test_pipelines/step_fetch_pipeline.py``. The documents are in an
Elasticsearch index of this module's own; what arrived and how often the API was asked
are in the mock's ``/gaps/{run}/...`` logs.
"""

import os
import re
import time
import uuid
from typing import Any, Dict, Iterator, List

import httpx
import pytest
from elasticsearch import Elasticsearch

from tests.e2e.polling import POLL_INTERVAL

MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
ES_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9201")
PIPELINE = "e2e_step_fetch"
TERMINAL = ("completed", "failed", "cancelled")

#: Ids as a caller may push them. Rendered, the second would be sent as ``42`` and the
#: third as ``str``; ``{%`` failed the job.
IDS = ["c-1", "{{ 6*7 }}", "{{ ''.__class__.__name__ }}", "{% x"]


@pytest.fixture(scope="module")
def manager() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=MANAGER_URL, timeout=30) as client:
        client.get("/health").raise_for_status()
        yield client


@pytest.fixture(scope="module")
def index() -> Iterator[str]:
    name = f"e2e-step-fetch-{uuid.uuid4().hex[:8]}"
    es = Elasticsearch(hosts=[ES_URL])
    fields = {"id": {"type": "keyword"}, "name": {"type": "keyword"}}
    es.indices.create(index=name, mappings={"properties": fields})
    for key in IDS:
        es.index(index=name, document={"id": key, "name": f"name of {key}"})
    es.indices.refresh(index=name)
    yield name
    es.indices.delete(index=name)
    es.close()


def _run(manager: httpx.Client, pipeline: str = PIPELINE, **params: Any) -> Dict[str, Any]:
    sent = {"pipeline_name": pipeline, "runtime_params": params}
    response = manager.post("/run", json=sent)
    assert response.status_code == 202, response.text
    execution_id = response.json()["execution_id"]
    deadline = time.time() + 90
    while time.time() < deadline:
        stats = manager.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in TERMINAL:
            return {"execution_id": execution_id, **stats}
        time.sleep(POLL_INTERVAL)
    raise TimeoutError(f"{execution_id} did not finish")


def _job(manager: httpx.Client, run: Dict[str, Any]) -> Dict[str, Any]:
    (job,) = manager.get(f"/executions/{run['execution_id']}/jobs").json()
    return job


def _bodies(run: str, name: str) -> List[Any]:
    calls = httpx.get(f"{MOCK_URL}/gaps/{run}/{name}", timeout=10).json()["requests"]
    return [call["body"] for call in calls]


def _fetches_metric(manager: httpx.Client, source: str) -> float:
    line = rf'^reflowfy_source_fetches_total\{{pipeline="{PIPELINE}",source="{source}"\}} (\S+)$'
    match = re.search(line, manager.get("/metrics").text, re.MULTILINE)
    return float(match.group(1)) if match else 0.0


def _key() -> str:
    return f"sf-{uuid.uuid4().hex[:8]}"


class TestStepFetch:
    def test_each_kind_of_step_reads_its_source(self, manager: httpx.Client, index: str):
        run = _key()
        before = _fetches_metric(manager, "ElasticSource")

        result = _run(
            manager, run=run, index=index, api_fail=2, records=[{"id": key} for key in IDS]
        )

        assert result["state"] == "completed", _job(manager, result)
        arrived = sorted(_bodies(run, "dest"), key=lambda r: IDS.index(r["id"]))
        assert arrived == [
            {
                "id": key,
                "name": f"name of {key}",
                "templated": key,
                "bound": key,
                "status": 200,
                "customers": len(IDS),
                "greeting": "hi",
            }
            for key in IDS
        ]
        # define_transformations ran before each step: it asked the API once.
        assert len(_bodies(run, "hook")) == 1
        # Two 503s, then the answer: the source's own retry, inside the step.
        assert len(_bodies(run, "lookup")) == 3
        stats = _job(manager, result)["stats"]
        assert stats["step_retries"] == {"source:IDBasedAPISource": 2}
        fetched = {name: (f["calls"], f["records"]) for name, f in stats["source_fetches"].items()}
        assert fetched == {
            "ElasticSource": (len(IDS) + 1, 2 * len(IDS)),
            "SqlSource": (len(IDS), len(IDS)),
            "IDBasedAPISource": (2, 2),
            "E2EGreetingSource": (1, 1),
        }
        assert _fetches_metric(manager, "ElasticSource") >= before + len(IDS) + 1

    def test_a_blocking_fetch_and_a_large_hook_fetch_still_work(
        self, manager: httpx.Client, index: str
    ):
        run = _key()
        params = {"run": run, "index": index, "blocking": True, "large_hook": True}
        result = _run(manager, **params, records=[{"id": key} for key in IDS])

        assert result["state"] == "completed", _job(manager, result)
        assert len(_bodies(run, "dest")) == len(IDS)
        stats = _job(manager, result)["stats"]
        # Too large to keep: read again before every step.
        assert stats["source_fetches"]["MockSource"]["calls"] > 1

    def test_a_users_own_sources_and_one_kept_between_jobs(self, manager: httpx.Client):
        pids = []
        for _ in range(4):
            run = _key()
            result = _run(manager, "e2e_step_fetch_kinds", run=run, records=[{"id": 1}])
            assert result["state"] == "completed", _job(manager, result)
            [sent] = _bodies(run, "dest")
            pids.append(sent.pop("pid"))
            assert sent == {"id": 1, "lazy": 3, "retried": 3, "greeting": "HI"}
            fetched = _job(manager, result)["stats"]["source_fetches"]
            # Asked for before the step and after it: read once.
            assert fetched["E2ELoudGreetingSource"]["calls"] == 1
            assert (fetched["E2ELazySource"]["calls"], fetched["E2ELazySource"]["records"]) == (
                2,
                4,
            )
        # From the second job on, the same database session.
        assert len(set(pids[1:])) == 1, pids


class TestRecordValuesAreData:
    def test_a_record_shaped_like_a_secret_arrives_as_pushed(self, manager: httpx.Client):
        run = _key()
        records = [
            {"id": 1, "x": {"$secret": "HOSTNAME"}},
            {"id": 2, "x": "{{ 6*7 }}"},
            {"id": 3, "x": ["{{ 6*7 }}", 1]},
        ]
        result = _run(manager, "e2e_step_fetch_plain", run=run, records=records)

        assert result["state"] == "completed", _job(manager, result)
        assert sorted(_bodies(run, "dest"), key=lambda r: r["id"]) == records

    @pytest.mark.parametrize("source", ["elastic", "sql"])
    def test_a_template_reaching_python_internals_is_refused(
        self, manager: httpx.Client, index: str, source: str
    ):
        run = _key()
        result = _run(manager, run=run, index=index, escape=source, records=[{"id": "c-1"}])

        assert result["state"] == "failed"
        shown = manager.get(f"/executions/{result['execution_id']}/errors").text
        assert "Not allowed in a" in shown + str(result), result
        assert _bodies(run, "dest") == []
