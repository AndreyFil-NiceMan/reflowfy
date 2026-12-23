"""E2E: a pipeline sends whole records to a push pipeline that fetches by their key.

Pipelines: ``test_pipelines/record_key_pipelines.py``, against a real Elasticsearch index
of this module's own and the mock users API; what arrived is in the mock's
``/gaps/{run}/dest`` log.
"""

import os
import time
import uuid
from typing import Any, Dict, Iterator, List

import httpx
import pytest
from elasticsearch import Elasticsearch

from reflowfy import PushPipeline, RuntimeParams, api_destination, console_destination
from reflowfy.testing import run_pipeline
from tests.e2e.conftest import API_URL
from tests.e2e.polling import POLL_INTERVAL

MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
ES_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9201")
TERMINAL = ("completed", "failed", "cancelled")

#: Each names the next one: read as terms, a whole record also matches its friend.
ROWS = [{"id": "1", "friend": "2"}, {"id": "3", "friend": "4"}]


@pytest.fixture(scope="module")
def manager() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=MANAGER_URL, timeout=30) as client:
        client.get("/health").raise_for_status()
        yield client


@pytest.fixture(scope="module")
def index() -> Iterator[str]:
    name = f"e2e-record-key-{uuid.uuid4().hex[:8]}"
    es = Elasticsearch(hosts=[ES_URL])
    es.indices.create(index=name, mappings={"properties": {"id": {"type": "keyword"}}})
    for key in "1234":
        es.index(index=name, document={"id": key})
    es.indices.refresh(index=name)
    yield name
    es.indices.delete(index=name)
    es.close()


def _wait(manager: httpx.Client, execution_id: str) -> Dict[str, Any]:
    deadline = time.time() + 90
    while time.time() < deadline:
        stats = manager.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in TERMINAL:
            return {"execution_id": execution_id, **stats}
        time.sleep(POLL_INTERVAL)
    raise TimeoutError(f"{execution_id} did not finish")


def _run(manager: httpx.Client, pipeline: str, **params: Any) -> Dict[str, Any]:
    response = manager.post("/run", json={"pipeline_name": pipeline, "runtime_params": params})
    assert response.status_code == 202, response.text
    return _wait(manager, response.json()["execution_id"])


def _child(manager: httpx.Client, parent: Dict[str, Any]) -> Dict[str, Any]:
    """The one run the parent's job started, once it ended."""
    deadline = time.time() + 60
    while time.time() < deadline:
        stats = manager.get(f"/executions/{parent['execution_id']}/stats").json()
        runs: List[Any] = stats["child_pipelines"]["runs"]
        if runs and runs[0]["status"] == "started":
            assert len(runs) == 1, runs
            return _wait(manager, runs[0]["execution_id"])
        time.sleep(POLL_INTERVAL)
    raise TimeoutError(f"no child of {parent['execution_id']}")


def _arrived(run: str) -> List[str]:
    calls = httpx.get(f"{MOCK_URL}/gaps/{run}/dest", timeout=10).json()["requests"]
    return sorted(str(call["body"]["data"]["id"]) for call in calls)


def _key() -> str:
    return f"rk-{uuid.uuid4().hex[:8]}"


@pytest.mark.parametrize(
    ("reader", "ids"), [("elastic", ["1", "3"]), ("api", ["1", "3"]), ("template", ["1"])]
)
def test_the_child_fetches_by_the_key_of_each_record(
    manager: httpx.Client, index: str, reader: str, ids: List[str]
) -> None:
    run = _key()
    parent = _run(manager, "e2e_key_parent", run=run, index=index, reader=reader, rows=ROWS)
    assert parent["state"] == "completed", parent

    child = _child(manager, parent)

    assert child["state"] == "completed", child
    assert _arrived(run) == ids


def test_the_same_pipeline_runs_with_plain_ids(manager: httpx.Client, index: str) -> None:
    run = _key()
    result = _run(manager, "e2e_key_child", run=run, index=index, records=["2", "4"])
    assert result["state"] == "completed", result
    assert _arrived(run) == ["2", "4"]


@pytest.mark.parametrize(
    ("reader", "message"),
    [
        ("whole_elastic", "terms on 'id': value 1 of 2 is a whole record (keys: data)"),
        ("whole_api", "id 1 of 2 is a whole record (keys: data)"),
    ],
)
def test_a_whole_record_where_an_id_belongs_fails_the_run(
    manager: httpx.Client, index: str, reader: str, message: str
) -> None:
    run = _key()
    child = _child(
        manager,
        _run(manager, "e2e_key_parent", run=run, index=index, reader=reader, rows=ROWS),
    )

    assert child["state"] == "failed", child
    assert message in str(child["error_message"]), child
    assert _arrived(run) == []


def test_records_without_the_key_are_refused_where_they_are_sent(
    manager: httpx.Client, index: str
) -> None:
    run = _key()
    refused = manager.post(
        "/run",
        json={
            "pipeline_name": "e2e_key_child",
            "runtime_params": {"run": run, "records": [{"data": {"id": 1}}, {"id": 2}]},
        },
    )
    assert refused.status_code in (400, 422), refused.text
    assert "record 2 of 2: its record_key 'data.id' is missing" in refused.text

    parent = _run(manager, "e2e_key_parent", run=run, index=index, rows=[{"id": None}])
    assert parent["state"] == "failed", parent
    shown = manager.get(f"/executions/{parent['execution_id']}/errors").text
    assert "record 1 of 1: its record_key 'data.id' is NoneType" in shown
    assert parent["child_pipelines"]["runs"] == []


def test_refused_records_reach_no_other_destination_of_the_job(manager: httpx.Client) -> None:
    run = _key()
    parent = _run(manager, "e2e_key_parent", run=run, also=True, rows=[{"id": "1"}, {"x": 2}])
    assert parent["state"] == "failed", parent
    assert _arrived(run) == []

    run = _key()
    parent = _run(manager, "e2e_key_parent", run=run, also=True, reader="api", rows=ROWS)
    assert parent["state"] == "completed", parent
    assert _child(manager, parent)["state"] == "completed"
    assert _arrived(run) == ["1", "1", "3", "3"]


def test_a_saved_fixture_masks_a_redacted_key() -> None:
    from reflowfy.testing.fixtures import record_fixture
    from tests.e2e.test_pipelines import record_key_pipelines  # registers them

    fixture = record_fixture(
        record_key_pipelines.E2EKeyFixture.name,
        params={"records": [{"data": {"id": "a@b.c"}}, {"data": {"id": 2}}]},
        redact_fields=["data.id"],
    )
    masked = record_fixture(
        record_key_pipelines.E2EKeyFixture.name,
        params={"records": [{"data": {"id": "a@b.c"}}]},
        redact_fields=["data"],
    )
    assert "a@b.c" not in str([fixture.job_params, fixture.params, masked.job_params])


def test_a_target_that_checks_its_records_can_be_a_destination(manager: httpx.Client) -> None:
    """Its check was given a placeholder, not the records, so it refused every start."""
    run = _key()
    parent = _run(manager, "e2e_key_parent", run=run, child="e2e_key_checked", rows=ROWS)
    assert parent["state"] == "completed", parent
    assert _child(manager, parent)["state"] == "completed"
    assert _arrived(run) == ["1", "3"]


def test_the_pipeline_is_described_without_any_pushed_record() -> None:
    shown = httpx.get(f"{API_URL}/pipelines", timeout=30).json()["pipelines"]
    (child,) = [p for p in shown if p["name"] == "e2e_key_child"]
    source = child["source"]  # what define_source built, for no keys
    assert source["config"]["base_query"] == {"query": {"terms": {"id": []}}}, child


def test_a_record_key_nothing_would_read_is_refused() -> None:
    with pytest.raises(ValueError, match="sets record_key but no define_source"):

        class _Unused(PushPipeline[RuntimeParams]):
            record_key = "id"

            def define_transformations(self, records: List[Any], runtime_params: Any) -> Any:
                return []

            def define_destination(self, records: List[Any], runtime_params: Any) -> Any:
                return console_destination()

        _Unused()
    with pytest.raises(TypeError, match="record_key must be the name of a field"):
        type("_NoField", (PushPipeline,), {"record_key": ""})


@pytest.mark.parametrize("record", [{"data": {}}, "plain"])
def test_a_template_and_a_missing_field_of_a_pushed_record(record: Any) -> None:
    """``record_key`` finds a record's field as the destinations' templates do."""
    in_url = api_destination(f"{MOCK_URL}/x/{{data.id}}", per_record=True)
    in_query = api_destination(f"{MOCK_URL}/x", per_record=True, params={"id": "{data.id}"})
    for destination in (in_url, in_query):
        with pytest.raises(ValueError, match="placeholder {data.id} has no matching field"):
            destination.check_messages([record])


def test_the_test_toolkit_runs_the_jobs_it_is_given() -> None:
    from tests.e2e.test_pipelines import record_key_pipelines  # registers them

    name = record_key_pipelines.E2EKeyFixture.name
    assert run_pipeline(name, jobs=[[{"id": 1}]], send=False).ok
    with pytest.raises(ValueError, match="record 1 of 1: its record_key"):
        run_pipeline(name, records=[{"id": 1}], send=False)

    sending: Dict[str, Any] = {"child": name, "rows": [{"id": "7"}]}
    dry = run_pipeline(record_key_pipelines.E2EKeyParent.name, params=sending, send=False)
    assert [start.records for start in dry.started_pipelines] == [[{"data": {"id": "7"}}]]
