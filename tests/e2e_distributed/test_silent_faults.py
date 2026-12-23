"""Distributed E2E: runs over Kafka that used to complete with wrong, missing or repeated
records. The pipelines are those of ``tests/e2e/test_silent_faults.py``
(``tests/e2e/test_pipelines/silent_faults_pipelines.py``): the manager plans, the workers run
the jobs, and the mock HTTP server logs what arrived."""

import os
import time
import uuid
from typing import Any, Dict, Iterator

import httpx
import psycopg2
import pytest

from tests.e2e.silent_faults import Runs

from .helpers import Manager

MANAGER_URL = os.getenv("E2E_DIST_MANAGER_URL", "http://localhost:8002")
API_URL = os.getenv("E2E_DIST_API_URL", "http://localhost:8003")
MOCK_URL = os.getenv("E2E_DIST_MOCK_HTTP_URL", "http://localhost:8091")
DATABASE_URL = os.getenv(
    "E2E_DIST_DATABASE_URL", "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)
ES_URL = os.getenv("E2E_DIST_ES_URL", "http://localhost:9201")


@pytest.fixture
def runs(manager: Manager) -> Iterator[Runs]:
    made = Runs(MANAGER_URL, MOCK_URL, f"dist-faults-{uuid.uuid4().hex[:8]}")
    yield made
    made.manager.close()


@pytest.fixture
def index() -> Iterator[str]:
    """20 documents: ``n`` a float, ``at`` the last 20 milliseconds, ``many`` an array."""
    name, now = f"dist-faults-{uuid.uuid4().hex[:8]}", int(time.time() * 1000)
    lines = "".join(
        f'{{"index": {{}}}}\n{{"id": {i}, "n": {1 + i / 7}, "at": {now - i}, "many": [{i}, 50]}}\n'
        for i in range(20)
    )
    with httpx.Client(base_url=ES_URL, timeout=60) as es:
        fields = {"n": {"type": "float"}, "at": {"type": "date"}, "many": {"type": "integer"}}
        es.put(f"/{name}", json={"mappings": {"properties": fields}}).raise_for_status()
        es.post(
            f"/{name}/_bulk?refresh=true",
            content=lines,
            headers={"Content-Type": "application/x-ndjson"},
        ).raise_for_status()
        yield name
        es.delete(f"/{name}")


def test_a_query_in_the_url_is_kept_beside_params(runs: Runs):
    assert runs.finish("e2e_fault_destinations", how="query")["state"] == "completed"
    got = [request["query"] for i in range(4) for request in runs.received(str(i))]
    assert got == [{"key": "ab"[i % 2], "version": "3", "dry_run": "false"} for i in range(4)]


def test_each_tenants_records_go_out_with_its_own_header(runs: Runs):
    assert runs.finish("e2e_fault_destinations", how="tenants")["state"] == "completed"
    assert [runs.received(str(i))[0]["tenant"] for i in range(4)] == ["a", "b", "a", "b"]


def test_another_account_at_the_same_address_is_another_destination(runs: Runs):
    for token, sent in (("one", 1), ("two", 2), ("one", 2)):
        stats = runs.finish("e2e_fault_destinations", how="token", token=token)
        assert stats["state"] == "completed", stats
        assert [len(runs.received(str(i))) for i in range(4)] == [sent] * 4, token


@pytest.mark.parametrize("kind", ["sql", "api", "s3"])
def test_every_setting_of_a_source_takes_a_template(runs: Runs, kind: str):
    stats = runs.finish("e2e_fault_sources", kind=kind)
    assert stats["state"] == "completed", stats
    if kind == "sql":
        assert sorted(row["n"] for row in runs.rows()) == [1, 2, 3, 4, 5, 6]
        assert {(row["day"], row["span"], row["raw"]) for row in runs.rows()} == {
            ("mon", "[1, 5)", "AP8=")
        }
    elif kind == "api":
        queries = [r["query"] for i in (1, 2) for r in runs.received(f"mon-{i}")]
        assert queries == [{"version": "3", "day": "mon"}] * 2
    else:
        assert runs.rows()[0]["json"] == [{"n": 1}, {"n": 2}]


@pytest.mark.needs_es
@pytest.mark.parametrize("mode", ["snapshot", "range"])
def test_documents_leaving_the_window_while_jobs_wait(runs: Runs, index: str, mode: str):
    recent = {"query": {"range": {"at": {"gte": "now-20s"}}}}
    stats = runs.finish(
        "e2e_fault_elastic", index=index, field="at", mode=mode, more=recent, wait=21
    )
    assert stats["state"] == "completed", stats
    assert sorted(runs.rows()) == list(range(20))


@pytest.mark.needs_es
def test_a_range_over_a_decimal_field_reads_each_document_once(runs: Runs, index: str):
    stats = runs.finish("e2e_fault_elastic", index=index)
    assert stats["state"] == "completed", stats
    assert sorted(runs.rows()) == list(range(20))


@pytest.mark.needs_es
def test_a_range_over_arrays_is_refused(runs: Runs, index: str):
    stats = runs.finish("e2e_fault_elastic", index=index, field="many")
    assert stats["state"] == "failed", stats
    assert "holds more than one value" in stats["error_message"], stats


def test_a_retried_step_starts_from_the_records_it_got(runs: Runs):
    records = [{"id": i, "amount": i, "each": i, "in_order": i} for i in range(1, 4)]
    stats = runs.finish("e2e_fault_steps", how="retry", records=records)
    assert stats["state"] == "completed", stats
    assert runs.rows() == [
        {"id": i, "amount": 2 * i, "each": 2 * i, "in_order": 2 * i} for i in range(1, 4)
    ]


def test_a_child_gets_the_records_as_they_were_asked_with(runs: Runs):
    stats = runs.finish("e2e_fault_steps", how="call", records=[{"id": 1, "amount": 5}])
    assert runs.rows() == [{"id": 1, "amount": "masked"}]
    assert runs.child_rows(stats["execution_id"]) == [{"id": 1, "amount": 5}]


def test_a_number_json_lacks_is_refused_before_anything_is_sent(runs: Runs):
    stats = runs.finish("e2e_fault_steps", how="nan", records=[{"id": 1, "amount": 5}])
    assert stats["state"] == "failed", stats
    [job] = runs.jobs(stats["execution_id"])
    assert "finite" in job["error_message"] and job["attempts"] == 1, job
    assert runs.rows() == []


def test_a_parked_job_asks_for_its_child_with_every_record(runs: Runs):
    assert runs.finish("e2e_fault_parked", how="alone", records=[{"id": 24}])["state"] == (
        "completed"
    )
    records = [{"id": i} for i in range(25)]
    stats = runs.finish("e2e_fault_parked", rate=60, how="child", records=records)
    assert stats["state"] == "completed", stats
    got = {row["id"] for row in runs.child_rows(stats["execution_id"])}
    assert got >= set(range(24)), sorted(got)


def test_a_failed_job_is_retried_while_the_run_goes_on(runs: Runs):
    """The job was marked sent though nothing sent it."""
    stats = runs.retry_while_running()
    # Each ran, the retried one again: a retry starts the count anew.
    assert stats["state"] == "failed", stats
    jobs = runs.jobs(stats["execution_id"])
    assert [(job["state"], job["attempts"]) for job in jobs] == [("failed", 1)] * 4


@pytest.mark.chaos
def test_an_upgrade_does_not_fail_a_run_in_flight_manager(runs: Runs, chaos: Any):
    """The database goes back to before ``plan_complete``, as an old version left it, and the
    manager starts again, as an upgrade does: the run was failed as planned only in part."""
    execution_id = runs.start("e2e_fault_parked", rate=60, records=[{"id": i} for i in range(40)])
    db = psycopg2.connect(DATABASE_URL)
    db.autocommit = True
    cursor, planned = db.cursor(), None
    deadline = time.time() + 60
    while planned != (True,):
        assert time.time() < deadline
        time.sleep(0.2)
        cursor.execute(
            "SELECT plan_complete FROM executions WHERE execution_id = %s", (execution_id,)
        )
        planned = cursor.fetchone()

    def as_an_old_version_left_it() -> None:
        cursor.execute("ALTER TABLE executions DROP COLUMN plan_complete")

    chaos.restart_manager(first=as_an_old_version_left_it)
    db.close()

    assert runs.wait(execution_id, timeout=180)["state"] == "completed"


def test_a_failed_job_is_retried_at_once(runs: Runs):
    """Requeued by the database's clock, it is neither early nor taken for one already sent."""
    stats = runs.finish("e2e_fault_steps", how="nan", records=[{"id": 1, "amount": 5}])
    execution_id, started = stats["execution_id"], time.time()
    none = runs.manager.post(
        f"/executions/{execution_id}/retry-failed", params={"force": "true", "error_contains": "%"}
    )
    assert none.status_code == 404 or none.json()["requeued"] == 0, none.text
    answer = runs.manager.post(f"/executions/{execution_id}/retry-failed", params={"force": "true"})
    assert answer.status_code == 200, answer.text
    assert runs.wait(execution_id)["state"] == "failed"  # NaN again
    assert time.time() - started < 60
    [job] = runs.jobs(execution_id)
    assert job["attempts"] == 1, job


def test_a_parameter_left_out_of_a_run_route_stays_out(runs: Runs):
    url = f"{API_URL}/pipelines/e2e_fault_destinations/run"
    note = "postgresql://app:p/a?s#s@db:5432/x"
    sent: Any = {"run": runs.run, "how": "query", "note": note}
    answer = httpx.post(url, params=sent, timeout=30)
    assert answer.status_code in (200, 202), answer.text
    execution_id = answer.json()["execution_id"]
    assert runs.wait(execution_id)["state"] == "completed"
    [job] = runs.jobs(execution_id)
    params: Dict[str, Any] = job["job_payload"]["metadata"]["runtime_params"]
    assert "top" not in params, params
    assert params["note"] == "postgresql://app:***@db:5432/x"  # the whole password is masked
