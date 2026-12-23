"""E2E: runs that used to complete with wrong, missing or repeated records, or to show a
password. Pipelines: ``test_pipelines/silent_faults_pipelines.py``."""

import base64
import os
import subprocess
import sys
import time
import uuid
from contextlib import contextmanager
from typing import Any, ContextManager, Dict, Iterator, List

import httpx
import pytest
from elasticsearch import Elasticsearch
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session

from reflowfy.store.models import Execution, Job
from tests.e2e.silent_faults import Runs

MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
API_URL = os.getenv("E2E_API_URL", "http://localhost:8003")
MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
ES_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9201")
DATABASE_URL = os.getenv(
    "E2E_DATABASE_URL", "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)


@pytest.fixture
def runs() -> Iterator[Runs]:
    made = Runs(MANAGER_URL, MOCK_URL, f"faults-{uuid.uuid4().hex[:8]}")
    yield made
    made.manager.close()


@pytest.fixture
def es() -> Iterator[Elasticsearch]:
    with Elasticsearch(hosts=[ES_URL]) as client:
        yield client


@pytest.fixture
def index(es: Elasticsearch) -> Iterator[str]:
    name = f"e2e-faults-{uuid.uuid4().hex[:8]}"
    yield name
    es.indices.delete(index=list(es.indices.get(index=f"{name}*")))


def _fill(es: Elasticsearch, index: str, mapping: Dict[str, Any], docs: List[Any]) -> None:
    es.indices.create(index=index, mappings={"properties": mapping})
    es.bulk(index=index, operations=[x for d in docs for x in ({"index": {}}, d)], refresh=True)


class TestDestinations:
    def test_a_query_in_the_url_is_kept_beside_params(self, runs: Runs):
        stats = runs.finish("e2e_fault_destinations", how="query")
        assert stats["state"] == "completed", stats
        got = [request["query"] for i in range(4) for request in runs.received(str(i))]
        assert got == [{"key": "ab"[i % 2], "version": "3", "dry_run": "false"} for i in range(4)]

    def test_a_query_in_the_url_of_a_whole_job_is_kept_too(self, runs: Runs):
        assert runs.finish("e2e_fault_destinations", how="query_per_job")["state"] == "completed"
        [request] = runs.received("dest")
        assert request["query"] == {"version": "3", "dry_run": "false"}

    def test_each_tenants_records_go_out_with_its_own_header(self, runs: Runs):
        assert runs.finish("e2e_fault_destinations", how="tenants")["state"] == "completed"
        assert [runs.received(str(i))[0]["tenant"] for i in range(4)] == ["a", "b", "a", "b"]

    def test_another_account_at_the_same_address_is_another_destination(self, runs: Runs):
        """The second account's records were dropped as already sent."""
        for token, sent in (("one", 1), ("two", 2), ("one", 2)):
            stats = runs.finish("e2e_fault_destinations", how="token", token=token)
            assert stats["state"] == "completed", stats
            assert [len(runs.received(str(i))) for i in range(4)] == [sent] * 4, token

    @pytest.mark.parametrize("how", ["secret", "basic", "object", "described", "named", "kafka"])
    def test_the_same_account_is_the_same_destination(self, runs: Runs, how: str):
        """Whatever its password is today, and however its messages are sent."""
        first = runs.finish("e2e_fault_destinations", how=how, token="one")
        assert (first["state"], first["deduplicated_jobs"]) == ("completed", 0), first
        again = runs.finish("e2e_fault_destinations", how=how, token="two")
        assert (again["state"], again["deduplicated_jobs"]) == ("completed", 1), again
        if how != "kafka":
            assert [len(runs.received(str(i))) for i in range(4)] == [1] * 4

    def test_a_function_is_what_it_holds_not_the_object_it_is(self, runs: Runs):
        """Records of one tenant share a destination, and nobody else's."""
        stats = runs.finish("e2e_fault_destinations", how="signers")
        assert stats["state"] == "completed", stats
        assert [runs.received(str(i))[0]["tenant"] for i in range(4)] == ["a", "b", "a", "b"]
        [job] = runs.jobs(stats["execution_id"])
        assert job["stats"]["destinations"] == 2, job["stats"]

    def test_each_record_goes_to_every_destination_of_a_list(self, runs: Runs):
        stats = runs.finish("e2e_fault_destinations", how="two")
        assert stats["state"] == "completed", stats
        names = [f"{prefix}{i}" for prefix in ("", "copy-") for i in range(4)]
        assert [len(runs.received(name)) for name in names] == [1] * 8

    def test_a_url_that_is_none_fails_at_once_without_being_quoted(self, runs: Runs):
        stats = runs.finish("e2e_fault_destinations", how="bad_url")
        assert stats["state"] == "failed", stats
        [job] = runs.jobs(stats["execution_id"])
        assert "the request's URL is not a valid one" in job["error_message"], job
        assert "mock:a" not in job["error_message"], job
        assert "step_retries" not in job["stats"], job["stats"]


class TestSources:
    def test_a_database_named_by_a_parameter_and_types_json_lacks(self, runs: Runs):
        stats = runs.finish("e2e_fault_sources", kind="sql")
        assert stats["state"] == "completed", stats
        rows = sorted(runs.rows(), key=lambda row: row["n"])
        assert [row["n"] for row in rows] == [1, 2, 3, 4, 5, 6]
        assert {(row["day"], row["span"]) for row in rows} == {("mon", "[1, 5)")}
        assert {base64.b64decode(row["raw"]) for row in rows} == {b"\x00\xff"}

    def test_an_api_is_asked_with_its_templates_filled(self, runs: Runs):
        stats = runs.finish("e2e_fault_sources", kind="api")
        assert stats["state"] == "completed", stats
        queries = [r["query"] for i in (1, 2) for r in runs.received(f"mon-{i}")]
        assert queries == [{"version": "3", "day": "mon"}] * 2

    @pytest.mark.parametrize(
        "body, sent", [("none", None), ("text", "plain"), ("object", {"day": "mon"})]
    )
    def test_an_api_gets_the_body_with_the_query(self, runs: Runs, body: str, sent: Any):
        for kind, names in (("api", ["mon-1", "mon-2"]), ("api_batch", ["mon"])):
            stats = runs.finish("e2e_fault_sources", kind=kind, body=body)
            assert stats["state"] == "completed", stats
            got = [(r["query"], r["body"]) for name in names for r in runs.received(name)]
            assert got == [({"version": "3", "day": "mon"}, sent)] * len(names), kind

    def test_a_source_of_the_projects_own_takes_a_template(self, runs: Runs):
        stats = runs.finish("e2e_fault_sources", kind="own", day="tue")
        assert stats["state"] == "completed", stats
        assert runs.rows() == [{"day": "tue"}]

    def test_s3_files_are_matched_and_read_as_written(self, runs: Runs):
        stats = runs.finish("e2e_fault_sources", kind="s3")
        assert stats["state"] == "completed", stats
        [row] = runs.rows()
        assert row["json"] == [{"n": 1}, {"n": 2}]
        [raw] = row["raw"]
        assert b'{"n": 99}' in base64.b64decode(raw)
        assert "jsno" in row["refused"]
        assert row["others"] == [{"n": "3", "day": "wed"}, "plain"]
        assert row["nothing"] == {}


class TestElasticsearch:
    @pytest.mark.parametrize("mode", ["snapshot", "range"])
    def test_documents_leaving_the_window_while_jobs_wait(
        self, runs: Runs, es: Elasticsearch, index: str, mode: str
    ):
        """``now`` moved on between the plan and the jobs: documents were lost or repeated."""
        now = int(time.time() * 1000)
        docs = [{"id": i, "at": now - i} for i in range(20)]
        _fill(es, index, {"at": {"type": "date"}, "id": {"type": "integer"}}, docs)
        recent = {"query": {"range": {"at": {"gte": "now-20s"}}}}

        stats = runs.finish(
            "e2e_fault_elastic", index=index, field="at", mode=mode, more=recent, wait=21
        )

        assert (stats["state"], stats["total_jobs"]) == ("completed", 4), stats
        assert sorted(runs.rows()) == list(range(20))

    @pytest.mark.parametrize(
        "query",
        [
            {"range": {"at": {"gte": "now-1h", "lt": "2200", "format": "yyyy"}}},
            {"range": {"at": {"gte": "now-1h", "lt": 7258118400000}}},
            {"query_string": {"query": "at:[now-1h TO *]"}},
        ],
        ids=["a format", "a number beside now", "a query string"],
    )
    def test_now_beside_other_ways_to_write_a_date(
        self, runs: Runs, es: Elasticsearch, index: str, query: Dict[str, Any]
    ):
        now = int(time.time() * 1000)
        docs = [{"id": i, "at": now - i * 600_000} for i in range(12)]  # 2 hours
        _fill(es, index, {"at": {"type": "date"}}, docs)
        stats = runs.finish("e2e_fault_elastic", index=index, field="at", more={"query": query})
        assert stats["state"] == "completed", stats
        assert sorted(runs.rows()) == list(range(6))

    @pytest.mark.parametrize(
        "login", [{"auth": ["app", "secret"]}, {"api_key": ["id", "key"]}], ids=["user", "key"]
    )
    def test_credentials_in_two_parts_reach_the_jobs(
        self, runs: Runs, es: Elasticsearch, index: str, login: Dict[str, Any]
    ):
        """They are a list once the job's message was JSON, which the client refuses."""
        _fill(es, index, {"n": {"type": "integer"}}, [{"id": i, "n": i} for i in range(8)])
        stats = runs.finish("e2e_fault_elastic", index=index, login=login)
        assert stats["state"] == "completed", stats
        assert sorted(runs.rows()) == list(range(8))

    @pytest.mark.parametrize(
        "field, why",
        [("gone", "the sort field 'gone' is not mapped"), ("name", "Fielddata is disabled")],
    )
    def test_a_field_nothing_can_be_sorted_by_is_refused(
        self, runs: Runs, es: Elasticsearch, index: str, field: str, why: str
    ):
        _fill(es, index, {"name": {"type": "text"}}, [{"id": i, "name": "a"} for i in range(8)])
        stats = runs.finish("e2e_fault_elastic", index=index, field=field)
        assert stats["state"] == "failed" and why in stats["error_message"], stats

    @pytest.mark.parametrize(
        "mapping, value",
        [
            ({"type": "float"}, lambda i: 1 + i / 7),
            ({"type": "integer"}, lambda i: 2**31 - 20 + i),
            ({"type": "date_nanos"}, lambda i: f"2026-01-01T00:00:00.{i:09d}Z"),
            ({"type": "boolean"}, lambda i: i % 2 == 0),
        ],
        ids=["float", "largest integers", "date_nanos", "boolean"],
    )
    def test_a_range_over_any_type_reads_each_document_once(
        self, runs: Runs, es: Elasticsearch, index: str, mapping: Dict[str, Any], value: Any
    ):
        _fill(es, index, {"n": mapping}, [{"id": i, "n": value(i)} for i in range(20)])
        stats = runs.finish("e2e_fault_elastic", index=index)
        assert stats["state"] == "completed", stats
        assert sorted(runs.rows()) == list(range(20))

    def test_a_field_made_by_the_query(self, runs: Runs, es: Elasticsearch, index: str):
        _fill(es, index, {"id": {"type": "integer"}}, [{"id": i} for i in range(20)])
        script = {"source": "emit(doc['id'].value * 3)"}
        more = {"runtime_mappings": {"made": {"type": "long", "script": script}}}
        stats = runs.finish("e2e_fault_elastic", index=index, field="made", more=more)
        assert (stats["state"], stats["total_jobs"]) == ("completed", 4), stats
        assert sorted(runs.rows()) == list(range(20))

    def test_a_least_score_counts_what_the_jobs_read(
        self, runs: Runs, es: Elasticsearch, index: str
    ):
        docs = [{"id": i, "n": i, "kind": "a" if i < 12 else "b"} for i in range(20)]
        _fill(es, index, {"n": {"type": "integer"}, "kind": {"type": "keyword"}}, docs)
        scored = {
            "bool": {
                "must": {"match_all": {}},
                "should": {"constant_score": {"filter": {"term": {"kind": "a"}}, "boost": 5}},
            }
        }
        more = {"query": scored, "min_score": 4}
        stats = runs.finish("e2e_fault_elastic", index=index, more=more)
        assert (stats["state"], stats["total_jobs"]) == ("completed", 3), stats
        assert sorted(runs.rows()) == list(range(12))

    def test_indices_that_keep_dates_differently(self, runs: Runs, es: Elasticsearch, index: str):
        def at(i: int) -> str:
            return f"2026-01-01T00:00:{i:02d}Z"

        for part, kind in enumerate(("date", "date_nanos")):
            docs = [{"id": i, "n": at(i)} for i in range(part, 20, 2)]
            _fill(es, f"{index}-{part}", {"n": {"type": kind}}, docs)
        stats = runs.finish("e2e_fault_elastic", index=f"{index}*")
        assert stats["state"] == "completed", stats
        assert sorted(runs.rows()) == list(range(20))

    @pytest.mark.parametrize(
        "n, more, why",
        [
            ([1, 50], {}, "'n' holds more than one value in some documents"),
            (0, {"search_after": [3]}, 'cannot start at base_query["search_after"]'),
        ],
        ids=["arrays", "a cursor of its own"],
    )
    def test_what_a_range_cannot_split_is_refused(
        self, runs: Runs, es: Elasticsearch, index: str, n: Any, more: Dict[str, Any], why: str
    ):
        docs = [{"id": 0, "n": n}, *({"id": i, "n": i} for i in range(1, 20))]
        _fill(es, index, {"n": {"type": "integer"}}, docs)
        stats = runs.finish("e2e_fault_elastic", index=index, more=more)
        assert stats["state"] == "failed" and why in stats["error_message"], stats
        assert runs.rows() == []

    def test_an_edge_that_fits_one_index_only_is_refused(
        self, runs: Runs, es: Elasticsearch, index: str
    ):
        for part, kind in enumerate(("integer", "long")):
            docs = [{"id": i, "n": i + part * 2**40} for i in range(10)]
            _fill(es, f"{index}-{part}", {"n": {"type": kind}}, docs)
        stats = runs.finish("e2e_fault_elastic", index=f"{index}*")
        assert stats["state"] == "failed", stats
        assert "mapped as integer and long" in stats["error_message"], stats


class TestStepsAndChildRuns:
    def test_a_retried_step_starts_from_the_records_it_got(self, runs: Runs):
        records = [{"id": i, "amount": i, "each": i, "in_order": i} for i in range(1, 4)]
        stats = runs.finish("e2e_fault_steps", how="retry", records=records)
        assert stats["state"] == "completed", stats
        assert runs.rows() == [
            {"id": i, "amount": 2 * i, "each": 2 * i, "in_order": 2 * i} for i in range(1, 4)
        ]

    def test_a_retried_step_whose_records_hold_what_cannot_be_copied(self, runs: Runs):
        records = [{"id": i, "amount": i} for i in range(1, 4)]
        stats = runs.finish("e2e_fault_steps", how="hold", records=records)
        assert stats["state"] == "completed", stats
        assert runs.rows() == [
            {"id": i, "amount": 2 * i, "clients": 1, "whole": True} for i in range(1, 4)
        ]

    def test_a_child_gets_the_records_as_they_were_asked_with(self, runs: Runs):
        stats = runs.finish("e2e_fault_steps", how="call", records=[{"id": 1, "amount": 5}])
        assert runs.rows() == [{"id": 1, "amount": "masked"}]
        assert runs.child_rows(stats["execution_id"]) == [{"id": 1, "amount": 5}]

    def test_a_number_json_lacks_is_refused_before_anything_is_sent(self, runs: Runs):
        """It was sent three times, then the job failed as "Worker lost"."""
        stats = runs.finish("e2e_fault_steps", how="nan", records=[{"id": 1, "amount": 5}])
        assert stats["state"] == "failed", stats
        [job] = runs.jobs(stats["execution_id"])
        assert "finite" in job["error_message"] and job["attempts"] == 1, job
        assert runs.rows() == []

    def test_a_parked_job_asks_for_its_child_with_every_record(self, runs: Runs):
        """60 records a minute, 10 a delivery: the last slice of 25 holds one already sent."""
        first = runs.finish("e2e_fault_parked", how="alone", records=[{"id": 24}])
        assert first["state"] == "completed", first
        records = [{"id": i} for i in range(25)]
        stats = runs.finish("e2e_fault_parked", rate=60, how="child", records=records)
        assert stats["state"] == "completed", stats
        [job] = runs.jobs(stats["execution_id"])
        assert job["stats"]["record_rate_parks"] == 2, job["stats"]
        assert job["stats"]["records_deduplicated"] == 1, job["stats"]
        got = {row["id"] for row in runs.child_rows(stats["execution_id"])}
        assert got >= set(range(24)), sorted(got)

    def test_a_job_whose_success_is_refused_fails_and_is_not_sent_again(self, runs: Runs):
        with _refusing_success(runs.run):
            stats = runs.finish("e2e_fault_steps", how="call", records=[{"id": 1, "amount": 5}])
        assert stats["state"] == "failed", stats
        [job] = runs.jobs(stats["execution_id"])
        assert "its outcome could not be saved" in job["error_message"], job
        assert len(runs.received("dest")) == 1
        assert stats["child_pipelines"]["runs"] == []


def _refusing_success(run: str) -> ContextManager[None]:
    """PostgreSQL refuses to mark a job of ``run`` completed, as it does a value it cannot
    hold. (No value a pipeline can write is known to get that far any more.)"""
    of_run = (
        "EXISTS (SELECT 1 FROM executions e WHERE e.execution_id = NEW.execution_id "
        f"AND e.runtime_params->>'run' = '{run}')"
    )
    return _refusing("UPDATE ON jobs", f"NEW.state = 'completed' AND {of_run}")


def _refusing_runs(run: str) -> ContextManager[None]:
    return _refusing("INSERT ON executions", f"NEW.runtime_params->>'run' = '{run}'")


@contextmanager
def _refusing(write: str, when: str) -> Iterator[None]:
    name = f"e2e_refuse_{uuid.uuid4().hex[:8]}"
    engine = create_engine(DATABASE_URL, isolation_level="AUTOCOMMIT")
    with engine.connect() as db:
        db.execute(
            text(
                f"CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
                f"IF {when} THEN "
                "RAISE EXCEPTION 'refused by the test'; END IF; RETURN NEW; END $$"
            )
        )
        db.execute(
            text(f"CREATE TRIGGER {name} BEFORE {write} FOR EACH ROW " f"EXECUTE FUNCTION {name}()")
        )
        try:
            yield
        finally:
            db.execute(text(f"DROP FUNCTION {name}() CASCADE"))
    engine.dispose()


def _params_of(execution_id: str) -> Dict[str, Any]:
    """The run's params as they were saved."""
    engine = create_engine(DATABASE_URL)
    with engine.connect() as db:
        query = text("SELECT runtime_params FROM executions WHERE execution_id = :id")
        found = db.execute(query, {"id": execution_id}).scalar_one()
    engine.dispose()
    return dict(found)


class TestWhatIsShown:
    def test_a_parameter_left_out_of_a_run_route_stays_out(self, runs: Runs):
        """It went on as null, over the default the pipeline's code gives it."""
        url = f"{API_URL}/pipelines/e2e_fault_destinations/run"
        answer = httpx.post(url, params={"run": runs.run, "how": "query"}, timeout=30)
        assert answer.status_code in (200, 202), answer.text
        execution_id = answer.json()["execution_id"]
        assert runs.wait(execution_id)["state"] == "completed"
        params = _params_of(execution_id)
        assert "top" not in params, params

    def test_a_run_route_with_a_body_passes_on_what_is_in_it(self, runs: Runs):
        url = f"{API_URL}/pipelines/e2e_fault_child/run"
        asked = {"params": {"run": runs.run}, "timeout": 30}
        answer = httpx.post(url, json={"records": [{"id": 1}]}, **asked)
        assert answer.status_code in (200, 202), answer.text
        assert runs.wait(answer.json()["execution_id"])["state"] == "completed"
        assert runs.rows("child") == [{"id": 1}]
        refused = httpx.post(url, json={"records": []}, **asked)
        assert refused.status_code in (400, 422) and "records" in refused.text, refused.text

    def test_an_error_quoting_a_database_url_hides_its_password(self, runs: Runs):
        note = "postgresql://app:p/a?s#s@db:5432/x"
        stats = runs.finish("e2e_fault_retried", note=note, records=[{"id": 1}])
        [job] = runs.jobs(stats["execution_id"])
        assert "postgresql://app:***@db:5432/x" in job["error_message"], job

    def test_a_run_postgres_refuses_does_not_quote_its_parameters(self, runs: Runs):
        hidden = f"hidden-{runs.run}"
        with _refusing_runs(runs.run):
            sent = {"run": runs.run, "note": hidden}
            answer = runs.manager.post(
                "/run", json={"pipeline_name": "e2e_fault_destinations", "runtime_params": sent}
            )
        assert answer.status_code == 500, answer.text
        assert "refused by the test" in answer.text and hidden not in answer.text, answer.text

    def test_a_password_with_a_slash_or_a_question_mark_is_masked(self, runs: Runs):
        url = "postgresql://app:p/a?s#s@db:5432/x"
        stats = runs.finish("e2e_fault_destinations", how="query", note=url)
        shown = runs.manager.get(f"/executions/{stats['execution_id']}/jobs").text
        assert "p/a?s#s" not in shown
        assert "postgresql://app:***@db:5432/x" in shown

    def test_a_requests_span_hides_a_credential(self, runs: Runs):
        """A run route's parameters are in its query, a token among them."""
        secret = f"hidden-{runs.run}"
        httpx.get(f"{MANAGER_URL}/executions", params={"api_token": secret}, timeout=30)
        trace_id = uuid.uuid4().hex
        # Named by the caller, so that the span can be found (and is kept).
        httpx.get(
            f"{MANAGER_URL}/executions",
            params={"api_token": secret},
            headers={"traceparent": f"00-{trace_id}-00f067aa0ba902b7-01"},
            timeout=30,
        )
        deadline = time.time() + 45
        spans: List[Any] = []
        while not spans and time.time() < deadline:
            time.sleep(0.5)
            found = httpx.get(
                f"{MOCK_URL}/v1/traces/received", params={"trace_id": trace_id}, timeout=10
            )
            spans = found.json()["spans"]
        assert spans, "the request was not traced"
        assert secret not in str(spans)
        assert any("/executions" in str(s["attributes"]) for s in spans), spans


def test_a_failed_job_is_retried_while_the_run_goes_on(runs: Runs):
    """/retry-failed on a run still going: the job was marked sent though nothing sent it."""
    stats = runs.retry_while_running()
    # Each ran, the retried one again: a retry starts the count anew.
    assert stats["state"] == "failed", stats
    jobs = runs.jobs(stats["execution_id"])
    assert [(job["state"], job["attempts"]) for job in jobs] == [("failed", 1)] * 4


def test_a_failed_job_is_retried_after_the_run(runs: Runs):
    with _refusing_success(runs.run):
        stats = runs.finish("e2e_fault_steps", how="call", records=[{"id": 1, "amount": 5}])
    execution_id = stats["execution_id"]
    # Kept until ClickHouse has the failure: forced, this test is not about that.
    answer = runs.manager.post(
        f"/executions/{execution_id}/retry-failed",
        params={"force": "true", "error_contains": "refused by the test"},
    )
    assert answer.status_code == 200, answer.text
    assert runs.wait(execution_id)["state"] == "completed"
    assert len(runs.received("dest")) == 2


def test_a_job_whose_success_was_refused_sends_nothing_when_retried(runs: Runs):
    """With enable_duplicate_records = False its records count as sent, for they were."""
    with _refusing_success(runs.run):
        stats = runs.finish("e2e_fault_parked", records=[{"id": 1}, {"id": 2}])
    assert stats["state"] == "failed", stats
    answer = runs.manager.post(
        f"/executions/{stats['execution_id']}/retry-failed", params={"force": "true"}
    )
    assert answer.status_code == 200, answer.text
    assert runs.wait(stats["execution_id"])["state"] == "completed"
    assert [len(runs.received(name)) for name in ("1", "2")] == [1, 1]


@pytest.mark.parametrize("typed", ["%", "_", "sent its re_ords"])
def test_the_text_of_an_error_is_no_pattern(runs: Runs, typed: str):
    """``%`` retried every failed job."""
    with _refusing_success(runs.run):
        stats = runs.finish("e2e_fault_steps", how="call", records=[{"id": 1, "amount": 5}])
    answer = runs.manager.post(
        f"/executions/{stats['execution_id']}/retry-failed",
        params={"force": "true", "error_contains": typed},
    )
    assert answer.status_code == 404 or answer.json()["requeued"] == 0, answer.text
    assert runs.manager.get(f"/executions/{stats['execution_id']}/stats").json()["state"] == (
        "failed"
    )


# ----- a database made by an old version --------------------------------------------------------


@pytest.fixture
def old_database() -> Iterator[str]:
    """A database as 1.0.33 left it: schedules keyed by pipeline, no ``plan_complete``."""
    name = f"e2e_old_{uuid.uuid4().hex[:8]}"
    server = create_engine(DATABASE_URL, isolation_level="AUTOCOMMIT")
    with server.connect() as db:
        db.execute(text(f"CREATE DATABASE {name}"))
    url = make_url(DATABASE_URL).set(database=name).render_as_string(hide_password=False)
    yield url
    with server.connect() as db:
        db.execute(text(f"DROP DATABASE {name} WITH (FORCE)"))
    server.dispose()


def _init_db(url: str) -> str:
    """Start the manager's schema step on ``url``, as a new version's manager does."""
    code = (
        "from reflowfy.observability.logging import setup_logging; setup_logging('manager');"
        "from reflowfy.reflow_manager.database import init_db; init_db(max_retries=1)"
    )
    env = {**os.environ, "DATABASE_URL": url, "LOG_DESTINATION": "stdout"}
    if rcfile := os.environ.get("E2E_CLI_COVERAGE_RCFILE"):
        env["COVERAGE_PROCESS_START"] = rcfile
    done = subprocess.run(
        [sys.executable, "-c", code], env=env, capture_output=True, text=True, timeout=60
    )
    assert done.returncode == 0, done.stderr
    return done.stdout + done.stderr


def test_a_database_of_an_old_version_is_brought_up_to_date(old_database: str):
    _init_db(old_database)  # all of today's tables, then back to how they were
    engine = create_engine(old_database)
    with Session(engine) as db:
        for execution_id in ("whole", "cut-short"):
            run = Execution(execution_id=execution_id, pipeline_name="p", state="running")
            run.total_jobs = 1
            db.add(run)
        db.flush()
        db.add(
            Job(job_id="j", execution_id="whole", batch_number=1, state="pending", job_payload={})
        )
        db.commit()
    with engine.begin() as db:
        db.execute(text("DROP TABLE pipeline_schedules"))
        db.execute(text("CREATE TABLE pipeline_schedules (pipeline_name varchar PRIMARY KEY)"))
        db.execute(text("ALTER TABLE executions DROP COLUMN plan_complete"))

    said = _init_db(old_database)
    replaced = "Replaced the pipeline_schedules table of an older version"
    assert replaced in said, said
    said = _init_db(old_database)  # and left alone from then on
    assert replaced not in said, said
    columns = {c["name"] for c in inspect(engine).get_columns("pipeline_schedules")}
    assert "schedule_name" in columns
    with engine.connect() as db:
        rows = db.execute(text("SELECT execution_id, plan_complete FROM executions"))
        # A run in flight was failed at the upgrade, and its remaining jobs cancelled.
        assert {row[0]: row[1] for row in rows} == {"whole": True, "cut-short": False}
    engine.dispose()
