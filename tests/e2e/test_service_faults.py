"""E2E: the medium and low faults of the 2026-12-23 bug hunt in the services, the sources and
the destinations. Pipelines: ``test_pipelines/service_faults_pipelines.py``."""

import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterator, List

import httpx
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from reflowfy.store.models import Execution, Job
from tests.e2e.clickhouse_history import DATABASE, query, wait_until_copied
from tests.e2e.polling import POLL_INTERVAL
from tests.e2e.silent_faults import Runs
from tests.e2e.test_history_housekeeping import _restart_manager

MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
API_URL = os.getenv("E2E_API_URL", "http://localhost:8003")
MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
ES_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9201")
DATABASE_URL = os.getenv(
    "E2E_DATABASE_URL", "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)


@pytest.fixture
def runs() -> Iterator[Runs]:
    made = Runs(MANAGER_URL, MOCK_URL, f"service-{uuid.uuid4().hex[:8]}")
    yield made
    made.manager.close()


def _eventually(read: Callable[[], Any], timeout: float = 45) -> Any:
    """The first answer of ``read`` that is not empty (the last one otherwise)."""
    deadline = time.time() + timeout
    while not (found := read()) and time.time() < deadline:
        time.sleep(POLL_INTERVAL)
    return found


def _failed(runs: Runs, pipeline: str, **params: Any) -> Dict[str, Any]:
    """The one failed job of a run."""
    stats = runs.finish(pipeline, **params)
    assert stats["state"] == "failed", stats
    [job] = runs.jobs(stats["execution_id"])
    return job


class TestDestinations:
    def test_values_are_written_as_text_of_a_url(self, runs: Runs):
        """``True`` and ``None`` went out as Python writes them."""
        records: List[Any] = [
            {"id": "a", "ok": True, "gone": None, "query": {"page": 2}},
            {"id": "b", "ok": 5, "gone": "x", "query": None},
        ]
        stats = runs.finish("e2e_service_send", how="text", records=records)
        assert stats["state"] == "completed", runs.jobs(stats["execution_id"])
        [first], [second] = runs.received("a"), runs.received("b")
        shared = {"v": "true", "whole": "true", "partial": "is-true", "none": "n-"}
        assert (first["query"], first["tenant"]) == ({**shared, "page": "2"}, "true")
        assert second["query"] == {"v": "5", "whole": "5", "partial": "is-5", "none": "n-x"}

    def test_a_dict_has_no_text(self, runs: Runs):
        records = [{"id": "a", "ok": {"hidden": 1}, "gone": None, "query": None}]
        job = _failed(runs, "e2e_service_send", how="text", records=records)
        assert "is a dict" in job["error_message"] and "hidden" not in job["error_message"], job
        assert runs.received("a") == []

    def test_a_header_http_cannot_carry_stops_the_job_before_its_first_request(self, runs: Runs):
        records = [{"id": i, "ok": 1, "tenant": t} for i, t in enumerate(("fine", "a\nb"))]
        job = _failed(runs, "e2e_service_send", how="header", records=records)
        assert "record 2 of 2 holds a line break" in job["error_message"], job
        assert runs.received("0") == []

    def test_a_header_name_http_refuses_stops_the_job_before_its_first_request(self, runs: Runs):
        records = [{"id": i, "ok": 1, "tenant": t} for i, t in enumerate(("X-Fine", "X-a\nb"))]
        job = _failed(runs, "e2e_service_send", how="header_name", records=records)
        assert "a header name on record 2 of 2" in job["error_message"], job
        assert runs.received("0") == []

    def test_a_header_that_is_not_text_is_refused(self, runs: Runs):
        job = _failed(runs, "e2e_service_send", how="job_header", records=[{"id": 1}])
        assert "header 'X-Retry' must map str to str, got int" in job["error_message"], job

    def test_a_redirect_is_not_retried(self, runs: Runs):
        """It was sent three times, and the error said nothing of an address."""
        record = {"id": "a", "ok": 1, "status": 302, "delay": 0}
        job = _failed(runs, "e2e_service_send", how="failing", records=[record])
        assert "the URL redirects" in job["error_message"], job
        assert len(runs.received("a")) == 1

    def test_after_a_failure_a_request_on_the_wire_is_not_tried_again(self, runs: Runs):
        records = [
            {"id": "wrong", "ok": 1, "status": 404, "delay": 0},
            {"id": "slow", "ok": 1, "status": 503, "delay": 0.5},
        ]
        job = _failed(runs, "e2e_service_send", how="failing", records=records)
        assert "404" in job["error_message"], job
        time.sleep(1)
        assert len(runs.received("slow")) <= 1

    def test_the_credential_replaces_the_header_written_in_another_case(self, runs: Runs):
        assert runs.finish("e2e_service_send", how="login", records=[{"id": 1}])["state"] == (
            "completed"
        )
        assert runs.received("dest")[0]["auth"] == ["Bearer new"]

    def test_half_a_kafka_login_is_refused(self, runs: Runs):
        """It connected without one."""
        job = _failed(runs, "e2e_service_send", how="half_login", records=[{"id": 1}])
        assert "SASL user name for Kafka is set but the password is empty" in job["error_message"]

    def test_a_destination_that_is_down_has_an_error_type_of_its_own(self, runs: Runs):
        job = _failed(runs, "e2e_service_send", how="unhealthy", records=[{"id": 1}])
        assert job["stats"]["error_type"] == "DestinationUnhealthy", job
        assert job["stats"]["records_output"] == 0, job["stats"]
        assert runs.received("dest") == []


class TestSteps:
    @pytest.mark.parametrize(
        ("how", "said"),
        [
            ("own_timeout", "the lookup did not connect"),
            ("slow", "timed out after 0.2s"),
            ("exit", "a sync step's own"),
            ("async_exit", "an async step's own"),
        ],
    )
    def test_a_steps_own_error_is_what_the_job_says(self, runs: Runs, how: str, said: str):
        """Its own timeout was reported as the step's; a GeneratorExit hung the job."""
        job = _failed(runs, "e2e_service_steps", how=how, records=[{"id": 1}])
        assert said in job["error_message"], job

    def test_a_missing_key_is_named_a_lookups_and_a_records(self, runs: Runs):
        records = [{"id": 1, "amount": 1}, {"id": 2}]
        lookup = _failed(runs, "e2e_service_steps", how="lookup", records=records)
        field = _failed(runs, "e2e_service_steps", how="field", records=records)
        assert lookup["error_message"].endswith("KeyError: 'eur'"), lookup
        assert field["error_message"].endswith("KeyError: 'amount'"), field

    @pytest.mark.parametrize("how", ["skips", "async_skips"])
    def test_the_skips_before_a_drop_are_counted(self, runs: Runs, how: str):
        stats = runs.finish("e2e_service_steps", how=how, records=[{"id": 1}, {"id": 2}])
        [job] = runs.jobs(stats["execution_id"])
        assert job["stats"]["skip_reason"] == "the rest is old"
        assert job["stats"]["record_skip_reasons"] == {"not wanted": 1}, job["stats"]

    def test_a_job_that_succeeds_on_its_retry_shows_no_error(self, runs: Runs):
        stats = runs.finish("e2e_service_steps", how="retried", records=[{"id": 1}])
        [job] = runs.jobs(stats["execution_id"])
        assert (job["state"], job["error_message"]) == ("completed", None), job
        assert job["stats"]["error_history"], job["stats"]

    def test_a_line_with_odd_extras_reaches_elasticsearch(self, runs: Runs):
        """A line that made ``error`` a text field cost every later error of the day."""
        assert runs.finish("e2e_service_steps", how="logs", records=[{"id": 1}])["state"] == (
            "completed"
        )

        def lines() -> List[Any]:
            httpx.post(f"{ES_URL}/reflowfy-logs-*/_refresh", timeout=10)
            asked = {"query": {"match_phrase": {"message": runs.run}}}
            found = httpx.post(f"{ES_URL}/reflowfy-logs-*/_search", json=asked, timeout=10)
            hits = [h["_source"] for h in found.json().get("hits", {}).get("hits", [])]
            return hits if len(hits) >= 2 else []

        told = {str(line["message"]).split()[-1]: line for line in _eventually(lines)}
        assert told["named"]["labels.error"] == "text", told
        assert told["named"]["labels.host"] == "text"
        assert told["odd"]["odd"]["1"] == "nan", told


class TestSources:
    def test_sql_text_is_sent_as_it_is_written(self, runs: Runs):
        """A colon in a literal was read as a parameter, a closing comment broke planning."""
        stats = runs.finish("e2e_service_sources", kind="sql", total_rows=3)
        assert stats["state"] == "completed", runs.jobs(stats["execution_id"])
        assert stats["total_jobs"] == 2
        rows = sorted(runs.rows(), key=lambda row: row["n"])
        assert rows == [{"n": n, "a:b": '{"a":true}; -- it\'s', "twice": 2} for n in (1, 2, 3)]

    def test_a_value_of_params_is_bound_in_a_literal_too(self, runs: Runs):
        stats = runs.finish("e2e_service_sources", kind="interval")
        assert stats["state"] == "completed", runs.jobs(stats["execution_id"])
        assert runs.rows() == [{"day": "2026-01-06 00:00:00", "v": "a::n :no", "w": "c:d"}]

    def test_an_empty_answer_is_a_record(self, runs: Runs):
        """``{}``, ``[]``, ``0`` and ``null`` were taken for "not found"."""
        stats = runs.finish("e2e_service_sources", kind="api")
        assert stats["state"] == "completed", runs.jobs(stats["execution_id"])
        assert len(runs.rows()) == 4, runs.rows()

    def test_an_id_the_api_does_not_know_is_no_record(self, runs: Runs):
        stats = runs.finish("e2e_service_sources", kind="gone")
        assert stats["state"] == "completed", runs.jobs(stats["execution_id"])
        assert runs.rows() == [{"status": 200, "rows": [{"asked": None}]}]

    def test_an_answer_that_is_not_json_is_named_not_quoted(self, runs: Runs):
        job = _failed(runs, "e2e_service_sources", kind="not_json")
        assert "not JSON" in job["error_message"], job
        assert "id 7" in job["error_message"] and "hidden" not in job["error_message"], job

    @pytest.mark.parametrize(
        ("kind", "said"),
        [
            ("no_batch", "batch_size"),
            ("elastic", "Connection"),
            ("quoted", "inside the string literal 'a:b "),
        ],
    )
    def test_what_cannot_be_planned_fails_the_run(self, runs: Runs, kind: str, said: str):
        stats = runs.finish("e2e_service_sources", kind=kind)
        assert stats["state"] == "failed" and said in str(stats["error_message"]), stats

    def test_a_look_up_nobody_answers_says_so(self, runs: Runs):
        stats = runs.finish("e2e_service_sources", kind="lookup")
        assert stats["state"] == "completed", runs.jobs(stats["execution_id"])
        [read] = runs.rows()
        assert len(read["said"]) == 2, read
        assert all(said.startswith("SourceError: ") for said in read["said"]), read

    def test_an_enum_and_a_set_of_a_source_are_their_values(self, runs: Runs):
        """An enum was sent as the insides of its class, a set as the text of one."""
        assert runs.finish("e2e_service_sources", kind="closed")["state"] == "completed"
        assert runs.rows() == [{"id": 1, "colour": "red", "tags": ["a", "b", "c"]}]

    def test_a_setting_json_cannot_hold_is_refused_every_time(self, runs: Runs):
        """Only the first source of a class was checked."""
        assert runs.finish("e2e_service_sources", kind="closed")["state"] == "completed"
        stats = runs.finish("e2e_service_sources", kind="open")
        assert stats["state"] == "failed" and "JSON" in str(stats["error_message"]), stats

    def test_a_csv_row_longer_than_its_header(self, runs: Runs):
        stats = runs.finish("e2e_service_sources", kind="s3")
        assert stats["state"] == "completed", runs.jobs(stats["execution_id"])
        [read] = runs.rows()
        assert read["rows"][0] == {"n": "3", "day": "wed", "_extra": ["more", "and more"]}
        assert read["rows"][1] == {"n": "4", "day": "thu"}
        assert read["rows"][2] == {"n": "5", "_extra": "own", "__extra": ["more"]}
        assert read["planned"] == "SourceError"


class TestParameters:
    def test_a_parameter_of_two_types_and_a_list_grown_per_job(self, runs: Runs):
        sent = {"amount": 5, "code": 7, "tags": ["all"]}
        stats = runs.finish("e2e_service_params", records=[{"id": 1}, {"id": 2}], **sent)
        assert stats["state"] == "completed", runs.jobs(stats["execution_id"])
        rows = sorted(runs.rows(), key=str)
        assert [row["tags"] for row in rows] == [["all", "1"], ["all", "2"]]
        assert [(row["amount"], row["code"]) for row in rows] == [(5, 7)] * 2
        assert rows[0]["default_key"] is True  # hidden from the routes, given to the hooks

    def test_a_yes_is_neither_text_nor_a_number(self, runs: Runs):
        sent = {"run": runs.run, "records": [{"id": 1}], "code": True}
        answer = runs.manager.post(
            "/run", json={"pipeline_name": "e2e_service_params", "runtime_params": sent}
        )
        assert answer.status_code in (400, 422) and "code" in answer.text, answer.text

    def test_a_default_that_is_a_credential_is_shown_nowhere(self, runs: Runs):
        listed = httpx.get(f"{API_URL}/pipelines", timeout=60)
        schema = httpx.get(f"{API_URL}/openapi.json", timeout=60)
        assert "e2e_service_params" in listed.text and "e2e_service_params" in schema.text
        assert "e2e-hidden-default" not in listed.text + schema.text
        [parameters] = [
            pipeline["parameters"]
            for pipeline in listed.json()["pipelines"]
            if pipeline["name"] == "e2e_service_params"
        ]
        shown = {p["name"]: p.get("default") for p in parameters}
        # The console would run it with a flag that is on, had it got the mask.
        assert (shown["api_key"], shown["refresh_token"]) == ("***", False), shown


class TestRuns:
    @pytest.mark.parametrize("execution_id", ["a/b", "x" * 300])
    def test_an_id_no_route_can_hold_is_refused(self, runs: Runs, execution_id: str):
        body = {"pipeline_name": "e2e_service_sources", "execution_id": execution_id}
        assert runs.manager.post("/run", json=body).status_code == 422

    def test_an_id_with_a_hash_is_found_through_the_api(self, runs: Runs):
        execution_id = f"{runs.run}#1"
        body = {
            "pipeline_name": "e2e_service_sources",
            "execution_id": execution_id,
            "runtime_params": {"run": runs.run, "kind": "closed"},
        }
        assert runs.manager.post("/run", json=body).status_code == 202
        found = httpx.get(f"{API_URL}/executions/{runs.run}%231/status", timeout=30)
        assert found.status_code == 200, found.text
        assert found.json()["execution_id"] == execution_id

    def test_an_address_with_a_credential_and_a_line_break_is_answered(self, runs: Runs):
        """The access log masks the one and keeps the other as it was sent."""
        for base in (MANAGER_URL, API_URL):
            answer = httpx.get(f"{base}/health?flag&token=hidden&next=a%0Ab", timeout=30)
            assert answer.status_code == 200, answer.text

    def test_a_pipelines_statistics_list_its_runs(self, runs: Runs):
        """Its running runs showed no job done until they ended."""
        execution_id = runs.finish("e2e_service_sources", kind="closed")["execution_id"]
        answer = httpx.get(f"{API_URL}/stats/pipelines/e2e_service_sources", timeout=30)
        assert answer.status_code == 200, answer.text
        found = {run["execution_id"]: run for run in answer.json()["recent_executions"]}
        assert found[execution_id]["jobs_completed"] == 1, found

    def test_a_number_postgres_cannot_hold_is_the_callers_to_correct(self, runs: Runs):
        body = '{"pipeline_name": "e2e_service_sources", "runtime_params": {"n": NaN}}'
        answer = runs.manager.post(
            "/run", content=body, headers={"Content-Type": "application/json"}
        )
        assert answer.status_code == 422, answer.text
        assert "INSERT" not in answer.text, answer.text

    def test_a_cancel_and_a_job_that_finishes_do_not_wait_for_each_other(self, runs: Runs):
        """A worker writes its job, then the run's counts. The cancel held the run while it
        changed the jobs: PostgreSQL ended one of the two, and the rest of a cancelled run's
        jobs were sent."""
        engine = create_engine(DATABASE_URL)
        run = {"run": runs.run}
        with Session(engine) as db:
            db.add(
                Execution(
                    execution_id=runs.run,
                    pipeline_name="e2e_service_steps",
                    state="paused",
                    plan_complete=True,
                    total_jobs=3,
                )
            )
            db.flush()
            for n in (1, 2, 3):
                job_id = f"{runs.run}-{n}"
                db.add(
                    Job(job_id=job_id, execution_id=runs.run, state="dispatched", job_payload={})
                )
            db.commit()
        with ThreadPoolExecutor(1) as pool, engine.connect() as worker:
            worker.execute(
                text("UPDATE jobs SET state = 'completed' WHERE job_id = :run || '-2'"), run
            )
            cancel = pool.submit(runs.manager.post, f"/executions/{runs.run}/cancel")
            waits = text(
                "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' "
                "AND query LIKE 'UPDATE jobs SET%'"
            )
            with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as watch:
                assert _eventually(lambda: watch.execute(waits).scalar())
            worker.execute(
                text("UPDATE executions SET records_in = 1 WHERE execution_id = :run"), run
            )
            worker.commit()
            answer = cancel.result(60)
        engine.dispose()
        assert answer.status_code == 200, answer.text
        states = sorted(job["state"] for job in runs.jobs(runs.run))
        assert states == ["cancelled", "cancelled", "completed"]

    def test_a_schedule_named_with_a_slash(self, runs: Runs):
        """Its runs could not be opened, nor the schedule paused."""

        def fired() -> Any:
            answer = runs.manager.get("/schedules/e2e_service_schedule").json()
            found = (answer.get("schedules") or [{}])[0]
            return found if found.get("last_execution_state") == "completed" else None

        schedule = _eventually(fired, timeout=150)
        assert schedule, "the schedule did not fire"
        execution_id = schedule["last_execution_id"]
        assert execution_id.startswith("sched-nightly-eu-west-"), execution_id
        assert runs.manager.get(f"/executions/{execution_id}/stats").status_code == 200
        assert schedule["last_execution_jobs_completed"] == 1, schedule
        path = "/schedules/e2e_service_schedule/nightly%2Feu%20%26%20west"
        for base in (MANAGER_URL, API_URL):
            for action in ("pause", "resume"):
                answer = httpx.post(f"{base}{path}/{action}", timeout=30)
                assert (answer.status_code, len(answer.json()["changed"])) == (200, 1), answer.text


@pytest.mark.serial
def test_a_schedule_follows_the_code_and_stays_paused_when_the_manager_starts(runs: Runs):
    """The rows are left as an older version declared them. Restarts the manager: serial."""
    pipeline = "e2e_scheduled_slow_test"
    path = f"/schedules/{pipeline}"
    [before] = runs.manager.get(path).json()["schedules"]
    assert runs.manager.post(f"{path}/pause").status_code == 200
    try:
        older = (
            "UPDATE pipeline_schedules SET cron_expression = '0 0 1 1 *', "
            "runtime_params = '{\"old\": 1}' WHERE pipeline_name = :name"
        )
        with create_engine(DATABASE_URL).begin() as db:
            assert db.execute(text(older), {"name": pipeline}).rowcount == 1

        _restart_manager()

        assert runs.manager.get("/health").json()["status"] == "healthy"
        [after] = runs.manager.get(path).json()["schedules"]
        for field in ("cron_expression", "runtime_params"):
            assert after[field] == before[field], after
        assert after["paused"] is True, after
    finally:
        assert runs.manager.post(f"{path}/resume").status_code == 200


class TestSlices:
    """A rate-limited job sent ten seconds' worth of records at a time."""

    @staticmethod
    def _records(runs: Runs, count: int = 14) -> List[Dict[str, Any]]:
        return [{"id": f"{runs.run}-{i}", "urgent": i == 0} for i in range(count)]

    def _finish(self, runs: Runs, how: str, count: int = 14, **more: Any) -> Dict[str, Any]:
        records = self._records(runs, count)
        execution_id = runs.start("e2e_service_parked", rate=60, how=how, records=records, **more)
        return runs.wait(execution_id, timeout=120)

    def _sent(self, runs: Runs, count: int = 14) -> List[int]:
        return [len(runs.received(record["id"])) for record in self._records(runs, count)]

    def test_a_hook_that_drops_the_last_slice_was_asked_about_the_whole_job(self, runs: Runs):
        """The job failed on its second slice, though it is sent whole without a limit."""
        stats = self._finish(runs, "urgent")
        [job] = runs.jobs(stats["execution_id"])
        assert stats["state"] == "completed", job
        assert job["stats"]["record_rate_parks"] >= 1, job["stats"]
        assert self._sent(runs) == [1] * 14

    @pytest.mark.parametrize("how", ["urgent", "last"])
    def test_a_slice_the_hook_would_drop_is_sent_with_its_job(self, runs: Runs, how: str):
        """Transformed per slice, the job ended ``completed`` with the rest never sent. The
        first record is one another job sent already: what is left of its slice is not
        urgent either."""
        records = self._records(runs)
        if how == "urgent":
            alone = runs.finish("e2e_service_sliced", how="all", records=records[:1])
            assert alone["state"] == "completed", alone
        execution_id = runs.start("e2e_service_sliced", rate=60, how=how, records=records)
        stats = runs.wait(execution_id, timeout=120)
        [job] = runs.jobs(execution_id)
        assert stats["state"] == "completed" and job["stats"]["record_rate_parks"] >= 1, job
        assert job["stats"].get("skip_reason") is None, job["stats"]
        assert self._sent(runs) == [1] * 14

    @pytest.mark.parametrize("name", ["parked", "sliced", "windowed"])
    def test_a_record_left_out_of_a_slice_leaves_the_others_in(self, runs: Runs, name: str):
        """Each slice sends its own records of what the whole job chose, one skipped once."""
        count = 17  # the one skipped is in a slice in the middle, which others follow
        records = self._records(runs, count)
        execution_id = runs.start(f"e2e_service_{name}", rate=60, how="picky", records=records)
        stats = runs.wait(execution_id, timeout=120)
        [job] = runs.jobs(stats["execution_id"])
        assert stats["state"] == "completed", job
        # A routing window reaches past its slice, so a record there is asked about, and its
        # skip counted, by the next delivery too: once or twice, sent never.
        counted = job["stats"]["record_skip_reasons"]
        assert counted == {"not wanted": 2 if name == "windowed" else 1}, job["stats"]
        once = [1] * 12 + [0] + [1] * (count - 13)
        assert self._sent(runs, count) == once
        copies = [f"copy-{record['id']}" for record in records]
        assert [len(runs.received(copy)) for copy in copies] == once

    def test_a_job_dropped_after_its_first_slice_fails(self, runs: Runs):
        """The urgent record it was sent for is the one the router skips. The job ended
        ``completed``, most of its records unsent."""
        stats = self._finish(runs, "lost")
        [job] = runs.jobs(stats["execution_id"])
        assert stats["state"] == "failed", job
        assert "SkipJob: nothing urgent" in job["error_message"], job
        assert "of its 13 records are not sent" in job["error_message"], job

    def test_the_skips_of_a_slice_that_failed_are_counted_once(self, runs: Runs):
        stats = self._finish_sliced(runs, "refused")
        execution_id = stats["execution_id"]
        [job] = runs.jobs(execution_id)
        assert stats["state"] == "failed" and job["stats"]["records_output"] == 10, job
        assert not job["stats"].get("record_skip_reasons"), job["stats"]
        answer = runs.manager.post(
            f"/executions/{execution_id}/retry-failed", params={"force": "true"}
        )
        assert answer.status_code == 200 and answer.json()["requeued"] == 1, answer.text
        assert runs.wait(execution_id)["state"] == "completed"
        [job] = runs.jobs(execution_id)
        assert job["stats"]["record_skip_reasons"] == {"not wanted": 1}, job["stats"]
        assert self._sent(runs)[:13] == [1] * 12 + [0]

    def test_a_run_that_would_start_once_per_slice_is_refused(self, runs: Runs):
        stats = self._finish_sliced(runs, "child")
        [job] = runs.jobs(stats["execution_id"])
        assert stats["state"] == "failed", stats
        assert "transform_per_slice = False" in job["error_message"], job

    def _finish_sliced(self, runs: Runs, how: str, count: int = 14) -> Dict[str, Any]:
        records = self._records(runs, count)
        execution_id = runs.start("e2e_service_sliced", rate=60, how=how, records=records)
        return runs.wait(execution_id, timeout=120)

    def test_a_router_asks_for_its_child_runs_once(self, runs: Runs):
        stats = self._finish(runs, "router")
        assert stats["state"] == "completed", runs.jobs(stats["execution_id"])
        got = sorted(row["id"] for row in runs.child_rows(stats["execution_id"]))
        assert got == sorted(record["id"] for record in self._records(runs))

    def test_a_slice_that_failed_is_counted_when_it_is_sent(self, runs: Runs):
        stats = self._finish(runs, "second")
        assert stats["state"] == "failed", stats
        execution_id = stats["execution_id"]
        [job] = runs.jobs(execution_id)
        sent = job["stats"]["records_output"]
        assert 0 < sent < 14, job["stats"]
        answer = runs.manager.post(
            f"/executions/{execution_id}/retry-failed", params={"force": "true"}
        )
        assert answer.status_code == 200 and answer.json()["requeued"] == 1, answer.text
        assert runs.wait(execution_id)["state"] == "completed"
        [job] = runs.jobs(execution_id)
        assert (job["stats"]["records_output"], job["error_message"]) == (14, None), job
        assert self._sent(runs) == [1] * 14

    def test_what_a_cancelled_job_did_not_send_is_left_to_the_next_run(self, runs: Runs):
        """Cancelled between two of its records: those it sent stay sent, the rest are free."""
        records = self._records(runs)
        execution_id = runs.start("e2e_service_parked", rate=60, how="all", records=records)
        assert _eventually(lambda: runs.received(records[1]["id"]), timeout=60)
        assert runs.manager.post(f"/executions/{execution_id}/cancel").status_code == 200

        def stopped() -> Any:
            return [job for job in runs.jobs(execution_id) if job["state"] == "cancelled"]

        assert _eventually(stopped, timeout=60), runs.jobs(execution_id)
        assert 0 < sum(self._sent(runs)) < 14
        assert runs.finish("e2e_service_parked", how="all", records=records)["state"] == (
            "completed"
        )
        assert self._sent(runs) == [1] * 14

    def test_a_limit_lifted_meanwhile_still_counts(self, runs: Runs):
        records = self._records(runs)
        execution_id = runs.start("e2e_service_parked", rate=60, how="all", records=records)

        # While the first slice is sent: once parked, the next one may have started limited.
        assert _eventually(lambda: runs.received(records[1]["id"]), timeout=60)
        change = {"record_rate_limit": 0}
        answer = runs.manager.patch(f"/executions/{execution_id}/rate-limit", json=change)
        assert answer.status_code == 200, answer.text
        assert runs.wait(execution_id)["state"] == "completed"
        [job] = runs.jobs(execution_id)
        assert job["stats"]["record_rate_limit"] == 60, job["stats"]
        assert job["stats"]["record_rate_parks"] == 1, job["stats"]
        assert self._sent(runs) == [1] * 14

    def test_windowed_routing_refuses_a_child_run_of_part_of_the_records(self, runs: Runs):
        records = self._records(runs)
        stats = runs.finish("e2e_service_windowed", rate=60, records=records)
        [job] = runs.jobs(stats["execution_id"])
        assert stats["state"] == "failed" and "first window only" in job["error_message"], job
        assert self._sent(runs) == [0] * 14

    def test_a_hook_that_drops_what_was_not_a_duplicate(self, runs: Runs):
        """The job failed with the hook's own words, and kept its claims."""
        first, second = self._records(runs, 2)
        assert runs.finish("e2e_service_parked", how="urgent", records=[first])["state"] == (
            "completed"
        )
        stats = runs.finish("e2e_service_parked", how="urgent", records=[first, second])
        [job] = runs.jobs(stats["execution_id"])
        assert stats["state"] == "completed", job
        assert job["stats"]["skip_reason"] == "nothing urgent", job["stats"]
        assert runs.finish("e2e_service_parked", how="all", records=[second])["state"] == (
            "completed"
        )
        assert len(runs.received(first["id"])) == len(runs.received(second["id"])) == 1


class TestHistory:
    def test_the_error_of_a_hook_reaches_the_history(self, runs: Runs):
        """The run was copied when it ended, before its hook had run."""
        stats = runs.finish("e2e_service_steps", how="own_timeout", records=[{"id": 1}])
        execution_id = stats["execution_id"]

        def copied() -> List[Dict[str, Any]]:
            return query(
                f"SELECT hook_error FROM {DATABASE}.executions FINAL "
                "WHERE execution_id = {id:String} AND hook_error != ''",
                id=execution_id,
            )

        [row] = _eventually(copied)
        assert "the hook's own error" in row["hook_error"]

    def test_only_the_jobs_of_the_asked_range_are_counted(self, runs: Runs):
        stats = runs.finish("e2e_service_steps", how="lookup", records=[{"id": 1}])
        execution_id = stats["execution_id"]
        wait_until_copied([execution_id], "job_outcomes")
        [job] = runs.jobs(execution_id)
        done = datetime.fromisoformat(job["completed_at"].replace("Z", "")).replace(
            tzinfo=timezone.utc
        )

        def failures(start: datetime, end: datetime) -> int:
            asked = {"from": start.isoformat(), "to": end.isoformat()}
            answer = httpx.get(f"{API_URL}/analytics/overview", params=asked, timeout=30)
            assert answer.status_code == 200, answer.text
            return int(answer.json()["jobs_by_outcome"].get("failed", 0))

        moment = timedelta(milliseconds=1)
        assert failures(done - moment, done + moment) >= 1
        assert failures(done - timedelta(days=1), done - timedelta(days=1) + moment) == 0

    def test_failures_without_a_type_are_found_by_the_name_they_are_listed_under(self, runs: Runs):
        stats = runs.finish("e2e_service_steps", how="lookup", records=[{"id": 1}])
        execution_id = stats["execution_id"]
        engine = create_engine(DATABASE_URL)
        with engine.begin() as db:  # as a job failed by the lease sweep: nothing ran
            db.execute(
                text(
                    "UPDATE jobs SET stats = NULL, completed_at = timezone('UTC', now()) "
                    "WHERE execution_id = :id"
                ),
                {"id": execution_id},
            )
        engine.dispose()

        def listed() -> List[Any]:
            path = f"{API_URL}/analytics/executions/{execution_id}/jobs"
            found = httpx.get(path, params={"error_type": "unknown"}, timeout=30)
            assert found.status_code in (200, 404), found.text  # 404: not copied yet
            return list(found.json().get("jobs", []))

        assert _eventually(listed), "no failure without a type"
