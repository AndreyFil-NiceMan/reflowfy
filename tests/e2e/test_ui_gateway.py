"""The public API as the web UI uses it: everything through the API, nothing from the
manager directly (api/manager_proxy.py, GET /config, GET /pipelines, GET /executions)."""

import os
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Iterator

import httpx
import pytest

from reflowfy import __version__
from reflowfy.contracts import RetryFailedAnswer
from tests.e2e.contract_answers import check_console_reads

API_URL = os.getenv("E2E_API_URL", "http://localhost:8003")
PIPELINE = "e2e_ui_gateway"


@pytest.fixture
def api() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API_URL, timeout=60.0) as client:
        yield client


def _run(reflow_client: httpx.Client, wait_for_pipeline_completion, **options) -> str:
    execution_id = f"ui-gw-{uuid.uuid4().hex[:10]}"
    response = reflow_client.post(
        "/run",
        json={
            "pipeline_name": PIPELINE,
            "runtime_params": {},
            "execution_id": execution_id,
            **options,
        },
    )
    assert response.status_code == 202, response.text
    assert wait_for_pipeline_completion(execution_id)["state"] == "completed"
    return execution_id


def _run_to_end(reflow_client: httpx.Client, wait_for_pipeline_completion, **params) -> dict:
    execution_id = f"ui-gw-{uuid.uuid4().hex[:10]}"
    response = reflow_client.post(
        "/run",
        json={"pipeline_name": PIPELINE, "runtime_params": params, "execution_id": execution_id},
    )
    assert response.status_code == 202, response.text
    return wait_for_pipeline_completion(execution_id)


class TestUiGatewayHistory:
    """What the console's run page, Overview and Errors page read from the jobs table."""

    def test_a_run_reports_its_window_rate_errors_and_trimmed_jobs(
        self, api, reflow_client, wait_for_pipeline_completion
    ):
        since = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
        # 50 records, 25 a job; record 30 (second job) fails its job with ValueError.
        ended = _run_to_end(reflow_client, wait_for_pipeline_completion, size=50, fail_on=30)
        assert ended["state"] == "failed"
        execution = ended["execution_id"]

        stats = api.get(f"/executions/{execution}/stats").json()
        assert stats["max_in_flight"] >= 1
        assert len(stats["jobs_per_minute"]) == 30
        assert sum(stats["jobs_per_minute"]) == 2  # both jobs finished in the last 30 min

        # The jobs view cuts each job's 25 records to 20 and says so; the full list stays.
        compact = api.get(f"/executions/{execution}/jobs", params={"compact": "true"}).json()
        for job in compact:
            assert job["job_payload"]["_truncated"] == {"source.config.records": 25}
            assert len(job["job_payload"]["source"]["config"]["records"]) == 20
        full = api.get(f"/executions/{execution}/jobs").json()
        assert all(len(j["job_payload"]["source"]["config"]["records"]) == 25 for j in full)

        # The failure, grouped by type, for the run and across pipelines since `since`.
        groups = api.get(f"/executions/{execution}/errors", params={"group": "error_type"}).json()
        assert [(g["error_type"], g["count"], g["executions"]) for g in groups] == [
            ("ValueError", 1, 1)
        ]
        assert groups[0]["sample_execution_id"] == execution
        assert "asked to fail" in groups[0]["sample_error_message"]
        across = api.get(
            "/stats/errors",
            params={"since": since, "pipeline": PIPELINE, "error_type": "ValueError"},
        ).json()
        assert across["total_failed_jobs"] >= 1
        assert [g["pipelines"] for g in across["groups"]] == [[PIPELINE]]

        # The hours since `since` hold this run's jobs: one completed, one failed.
        overview = api.get("/stats/overview", params={"since": since}).json()
        assert sum(h["completed"] for h in overview["hourly"]) >= 1
        assert sum(h["failed"] for h in overview["hourly"]) >= 1
        assert sum(h["records_in"] for h in overview["hourly"]) >= 25

    def test_a_time_range_is_counted_by_the_database(
        self, api, reflow_client, wait_for_pipeline_completion
    ):
        """What the Overview's timeline shows of a range, a pipeline's runs in all."""

        def finished(answer: dict) -> tuple:
            [mine] = [p for p in answer["pipelines"] if p["pipeline"] == PIPELINE] or [None]
            return (mine["completed"], mine["failed"], mine["records_out"]) if mine else (0, 0, 0)

        since = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
        before = finished(api.get("/stats/timeline", params={"since": since, "step": 30}).json())
        ended = _run_to_end(reflow_client, wait_for_pipeline_completion, size=50, fail_on=30)
        assert ended["state"] == "failed"

        answer = api.get("/stats/timeline", params={"since": since, "step": 30}).json()
        completed, failed, records = finished(answer)
        # The first job's 25 records but the one the pipeline skips; the second job failed.
        assert (completed - before[0], failed - before[1], records - before[2]) == (1, 1, 24)
        for key in ("completed", "failed", "deduplicated", "records_out"):
            assert sum(b[key] for b in answer["buckets"]) == answer["total"][key]
            assert sum(p[key] for p in answer["pipelines"]) == answer["total"][key]
        # From just after its end on, the run is in the one just before.
        started, end = (
            datetime.fromisoformat(ended[at]).replace(tzinfo=timezone.utc)
            for at in ("created_at", "completed_at")
        )
        later = {"since": (end + timedelta(milliseconds=1)).isoformat(), "step": 1}
        time.sleep((end - started).total_seconds() + 1)  # a range longer than the run took
        answered = api.get("/stats/timeline", params=later).json()
        assert answered["before"]["completed"] >= 1 and answered["before"]["failed"] >= 1

        first, last = answer["buckets"][0]["at"], answer["buckets"][-1]["at"]
        assert first <= answer["since"] and last < answer["until"]

        errors = {"since": since, "pipeline": PIPELINE, "error_type": "ValueError"}
        [group] = api.get("/stats/errors", params={**errors, "parts": 24}).json()["groups"]
        assert len(group["over_time"]) == 24 and sum(group["over_time"]) == group["count"]
        # It failed just now, at the end of a range of more than five minutes.
        assert sum(group["over_time"][12:]) >= 1
        future = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
        long_ago = (datetime.now(timezone.utc) - timedelta(days=20)).isoformat()
        wide = {**errors, "since": long_ago, "until": future, "parts": 10}
        answer = api.get("/stats/errors", params=wide).json()
        assert answer["until"] < future  # a range ends now at the latest
        [all_of_them] = answer["groups"]
        # The stack is younger than two days, so all of them are in the last part.
        assert all_of_them["over_time"][-1] == all_of_them["count"]

        # The range before the run began has neither its failure nor the run itself.
        begun = datetime.fromisoformat(ended["created_at"]).replace(tzinfo=timezone.utc)
        earlier = {**errors, "until": begun.isoformat()}
        assert sum(
            g["count"] for g in api.get("/stats/errors", params=earlier).json()["groups"]
        ) < (group["count"])
        for active, listed in ((begun, True), (begun + timedelta(hours=1), False)):
            runs = api.get("/executions", params={"active_since": active.isoformat(), "limit": 500})
            ids = [e["execution_id"] for e in runs.json()]
            assert (ended["execution_id"] in ids) is listed

    def test_a_range_that_cannot_be_answered_is_refused(self, api):
        since = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
        for path, params in (
            ("/stats/errors", {"parts": 4}),
            ("/stats/errors", {"since": since, "until": since, "parts": 4}),
            ("/stats/timeline", {"since": since, "step": 1}),
            ("/stats/timeline", {"since": "0001-01-01T00:00:00+05:00"}),
        ):
            assert api.get(path, params=params).status_code == 422

    def test_a_since_too_far_back_and_an_unknown_grouping_are_refused(self, api):
        old = (datetime.now(timezone.utc) - timedelta(days=40)).isoformat()
        assert api.get("/stats/overview", params={"since": old}).status_code == 422
        assert api.get("/stats/errors", params={"since": old}).status_code == 422
        assert api.get("/executions/nope/errors", params={"group": "error_type"}).status_code == 404
        assert api.get("/executions/nope/errors", params={"group": "pipeline"}).status_code == 422


class TestUiGateway:
    def test_a_run_says_how_it_ran_and_how_many_records_it_moved(
        self, api, reflow_client, wait_for_pipeline_completion
    ):
        # Asked for local explicitly, so the answer holds when this suite runs over Kafka too.
        execution = _run(reflow_client, wait_for_pipeline_completion, mode="local")

        listed = api.get("/executions", params={"pipeline": PIPELINE, "limit": 50}).json()
        row = next(e for e in listed if e["execution_id"] == execution)
        stats = api.get(f"/executions/{execution}/stats").json()
        for view in (row, stats):
            assert view["mode"] == "local"
            assert view["plan_complete"] is True
            # Two jobs of two records each; a step skips record 3 (SkipRecord).
            assert (view["records_in"], view["records_out"]) == (4, 3)
            assert (view["records_skipped"], view["records_deduplicated"]) == (1, 0)

    def test_a_run_says_what_started_it_and_what_each_step_did(
        self, api, reflow_client, wait_for_pipeline_completion
    ):
        execution = _run(reflow_client, wait_for_pipeline_completion)

        # Started by POST /run: the list filters on it and the stats say it.
        listed = api.get(
            "/executions", params={"pipeline": PIPELINE, "triggered_by": "api", "limit": 50}
        ).json()
        row = next(e for e in listed if e["execution_id"] == execution)
        assert row["triggered_by"] == "api"
        assert api.get(f"/executions/{execution}/stats").json()["triggered_by"] == "api"
        others = api.get(
            "/executions", params={"pipeline": PIPELINE, "triggered_by": "schedule"}
        ).json()
        assert execution not in [e["execution_id"] for e in others]

        # It says when it started: after it was created, before it ended.
        stats = api.get(f"/executions/{execution}/stats").json()
        assert row["started_at"] == stats["started_at"]
        created, started, ended = (
            datetime.fromisoformat(stats[k]) for k in ("created_at", "started_at", "completed_at")
        )
        assert created <= started <= ended

        # Each job keeps its steps: the per-record step skipped record 3 in the second job.
        jobs = api.get(f"/executions/{execution}/jobs", params={"limit": 10}).json()
        steps = sorted(
            (s["records_in"], s["records_out"], s.get("skip_reasons"))
            for j in jobs
            for s in j["stats"]["steps"]
        )
        assert steps == [(2, 1, {"three": 1}), (2, 2, None)]
        assert {s["name"] for j in jobs for s in j["stats"]["steps"]} == {"ui_gateway_skip_three"}
        assert {s["mode"] for j in jobs for s in j["stats"]["steps"]} == {"per_record"}
        # And where it sent them.
        assert [j["stats"]["destination_type"] for j in jobs] == ["ConsoleDestination"] * 2

    def test_config_and_the_pipeline_list(self, api):
        config = api.get("/config").json()
        assert config["version"] == __version__
        # The e2e stack sets no REFLOWFY_API_TOKEN; its .env names a Kibana.
        assert (config["auth"], config["kibana_url"]) == (False, "https://kibana.e2e.invalid")

        listed = {p["name"]: p for p in api.get("/pipelines").json()["pipelines"]}
        pipeline = listed[PIPELINE]
        assert pipeline["kind"] == "pull"
        assert pipeline["description"] == "Two small jobs to a console, read back through the API"
        assert pipeline["run_path"] == f"/pipelines/{PIPELINE}/run"
        # What a job does, without a run: each step and how it runs, and where it writes.
        # Its jobs come from define_jobs, so there is no one source to describe.
        assert pipeline["steps"] == [{"name": "ui_gateway_skip_three", "mode": "per_record"}]
        assert pipeline["transformations"] == ["ui_gateway_skip_three"]
        assert pipeline["source"] is None
        assert pipeline["destination"] == {"type": "ConsoleDestination"}
        assert pipeline["has_end_hook"] is False

        # A source built from the defaults: its settings, a list by its length.
        id_source = listed["e2e_api_id_source_test"]["source"]
        assert id_source["config"]["ids"] == "5 items", id_source
        # Deeper down, a long list by its length too; a short one as it is; no password.
        sql = listed["e2e_ui_gateway_described"]["source"]
        assert sql["type"] == "SqlSource", sql
        assert sql["config"]["params"] == {"ids": "100 items", "regions": ["eu", "us"]}, sql
        assert "not-shown" not in str(sql)
        # Steps that depend on a parameter with no default need a run to be known.
        needs_a_run = listed["e2e_ui_gateway_steps_need_a_run"]
        assert (needs_a_run["steps"], needs_a_run["transformations"]) == ([], []), needs_a_run
        assert listed["e2e_core_planning"]["source"] == {
            "type": "list",
            "config": {"records": "1 items"},
        }
        # A push pipeline reads its pushed records unless define_source takes them as keys.
        pushed = [p["source"] for p in listed.values() if p["kind"] == "push"]
        assert any(s and s["type"] == "pushed records" for s in pushed), pushed
        assert any(s and s["type"] != "pushed records" for s in pushed), pushed
        # The hooks defined, by name, and whether the limits are worked out for each run.
        hooked = listed["e2e_gaps_hooks"]
        assert hooked["has_end_hook"] is True
        assert hooked["end_hooks"] == ["on_execution_complete", "on_execution_failed"]
        assert (hooked["computes_rate_limit"], hooked["computes_record_rate_limit"]) == (
            True,
            False,
        )
        assert (pipeline["computes_rate_limit"], pipeline["end_hooks"]) == (False, [])
        # A parameter named `mode`, as the run route's own: no route, so no path to one.
        no_route = listed["e2e_fault_elastic"]
        assert no_route["run_path"] is None
        assert api.post("/pipelines/e2e_fault_elastic/run").status_code == 404
        # A source whose own describe() raises: that part needs a run, the rest is shown.
        undescribable = listed["e2e_ui_gateway_undescribable"]
        assert undescribable["source"] is None, undescribable
        assert undescribable["destination"] == {"type": "ConsoleDestination"}, undescribable
        # One with no describe() at all: needs a run as well.
        assert listed["e2e_ui_gateway_duck_source"]["source"] is None
        # One whose describe() answers another shape than a type and settings: the same.
        oddly = listed["e2e_ui_gateway_oddly_described"]
        assert (oddly["source"], oddly["destination"]) == (None, {"type": "ConsoleDestination"})

    def test_a_run_is_read_back_through_the_api(
        self, api, reflow_client, wait_for_pipeline_completion
    ):
        older = _run(reflow_client, wait_for_pipeline_completion)
        newer = _run(reflow_client, wait_for_pipeline_completion)

        page = api.get("/executions", params={"pipeline": PIPELINE, "limit": 1}).json()
        assert [e["execution_id"] for e in page] == [newer]
        # The next page starts after the last run seen (the keyset cursor the UI pages with).
        rest = api.get("/executions", params={"pipeline": PIPELINE, "before": newer}).json()
        assert older in [e["execution_id"] for e in rest]
        assert newer not in [e["execution_id"] for e in rest]
        completed = api.get(
            "/executions", params={"pipeline": PIPELINE, "state": "completed,failed"}
        ).json()
        assert {older, newer} <= {e["execution_id"] for e in completed}

        # A range with an offset (as the UI sends it) and without one (naive UTC, as the
        # manager stores it): both runs are inside it.
        now = datetime.now(timezone.utc)
        in_range = api.get(
            "/executions",
            params={
                "pipeline": PIPELINE,
                "since": (now - timedelta(minutes=10)).isoformat(),
                "until": (now + timedelta(minutes=1)).replace(tzinfo=None).isoformat(),
            },
        ).json()
        assert {older, newer} <= {e["execution_id"] for e in in_range}

        stats = api.get(f"/executions/{newer}/stats").json()
        assert (stats["state"], stats["jobs_completed"]) == ("completed", 2)
        jobs = api.get(f"/executions/{newer}/jobs").json()
        assert sorted(j["state"] for j in jobs) == ["completed", "completed"]
        assert api.get(f"/executions/{newer}/errors").json() == []
        assert PIPELINE in {
            p["pipeline_name"] for p in api.get("/stats/pipelines").json()["pipelines"]
        }

    def test_the_managers_answers_to_mistakes_are_passed_on(
        self, api, reflow_client, wait_for_pipeline_completion
    ):
        finished = _run(reflow_client, wait_for_pipeline_completion)

        assert api.post(f"/executions/{finished}/cancel").status_code == 409
        # A body goes through as sent: 'completed' is the system's to set, a 422 says so.
        refused = api.patch(f"/executions/{finished}/state", json={"state": "completed"})
        assert refused.status_code == 422 and "completed" in refused.text
        assert api.get("/executions/no-such-execution/stats").status_code == 404
        assert api.get("/executions", params={"state": "done"}).status_code == 422
        assert api.get("/executions", params={"triggered_by": "cron"}).status_code == 422
        assert api.get("/executions", params={"before": "no-such-execution"}).status_code == 422
        assert api.get("/dlq/jobs", params={"limit": 5}).status_code == 200

    def test_json_goes_out_gzipped_only_to_a_caller_that_takes_it(
        self, api, reflow_client, wait_for_pipeline_completion
    ):
        # Two jobs of 500 records: well over 4 KB, the same at every read once the run ended.
        ended = _run_to_end(reflow_client, wait_for_pipeline_completion, size=1000)
        paths = (f"/executions/{ended['execution_id']}/jobs", "/pipelines", "/schedules")
        for path in paths:
            gzipped = api.get(path, headers={"Accept-Encoding": "gzip"})
            plain = api.get(path, headers={"Accept-Encoding": "identity"})
            assert "content-encoding" not in plain.headers, path
            for answer in (gzipped, plain):
                assert answer.status_code == 200, path
                assert answer.headers["content-type"] == "application/json", path
                # Newer Starlettes name Origin beside it, for the CORS headers.
                assert "Accept-Encoding" in answer.headers["vary"].split(", "), path
            if path != "/schedules":  # as long as the schedules of the stack make it
                assert gzipped.headers["content-encoding"] == "gzip", path
                sent = int(gzipped.headers["content-length"])
                assert sent < int(plain.headers["content-length"]) / 2, path
                assert gzipped.json() == plain.json(), path

    def test_the_api_serves_the_console_built_into_the_wheel(self, api):
        # run_e2e_tests.sh builds the console into the wheel (scripts/build_ui.sh), and the
        # API serves it at /ui with no setting, as any wheel built after build_ui.sh does.
        page = api.get("/ui/")
        assert page.status_code == 200, page.text
        assert '<div id="root"></div>' in page.text
        policy = page.headers["content-security-policy"]
        assert "default-src 'self'" in policy and "frame-ancestors 'none'" in policy

        # Its script and styles load from the same place, with the same headers.
        assets = re.findall(r'(?:src|href)="\./(assets/[^"]+)"', page.text)
        assert any(a.endswith(".js") for a in assets), page.text
        assert any(a.endswith(".css") for a in assets), page.text
        for asset in assets:
            answer = api.get(f"/ui/{asset}")
            assert answer.status_code == 200, asset
            assert answer.headers["x-content-type-options"] == "nosniff"

        # A file that is not there, or a write, is answered with the same policy.
        missing, posted = api.get("/ui/assets/not-built.js"), api.post("/ui/")
        assert (missing.status_code, posted.status_code) == (404, 405)
        for answer in (missing, posted):
            assert answer.headers["content-security-policy"] == policy
            assert answer.headers["x-content-type-options"] == "nosniff"

    def test_the_system_health_reads_the_real_postgres_through_the_api(self, api):
        # The local stack: no Kafka and no worker processes, jobs run in the manager.
        report = api.get("/system/health")
        assert report.status_code == 200, report.text
        body = report.json()
        assert (body["status"], body["mode"], body["workers"]) == ("ok", "local", [])
        by_name = {c["name"]: c for c in body["components"]}
        assert list(by_name) == ["manager", "postgres", "workers"]
        assert by_name["manager"]["detail"] == f"reflow-manager {__version__}"
        postgres = by_name["postgres"]
        assert postgres["status"] == "ok"
        # Read from the server itself: this test's own client is one of the sessions.
        assert 0 < postgres["connections"] < postgres["max_connections"]
        assert by_name["workers"]["detail"] == "jobs run in the manager (local mode)"


class TestTypedAnswers:
    """The console's API types are generated from the contracts the routes declare: the
    running services must answer what they say, for a run that failed a job too."""

    def test_every_answer_the_console_reads_holds_its_contract(
        self, api, reflow_client, wait_for_pipeline_completion
    ):
        since = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
        ended = _run_to_end(reflow_client, wait_for_pipeline_completion, size=50, fail_on=30)
        assert ended["state"] == "failed"
        execution = ended["execution_id"]

        answers = check_console_reads(api, execution, since)

        stats = answers[f"/executions/{execution}/stats?[]"]
        assert (stats["state"], stats["jobs_failed"], stats["jobs_completed"]) == ("failed", 1, 1)
        assert answers["/system/health?[]"]["mode"] == "local"

        # Forced: a history not synced yet is a 409, and no part of this test.
        retried = api.post(f"/executions/{execution}/retry-failed", params={"force": "true"})
        assert retried.status_code == 200, retried.text
        assert RetryFailedAnswer.model_validate(retried.json()).requeued == 1
        assert wait_for_pipeline_completion(execution)["state"] == "failed"
