"""E2E: the core and connector fixes on a running stack.

Pipelines: ``tests/e2e/test_pipelines/core_fixes_pipelines.py``. They send to the mock
API's ``/gaps/{run}/{name}`` and ``/items/{run}/{id}``, per-test keys, so no test here
reads the shared ``/webhook``.

- the API's ``GET /pipelines`` reports the project's ``problems`` (none here);
- a ``TypedRecord`` subclass as ``record_type`` checks the ``data`` type: the bad order
  is skipped and counted on the job;
- ``/run`` refuses a list parameter given as broken JSON (422); records returned by
  ``define_source`` fail the run naming ``define_source``; an option typo fails the job
  with "did you mean";
- ``api_destination`` sends non-ASCII header values (static, templated, from a function)
  and refuses an unknown ``auth_type``;
- an ``sql_source`` query ending ``;  -- comment`` plans and runs (probe and windows);
- with ``gaps_c_pipelines.py``: a generic envelope's ``List[T]`` checked two TypedDict
  subclasses down, a ``bytea`` job param, an unhealthy destination of the user's own under
  record dedup, child runs from a job (``start_pipeline`` with params only,
  ``run_pipeline``), record-rate pacing and its stop on cancel, the API's client for the
  manager's ``/run`` on a 422, an unreachable manager and another server, the cached OpenAPI document,
  and the class-definition checks a pipeline author meets in the test process.
"""

import os
import time
import uuid
from typing import Any, Dict, List

import httpx
import pytest
from tests.e2e.polling import POLL_INTERVAL

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
API_URL = os.getenv("E2E_API_URL", "http://localhost:8003")
MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
ELASTICSEARCH_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9201")
MAX_WAIT = 90
TERMINAL = ("completed", "failed", "cancelled")


@pytest.fixture(scope="module")
def manager(check_reflow_manager):
    client = httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=30)
    yield client
    client.close()


def _run_key(name: str) -> str:
    return f"{name}-{uuid.uuid4().hex[:8]}"


def _start(manager: httpx.Client, pipeline: str, params: Dict[str, Any]) -> str:
    resp = manager.post("/run", json={"pipeline_name": pipeline, "runtime_params": params})
    assert resp.status_code == 202, resp.text
    return resp.json()["execution_id"]


def _wait(manager: httpx.Client, execution_id: str) -> Dict[str, Any]:
    deadline = time.time() + MAX_WAIT
    while time.time() < deadline:
        stats = manager.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in TERMINAL:
            return stats
        time.sleep(POLL_INTERVAL)
    raise TimeoutError(f"{execution_id} did not finish in {MAX_WAIT}s")


def _jobs(manager: httpx.Client, execution_id: str) -> List[Dict[str, Any]]:
    return manager.get(f"/executions/{execution_id}/jobs").json()


def _gaps(run: str, name: str) -> List[Dict[str, Any]]:
    return httpx.get(f"{MOCK_URL}/gaps/{run}/{name}", timeout=10).json()["requests"]


def _items(run: str) -> List[Dict[str, Any]]:
    return httpx.get(f"{MOCK_URL}/items/{run}", timeout=10).json()["received"]


# ---------------------------------------------------------------------------
# CORE-1: the project's problems are listed, not just missing pipelines
# ---------------------------------------------------------------------------


class TestPipelineProblems:
    def test_the_api_lists_no_problems_for_a_healthy_project(self, manager):
        body = httpx.get(f"{API_URL}/pipelines", timeout=30).json()

        # But for the two that are here to have a parameter their run route reserves.
        assert [p for p in body["problems"] if "reserved by its run route" not in p] == []
        names = {p["name"] for p in body["pipelines"]}
        assert {"e2e_core_typed_subclass", "e2e_core_planning"} <= names


# ---------------------------------------------------------------------------
# CORE-2: record_type a TypedRecord subclass
# ---------------------------------------------------------------------------


class TestTypedRecordSubclass:
    def test_the_record_whose_data_breaks_the_type_is_skipped_and_counted(self, manager):
        run = _run_key("typed")

        execution_id = _start(manager, "e2e_core_typed_subclass", {"run": run})
        stats = _wait(manager, execution_id)

        assert stats["state"] == "completed", stats
        sent = _gaps(run, "typed")
        assert sorted(r["body"]["data"]["id"] for r in sent) == [1, 3]
        assert {r["body"]["data"]["id"]: r["body"]["tax"] for r in sent} == {1: 2.0, 3: 1.0}
        (job,) = _jobs(manager, execution_id)
        assert job["stats"]["records_input"] == 3
        assert job["stats"]["records_skipped"] == 1
        assert job["stats"]["record_skip_reasons"] == {"invalid data.id: int_type": 1}


# ---------------------------------------------------------------------------
# CORE-3: params and planning errors
# ---------------------------------------------------------------------------


class TestParamsAndPlanningErrors:
    def test_run_refuses_a_list_parameter_given_as_broken_json(self, manager):
        run = _run_key("broken-list")
        resp = manager.post(
            "/run",
            json={
                "pipeline_name": "e2e_core_planning",
                "runtime_params": {"run": run, "items": '[{"a": 1}, {"b"'},
            },
        )

        assert resp.status_code == 422, resp.text
        assert "Parameter 'items' must be array, got str" in resp.json()["detail"]
        assert _gaps(run, "planning") == []

    def test_run_accepts_the_same_parameter_as_a_list(self, manager):
        run = _run_key("good-list")
        params = {"run": run, "items": [{"a": 1}, {"b": 2}]}

        stats = _wait(manager, _start(manager, "e2e_core_planning", params))

        assert stats["state"] == "completed", stats
        assert sorted(r["body"]["value"] for r in _gaps(run, "planning")) == [2, 4]

    def test_records_returned_by_define_source_fail_the_run_naming_it(self, manager):
        run = _run_key("records-source")
        params = {"run": run, "scenario": "records_from_define_source"}

        stats = _wait(manager, _start(manager, "e2e_core_planning", params))

        assert stats["state"] == "failed", stats
        message = stats.get("error_message") or ""
        assert "CorePlanning.define_source returned a list holding dict" in message, stats
        assert "mock_source(data=records)" in message
        assert _gaps(run, "planning") == []

    def test_an_option_typo_fails_the_job_saying_what_was_meant(self, manager):
        run = _run_key("typo")
        params = {"run": run, "scenario": "option_typo"}

        execution_id = _start(manager, "e2e_core_planning", params)
        stats = _wait(manager, execution_id)

        assert stats["state"] == "failed", stats
        (job,) = _jobs(manager, execution_id)
        assert "did you mean 'facotr' → 'factor'?" in (job["error_message"] or ""), job
        assert _gaps(run, "planning") == []


# ---------------------------------------------------------------------------
# CORE-4: connectors
# ---------------------------------------------------------------------------


class TestApiDestinationHeaders:
    def test_static_and_templated_non_ascii_headers_arrive_as_utf8(self, manager):
        run = _run_key("utf8")

        stats = _wait(manager, _start(manager, "e2e_core_utf8_headers", {"run": run}))

        assert stats["state"] == "completed", stats
        headers = {r["item_id"]: r["headers"] for r in _items(run)}
        assert headers == {
            "1": {"x-static": "café", "x-city": "Zürich"},
            "2": {"x-static": "café", "x-city": "Kraków"},
        }

    def test_a_headers_function_value_arrives_as_utf8(self, manager):
        run = _run_key("utf8fn")
        params = {"run": run, "scenario": "function"}

        stats = _wait(manager, _start(manager, "e2e_core_utf8_headers", params))

        assert stats["state"] == "completed", stats
        owners = {r["item_id"]: r["headers"]["x-owner"] for r in _items(run)}
        assert owners == {"1": "José 1", "2": "José 2"}

    def test_an_unknown_auth_type_fails_the_job_before_any_request(self, manager):
        run = _run_key("auth")
        params = {"run": run, "scenario": "bad_auth"}

        execution_id = _start(manager, "e2e_core_utf8_headers", params)
        stats = _wait(manager, execution_id)

        assert stats["state"] == "failed", stats
        (job,) = _jobs(manager, execution_id)
        assert "unknown auth_type 'oauth'" in (job["error_message"] or ""), job
        assert _items(run) == []


class TestSqlTrailingComment:
    def test_a_comment_after_the_semicolon_plans_and_runs(self, manager):
        run = _run_key("sqlc")

        stats = _wait(manager, _start(manager, "e2e_core_sql_comment", {"run": run}))

        assert stats["state"] == "completed", stats
        sent = _gaps(run, "sqlc")
        assert len(sent) == 5
        assert all(r["body"]["data"]["status"] == "active" for r in sent)

    def test_id_column_windows_wrap_a_query_ending_in_a_comment(self, manager):
        run = _run_key("sqlcsplit")

        stats = _wait(manager, _start(manager, "e2e_core_sql_comment", {"run": run, "split": True}))

        assert stats["state"] == "completed", stats
        assert stats["jobs_failed"] == 0
        sent = _gaps(run, "sqlc")
        assert sent and all(r["body"]["data"]["status"] == "active" for r in sent)
        ids = [r["body"]["data"]["id"] for r in sent]
        assert len(ids) == len(set(ids))


# ---------------------------------------------------------------------------
# Changed core, worker and manager lines, end to end
# (pipelines: tests/e2e/test_pipelines/gaps_c_pipelines.py)
# ---------------------------------------------------------------------------


def _wait_for_gaps(run: str, name: str, count: int) -> List[Dict[str, Any]]:
    deadline = time.time() + MAX_WAIT
    sent = _gaps(run, name)
    while len(sent) < count and time.time() < deadline:
        time.sleep(POLL_INTERVAL)
        sent = _gaps(run, name)
    return sent


class TestGenericRecordType:
    def test_a_list_of_the_type_variable_is_checked_two_subclasses_down(self, manager):
        run = _run_key("gctyped")

        execution_id = _start(manager, "e2e_gc_typed", {"run": run})
        stats = _wait(manager, execution_id)

        assert stats["state"] == "completed", stats
        # history: List[T] was read as List[GcOrder] through GcAudited -> GcTaxed ->
        # GcEnvelope[GcOrder]; the order whose history holds a str id is skipped.
        assert sorted(r["body"]["data"]["id"] for r in _gaps(run, "typed")) == [1, 3]
        (job,) = _jobs(manager, execution_id)
        assert job["stats"]["records_skipped"] == 1, job["stats"]
        assert job["stats"]["record_skip_reasons"] == {"invalid history[].id: int_type": 1}


class TestByteaJobParam:
    def test_a_bytea_job_param_arrives_as_its_bytes_not_an_address(self, manager):
        run = _run_key("gcbytes")

        stats = _wait(manager, _start(manager, "e2e_gc_bytes_param", {"run": run}))

        assert stats["state"] == "completed", stats
        sent = _gaps(run, "bytes")
        assert sorted(r["body"]["id"] for r in sent) == [1, 2]
        # A memoryview used to become "<memory at 0x…>", different on every run; bytes travel
        # as base64.
        assert {r["body"]["checksum"] for r in sent} == {"Af8="}


class TestUnhealthyDestinationWithDedup:
    def test_the_job_fails_and_its_dedup_claims_are_released(self, manager):
        run = _run_key("gchealth")

        sick = _start(manager, "e2e_gc_health", {"run": run, "healthy": False})
        stats = _wait(manager, sick)

        assert stats["state"] == "failed", stats
        (job,) = _jobs(manager, sick)
        # No probe said why: the message has nothing after it.
        assert job["stats"]["error"] == "Destination health check failed", job["stats"]
        assert (job["error_message"] or "").endswith("Destination health check failed"), job
        assert _gaps(run, "health") == []

        # The claims were let go: the same records are new work for the next run...
        well = _start(manager, "e2e_gc_health", {"run": run, "healthy": True})
        assert _wait(manager, well)["state"] == "completed"
        assert sorted(r["body"]["id"] for r in _gaps(run, "health")) == [1, 2]
        (job,) = _jobs(manager, well)
        assert job["state"] == "completed", job

        # ...and only once: a third run finds them sent.
        again = _start(manager, "e2e_gc_health", {"run": run, "healthy": True})
        _wait(manager, again)
        (job,) = _jobs(manager, again)
        assert job["state"] == "deduplicated", job
        assert len(_gaps(run, "health")) == 2


class TestChildRunsFromAJob:
    def test_start_pipeline_with_params_only_starts_the_child_after_the_job(self, manager):
        run = _run_key("gcstart")

        parent = _start(manager, "e2e_gc_parent", {"run": run, "via": "start"})
        assert _wait(manager, parent)["state"] == "completed"

        sent = _wait_for_gaps(run, "child-start", 2)
        assert sorted(r["body"]["id"] for r in sent) == [1, 2]
        children = manager.get(f"/executions/{parent}/stats").json()["child_pipelines"]
        assert children["counts"] == {"started": 1}, children
        (child,) = children["runs"]
        assert child["pipeline_name"] == "e2e_gc_child", child
        assert child["params"] == {"run": run, "tag": "start"}, child
        assert child["depth"] == 1, child

    def test_run_pipeline_outside_a_hook_starts_a_run_with_no_parent(self, manager):
        run = _run_key("gcrun")

        parent = _start(manager, "e2e_gc_parent", {"run": run, "via": "run"})
        assert _wait(manager, parent)["state"] == "completed"

        (record,) = _gaps(run, "parent")
        child_id = record["body"]["child_execution_id"]
        child = _wait(manager, child_id)
        assert child["state"] == "completed", child
        assert child["depth"] == 0, child  # not chained from a hook: depth 0, no parent
        assert child.get("parent_execution_id") is None, child
        assert sorted(r["body"]["id"] for r in _gaps(run, "child-run")) == [1, 2]


class TestRecordRateOnTheWorker:
    """``e2e_record_rate_test`` (``record_rate_pipeline.py``): 600 records a minute."""

    def test_a_paced_job_reports_its_pacing(self, manager):
        run = _run_key("gcpace")
        params = {"run": run, "count": 5, "batch_size": 5, "dest": "custom"}

        execution_id = _start(manager, "e2e_record_rate_test", params)
        stats = _wait(manager, execution_id)

        assert stats["state"] == "completed", stats
        assert sorted(int(r["item_id"]) for r in _items(run)) == [1, 2, 3, 4, 5]
        (job,) = _jobs(manager, execution_id)
        assert job["stats"]["record_rate_limit"] == 600, job["stats"]
        assert job["stats"]["record_rate_tokens"] == 5, job["stats"]
        assert job["stats"]["record_rate_sends"] == 1, job["stats"]

    def test_cancel_stops_a_job_waiting_for_tokens_and_keeps_the_reason(self, manager):
        run = _run_key("gcstop")
        # 60 records in one job at 600/min: about 6 s of sending.
        params = {"run": run, "count": 60, "batch_size": 60}

        execution_id = _start(manager, "e2e_record_rate_test", params)
        deadline = time.time() + MAX_WAIT
        while time.time() < deadline and len(_items(run)) < 3:
            time.sleep(POLL_INTERVAL)
        assert len(_items(run)) >= 3
        assert manager.post(f"/executions/{execution_id}/cancel").status_code == 200
        deadline = time.time() + MAX_WAIT
        (job,) = _jobs(manager, execution_id)
        while job["state"] == "running" and time.time() < deadline:
            time.sleep(POLL_INTERVAL)
            (job,) = _jobs(manager, execution_id)

        assert job["state"] == "cancelled", job
        assert job["stats"]["record_rate_stopped"] is True, job["stats"]
        assert "execution ended" in (job["stats"]["error"] or ""), job["stats"]
        assert len(_items(run)) < 60


class TestApiToManagerErrors:
    """The API's client for the manager's ``/run`` (``RunClient``), driven from
    here against the stack's manager."""

    _PIPELINE = "e2e_gc_child"

    def test_a_manager_422_with_a_list_detail_is_the_answer(self, manager):
        from reflowfy.api.run_client import RunClient, RunRefused

        client = RunClient(REFLOW_MANAGER_URL)
        try:
            with pytest.raises(RunRefused) as refused:
                client.start(self._PIPELINE, {"run": _run_key("gc422")}, rate_limit=-1.0)
        finally:
            client.close()

        assert refused.value.execution_id is None  # none was created
        # FastAPI's validation detail is a list: it is passed on as JSON, not dropped.
        message = str(refused.value)
        assert message.startswith("[{"), message
        assert "greater_than_equal" in message
        assert "rate_limit" in message

    def test_an_unreachable_manager_is_an_upstream_error_with_nothing_created(self):
        from reflowfy.api.run_client import ManagerFailed, RunClient

        client = RunClient("http://127.0.0.1:9", timeout=5)
        try:
            with pytest.raises(ManagerFailed, match="^ReflowManager HTTP error: ") as failed:
                client.start(self._PIPELINE, {"run": "never"})
        finally:
            client.close()

        assert failed.value.execution_id is None  # none was created

    def test_another_server_at_the_managers_address_is_an_upstream_error(self):
        from reflowfy.api.run_client import ManagerFailed, RunClient

        client = RunClient(ELASTICSEARCH_URL)  # refuses POST /run with a 4xx of its own
        try:
            with pytest.raises(ManagerFailed, match="check REFLOW_MANAGER_URL") as failed:
                client.start(self._PIPELINE, {"run": "never"})
        finally:
            client.close()

        assert "HTTP 4" in str(failed.value)
        assert failed.value.execution_id is None  # none was created


class TestOpenApiDocument:
    @pytest.mark.parametrize("base", [API_URL, REFLOW_MANAGER_URL])
    def test_the_document_declares_bearer_auth_every_time_it_is_asked(self, base):
        first = httpx.get(f"{base}/openapi.json", timeout=30)
        second = httpx.get(f"{base}/openapi.json", timeout=30)

        assert first.status_code == second.status_code == 200
        schemes = second.json()["components"]["securitySchemes"]
        assert schemes["bearerAuth"]["scheme"] == "bearer", schemes
        assert first.json() == second.json()  # the cached document, unchanged


# ---------------------------------------------------------------------------
# Checks a pipeline author meets in the test process (class definition, reflowfy.testing)
# ---------------------------------------------------------------------------


class TestAuthoringChecks:
    def test_a_schedule_that_never_fires_is_refused_at_the_class(self):
        from reflowfy import AbstractPipeline, RuntimeParams, ScheduledRun

        with pytest.raises(ValueError) as error:

            class Feb31(AbstractPipeline[RuntimeParams]):
                name = "e2e_gc_feb31"
                schedules = [ScheduledRun(name="feb31", cron="0 0 31 2 *")]

        assert "cron '0 0 31 2 *' never fires: no date matches it" in str(error.value)

    def test_reflowfy_testing_says_why_a_pipeline_failed_to_register(self):
        from datetime import date
        from typing import Tuple

        from typing_extensions import Annotated, NotRequired

        from reflowfy import AbstractPipeline, Param, RuntimeParams, console_destination
        from reflowfy.testing import run_pipeline

        class GcDayParams(RuntimeParams, total=False):
            day: NotRequired[date]

        class GcPairParams(RuntimeParams, total=False):
            pair: NotRequired[Tuple[int, int]]

        class GcSizeParams(RuntimeParams, total=False):
            size: Annotated[NotRequired[int], Param("n", default="big")]

        class _Base:
            def define_source(self, runtime_params: Any) -> Any:
                return [[{"id": 1}]]

            def define_transformations(self, records: Any, runtime_params: Any) -> Any:
                return []

            def define_destination(self, records: Any, runtime_params: Any) -> Any:
                return console_destination()

        class GcDay(_Base, AbstractPipeline[GcDayParams]):
            name = "e2e_gc_bad_day"

        class GcPair(_Base, AbstractPipeline[GcPairParams]):
            name = "e2e_gc_bad_pair"

        class GcSize(_Base, AbstractPipeline[GcSizeParams]):
            name = "e2e_gc_bad_size"

        expected = {
            "e2e_gc_bad_day": "TypeError: GcDayParams.day is annotated date: a parameter's "
            "type must be str, int, float, bool, list or dict",
            "e2e_gc_bad_pair": "TypeError: GcPairParams.pair is annotated Tuple[int, int]:",
            "e2e_gc_bad_size": "ValueError: GcSizeParams.size has a default that fails: "
            "Parameter 'size' must be integer, got str",
        }
        for name, reason in expected.items():
            with pytest.raises(LookupError) as error:
                run_pipeline(name)
            assert f"(it failed to register: {reason}" in str(error.value), str(error.value)

    def test_a_mixed_literal_choice_typed_as_text_becomes_the_choice(self):
        from typing_extensions import Annotated, Literal, NotRequired

        from reflowfy import Param, RuntimeParams
        from reflowfy.core.abstract_pipeline import params_from_typeddict

        class GcLevelParams(RuntimeParams, total=False):
            level: Annotated[NotRequired[Literal["auto", 1, 2]], Param("lvl", default="auto")]

        (level,) = [p for p in params_from_typeddict(GcLevelParams) if p.name == "level"]

        # What `reflowfy test -p level=2` and its prompt hand over: text.
        assert level.coerce("2") == 2 and isinstance(level.coerce("2"), int)
        assert level.validate(level.coerce("2")) is None
        assert level.coerce("auto") == "auto"

    def test_records_per_job_below_one_is_refused_at_the_class(self):
        from reflowfy import PushPipeline

        with pytest.raises(TypeError, match="records_per_job must be a whole number of 1 or more"):

            class GcNoBatch(PushPipeline):
                name = "e2e_gc_no_batch"
                records_per_job = 0

    def test_transformation_signatures_and_options_are_checked_when_built(self):
        from reflowfy import transformation

        with pytest.raises(TypeError, match=r"must take the record\(s\) and runtime_params"):

            @transformation("e2e_gc_one_arg")
            def one_arg(records: Any) -> Any:
                return records

        @transformation("e2e_gc_scale")
        def scale(records: Any, runtime_params: Any, *, factor: int) -> Any:
            return records

        @transformation("e2e_gc_plain")
        def plain(records: Any, runtime_params: Any) -> Any:
            return records

        with pytest.raises(TypeError, match="; it takes factor$"):
            scale(zzz=2)  # nothing close: the options it takes are named
        with pytest.raises(TypeError, match="; it takes no options$"):
            plain(zzz=2)

    def test_an_output_type_that_is_a_list_is_refused_at_the_class(self):
        from typing import List

        from reflowfy import BaseTransformation

        with pytest.raises(TypeError, match="output_type is the type of ONE record"):

            class GcListOut(BaseTransformation):
                name = "e2e_gc_list_out"
                output_type = List[Dict[str, Any]]

                def apply(self, records: Any, runtime_params: Any) -> Any:
                    return records

    def test_the_package_logger_is_the_reflowfy_logger(self):
        from reflowfy.observability.logging import get_logger

        assert get_logger("reflowfy").name == "reflowfy"
        assert get_logger("").name == "reflowfy"
        assert get_logger("reflowfy.worker").name == "reflowfy.worker"

    def test_a_database_password_with_url_characters_is_encoded(self, monkeypatch):
        from sqlalchemy.engine import make_url

        from reflowfy.store.db_settings import database_url

        monkeypatch.setenv("DATABASE_URL", "postgresql://app:p@ss#1@localhost:5433/app")
        monkeypatch.setenv("DATABASE_PASSWORD", "p@ss#1")

        url = database_url()

        assert url == "postgresql://app:p%40ss%231@localhost:5433/app"
        parsed = make_url(url)
        assert (parsed.username, parsed.host, parsed.port) == ("app", "localhost", 5433)
        assert parsed.password == "p@ss#1"
