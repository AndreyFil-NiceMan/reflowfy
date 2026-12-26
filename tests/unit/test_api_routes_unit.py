"""Dynamic /pipelines/{name}/run routes: schema, validation and forwarding."""

import json
import logging
import types
from typing import Any, Dict, Iterator, List, Literal
from unittest.mock import MagicMock

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from typing_extensions import Annotated, NotRequired, Required

from reflowfy import AbstractPipeline, Param, RuntimeParams, pipeline_registry
from reflowfy.api.routes import (
    _choice_from_text,
    _create_run_route,
    create_pipeline_routes,
    pipeline_folder,
)
from reflowfy.core.abstract_pipeline import PipelineParameter
from reflowfy.execution.distributed_executor import DistributedExecutor, ExecutionStatus
from reflowfy.store.states import ExecutionState


class RouteParams(RuntimeParams, total=False):
    env: Required[Literal["dev", "prod"]]
    limit: Annotated[NotRequired[int], Param("Max rows", default=100)]
    tags: Required[List[str]]
    options: NotRequired[Dict[str, Any]]


class ScalarParams(RuntimeParams, total=False):
    env: Annotated[NotRequired[Literal["dev", "prod"]], Param(default="dev")]
    verbose: NotRequired[bool]


class ReasonParams(RuntimeParams, total=False):
    reason: NotRequired[str]


class ChoiceKindParams(RuntimeParams, total=False):
    shard: Required[Literal[1, 2]]
    flag: Annotated[NotRequired[Literal[True, False]], Param(default=False)]
    mixed: NotRequired[Literal["a", 1]]


class OptionalBodyParams(RuntimeParams, total=False):
    tags: NotRequired[List[str]]


class BodyDefaultParams(RuntimeParams, total=False):
    tags: Annotated[NotRequired[List[str]], Param(default=["a"])]
    extra: NotRequired[Dict[str, Any]]


def _define(name: str, params_type: Any, **attrs: Any) -> AbstractPipeline[Any]:
    """Define (and so register) a throwaway pipeline class; return its instance."""

    def define_source(self, runtime_params):  # type: ignore[no-untyped-def]
        return []

    def define_transformations(self, records, runtime_params):  # type: ignore[no-untyped-def]
        return []

    def define_destination(self, records, runtime_params):  # type: ignore[no-untyped-def]
        return None

    namespace = {
        "name": name,
        "define_source": define_source,
        "define_transformations": define_transformations,
        "define_destination": define_destination,
        **attrs,
    }
    types.new_class(
        f"_{name}", (AbstractPipeline[params_type],), {}, lambda ns: ns.update(namespace)
    )
    pipeline = pipeline_registry.get(name)
    assert pipeline is not None
    return pipeline


@pytest.fixture
def make_pipeline() -> Iterator[Any]:
    names: List[str] = []

    def factory(name: str, params_type: Any, **attrs: Any) -> AbstractPipeline[Any]:
        names.append(name)
        return _define(name, params_type, **attrs)

    yield factory
    for name in names:
        pipeline_registry.unregister(name)


def _executor(state: ExecutionState = ExecutionState.RUNNING, error: str = "") -> MagicMock:
    executor = MagicMock()

    def execute(pipeline, runtime_params, **kwargs):  # type: ignore[no-untyped-def]
        return ExecutionStatus(
            execution_id="exec-1",
            pipeline_name=pipeline.name,
            state=state,
            total_jobs=4,
            error_message=error or None,
        )

    executor.execute.side_effect = execute
    return executor


def _app(pipeline: Any, client: Any = None) -> FastAPI:
    app = FastAPI()
    create_pipeline_routes(app, pipeline, client or _executor())
    return app


class TestNonStringChoices:
    """A query string is text: "1" did not match Literal[1, 2], so every int or bool
    choice Swagger offered answered 422."""

    def _run(self, make_pipeline: Any, query: str) -> Any:
        client = _executor()
        pipeline = make_pipeline("routes_choice_kinds", ChoiceKindParams)
        response = TestClient(_app(pipeline, client)).post(
            f"/pipelines/routes_choice_kinds/run?{query}"
        )
        return response, client

    @pytest.mark.parametrize(
        "query, expected",
        [
            ("shard=1&flag=true", {"shard": 1, "flag": True}),
            ("shard=2&flag=no", {"shard": 2, "flag": False}),
            ("shard=2&mixed=1", {"shard": 2, "mixed": 1}),
            ("shard=2&mixed=a", {"shard": 2, "mixed": "a"}),
        ],
    )
    def test_a_listed_value_is_taken_as_its_choice(
        self, make_pipeline: Any, query: str, expected: Dict[str, Any]
    ) -> None:
        response, client = self._run(make_pipeline, query)
        assert response.status_code == 200, response.text
        sent = client.execute.call_args.kwargs["runtime_params"]
        assert {k: sent[k] for k in expected} == expected
        assert type(sent["shard"]) is int  # not the text "1"

    def test_a_number_names_its_choice_by_value(self) -> None:
        # JSON writes 1.0 as 1, and the console sent that.
        choose = _choice_from_text([0.5, 1.0])
        assert [choose("1"), choose("1.0"), choose("0.5"), choose("2")] == [1.0, 1.0, 0.5, "2"]

    @pytest.mark.parametrize("query", ["shard=3", "shard=1&flag=maybe", "flag=true"])
    def test_a_value_not_listed_or_missing_is_a_422(self, make_pipeline: Any, query: str) -> None:
        response, client = self._run(make_pipeline, query)
        assert response.status_code == 422
        client.execute.assert_not_called()

    def test_swagger_still_offers_the_choices(self, make_pipeline: Any) -> None:
        pipeline = make_pipeline("routes_choice_kinds", ChoiceKindParams)
        op = _app(pipeline).openapi()["paths"]["/pipelines/routes_choice_kinds/run"]["post"]
        params = {p["name"]: p for p in op["parameters"]}
        assert params["shard"]["schema"]["enum"] == [1, 2] and params["shard"]["required"]
        assert params["flag"]["schema"]["enum"] == [True, False]
        assert params["flag"]["schema"]["default"] is False


# ---------------------------------------------------------------------------
# OpenAPI shape
# ---------------------------------------------------------------------------


class TestRunRouteSchema:
    def test_scalar_params_are_typed_query_params(self, make_pipeline):
        pipeline = make_pipeline("routes_schema_typed", RouteParams, rate_limit=60)
        op = _app(pipeline).openapi()["paths"]["/pipelines/routes_schema_typed/run"]["post"]
        params = {p["name"]: p for p in op["parameters"]}

        assert set(params) == {
            "mode",
            "rate_limit",
            "record_rate_limit",
            "run_reason",
            "env",
            "limit",
        }
        assert all(p["in"] == "query" for p in params.values())

        env = params["env"]
        assert env["required"] is True
        assert env["schema"]["enum"] == ["dev", "prod"]

        limit = params["limit"]
        assert limit.get("required", False) is False
        assert limit["schema"]["type"] == "integer"
        assert limit["schema"]["default"] == 100
        assert limit["description"] == "Max rows"

        mode = params["mode"]
        assert mode.get("required", False) is False
        # No default: unset leaves the mode to the manager's EXECUTION_MODE (it used to
        # default to "distributed", which failed on the local stack with no workers).
        assert "default" not in mode["schema"]
        assert {"enum": ["local", "distributed"], "type": "string"} in mode["schema"]["anyOf"]
        assert "EXECUTION_MODE" in mode["description"]
        assert "Pipeline default: 60" in params["rate_limit"]["description"]

    def test_list_and_dict_params_go_in_the_body(self, make_pipeline):
        pipeline = make_pipeline("routes_schema_body", RouteParams)
        spec = _app(pipeline).openapi()
        op = spec["paths"]["/pipelines/routes_schema_body/run"]["post"]

        assert op["requestBody"]["required"] is True
        ref = op["requestBody"]["content"]["application/json"]["schema"]["$ref"]
        model = spec["components"]["schemas"][ref.rsplit("/", 1)[-1]]
        assert set(model["properties"]) == {"tags", "options"}
        assert model["required"] == ["tags"]
        assert model["properties"]["tags"]["type"] == "array"
        assert model["properties"]["tags"]["description"] == "Runtime parameter: tags"

    def test_scalar_only_pipeline_has_no_request_body(self, make_pipeline):
        pipeline = make_pipeline("routes_schema_scalar", ScalarParams)
        op = _app(pipeline).openapi()["paths"]["/pipelines/routes_schema_scalar/run"]["post"]
        assert "requestBody" not in op
        env = next(p for p in op["parameters"] if p["name"] == "env")
        assert env["schema"]["default"] == "dev"
        assert env["schema"]["enum"] == ["dev", "prod"]

    @pytest.mark.parametrize(
        "reserved", ["mode", "rate_limit", "record_rate_limit", "run_reason", "body"]
    )
    def test_reserved_parameter_names_are_rejected(self, reserved):
        pipeline = MagicMock()
        pipeline.name = "routes_reserved"
        params = [PipelineParameter(name=reserved, param_type=str)]
        with pytest.raises(ValueError, match=f"'{reserved}'"):
            _create_run_route(FastAPI(), pipeline, None, params)

    def test_no_per_pipeline_status_route(self, make_pipeline):
        pipeline = make_pipeline("routes_status", ScalarParams)
        app = _app(pipeline)
        assert "/pipelines/routes_status/status" not in app.openapi()["paths"]
        assert TestClient(app).get("/pipelines/routes_status/status").status_code == 404


# ---------------------------------------------------------------------------
# Request validation and _run_body
# ---------------------------------------------------------------------------


class TestRunRouteRequests:
    def test_local_mode_is_forwarded_with_merged_params(self, make_pipeline):
        manager = _executor()
        pipeline = make_pipeline("routes_run_local", RouteParams)
        client = TestClient(_app(pipeline, manager))

        resp = client.post(
            "/pipelines/routes_run_local/run?mode=local&env=prod",
            json={"tags": ["a", "b"]},
        )

        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["execution_id"] == "exec-1"
        assert body["mode"] == "local"
        assert body["pipeline_name"] == "routes_run_local"
        assert body["rate_limit"] is None
        assert body["status"]["total_jobs"] == 4
        kwargs = manager.execute.call_args.kwargs
        assert kwargs["mode"] == "local"
        assert kwargs["pipeline"] is pipeline
        assert kwargs["rate_limit_override"] is None
        assert kwargs["runtime_params"] == {
            "env": "prod",
            "tags": ["a", "b"],
        }

    def test_no_mode_leaves_it_to_the_manager_and_rate_limit_is_forwarded(self, make_pipeline):
        manager = _executor()
        pipeline = make_pipeline("routes_run_dist", ScalarParams)
        client = TestClient(_app(pipeline, manager))

        resp = client.post("/pipelines/routes_run_dist/run?rate_limit=120&verbose=true")

        assert resp.status_code == 200, resp.text
        # The manager did not say (an executor that reports no mode): the old default.
        assert resp.json()["mode"] == "distributed"
        assert resp.json()["rate_limit"] == 120
        kwargs = manager.execute.call_args.kwargs
        assert kwargs["mode"] is None
        assert kwargs["rate_limit_override"] == 120
        assert kwargs["runtime_params"] == {"verbose": True}  # env: the manager's default

    @pytest.mark.parametrize(
        "query, manager_mode, answered",
        [
            ("", "local", "local"),  # no mode: the manager's EXECUTION_MODE
            ("", "distributed", "distributed"),
            ("?mode=local", "local", "local"),
            ("?mode=distributed", "distributed", "distributed"),
        ],
    )
    def test_the_answer_names_the_mode_the_manager_runs(
        self, make_pipeline, query, manager_mode, answered
    ):
        manager = _executor()

        def execute(pipeline: Any, runtime_params: Any, **kwargs: Any) -> ExecutionStatus:
            status = ExecutionStatus(
                execution_id="exec-1", pipeline_name=pipeline.name, state=ExecutionState.RUNNING
            )
            status.metadata["mode"] = manager_mode
            return status

        manager.execute.side_effect = execute
        pipeline = make_pipeline("routes_run_mode", ScalarParams)

        resp = TestClient(_app(pipeline, manager)).post(f"/pipelines/routes_run_mode/run{query}")

        assert resp.status_code == 200, resp.text
        assert resp.json()["mode"] == answered
        expected_sent = query.partition("=")[2] or None
        assert manager.execute.call_args.kwargs["mode"] == expected_sent

    @pytest.mark.parametrize(
        "sent, forwarded", [(None, None), ("  month-end fix ", "month-end fix"), ("   ", None)]
    )
    def test_the_run_reason_is_trimmed_and_forwarded(self, make_pipeline, caplog, sent, forwarded):
        manager = _executor()
        app = _app(make_pipeline("routes_run_reason", ReasonParams), manager)
        op = app.openapi()["paths"]["/pipelines/routes_run_reason/run"]["post"]
        param = next(p for p in op["parameters"] if p["name"] == "run_reason")
        assert param["in"] == "query" and param["required"] is False

        # The pipeline's own `reason` parameter stays its own.
        query = {"reason": "theirs", **({} if sent is None else {"run_reason": sent})}
        with caplog.at_level(logging.INFO, logger="reflowfy.api.routes"):
            resp = TestClient(app).post("/pipelines/routes_run_reason/run", params=query)

        assert resp.status_code == 200, resp.text
        call = manager.execute.call_args.kwargs
        assert call["reason"] == forwarded
        assert call["runtime_params"] == {"reason": "theirs"}
        (requested,) = [r for r in caplog.records if getattr(r, "event", "") == "run_requested"]
        assert getattr(requested, "has_reason") is (forwarded is not None)
        assert "month-end" not in str([r.__dict__ for r in caplog.records])

    def test_a_run_reason_past_the_limit_is_refused(self, make_pipeline):
        manager = _executor()
        client = TestClient(_app(make_pipeline("routes_run_reason_long", ScalarParams), manager))
        url = "/pipelines/routes_run_reason_long/run"
        assert client.post(url, params={"run_reason": "x" * 501}).status_code == 422
        manager.execute.assert_not_called()
        assert client.post(url, params={"run_reason": f" {'x' * 500} "}).status_code == 200

    def test_record_rate_limit_is_forwarded_and_documented(self, make_pipeline):
        manager = _executor()
        pipeline = make_pipeline("routes_run_records", ScalarParams, record_rate_limit=90)
        app = _app(pipeline, manager)
        op = app.openapi()["paths"]["/pipelines/routes_run_records/run"]["post"]
        param = next(p for p in op["parameters"] if p["name"] == "record_rate_limit")
        assert "Pipeline default: 90" in param["description"]

        resp = TestClient(app).post("/pipelines/routes_run_records/run?record_rate_limit=30")

        assert resp.status_code == 200, resp.text
        assert resp.json()["record_rate_limit"] == 30
        assert manager.execute.call_args.kwargs["record_rate_limit_override"] == 30
        bad = TestClient(app).post("/pipelines/routes_run_records/run?record_rate_limit=-1")
        assert bad.status_code == 422

    @pytest.mark.parametrize(
        "query, body",
        [
            ("", {"tags": ["a"]}),  # missing required env
            ("env=staging", {"tags": ["a"]}),  # not one of the Literal choices
            ("env=dev", {}),  # missing required body field
            ("env=dev&limit=many", {"tags": ["a"]}),  # wrong scalar type
            ("env=dev&mode=cluster", {"tags": ["a"]}),  # bad mode
        ],
    )
    def test_invalid_requests_are_rejected_before_execution(self, make_pipeline, query, body):
        manager = _executor()
        pipeline = make_pipeline("routes_invalid", RouteParams)
        client = TestClient(_app(pipeline, manager))

        resp = client.post(f"/pipelines/routes_invalid/run?{query}", json=body)

        assert resp.status_code == 422
        manager.execute.assert_not_called()

    def test_executor_exception_is_a_500_with_the_message(self, make_pipeline):
        broken = MagicMock()
        broken.execute.side_effect = RuntimeError("no answer from http://u:p4ss@manager")
        pipeline = make_pipeline("routes_raises", ScalarParams)
        client = TestClient(_app(pipeline, broken))

        resp = client.post("/pipelines/routes_raises/run")

        assert resp.status_code == 500
        assert resp.json()["detail"] == "no answer from http://u:***@manager"

    def test_failed_execution_is_a_422_naming_the_execution(self, make_pipeline):
        failing = _executor(ExecutionState.FAILED, error="source unreachable")
        pipeline = make_pipeline("routes_failed", ScalarParams)
        client = TestClient(_app(pipeline, failing))

        resp = client.post("/pipelines/routes_failed/run")

        assert resp.status_code == 422
        assert resp.json()["detail"] == {
            "error": "source unreachable",
            "execution_id": "exec-1",
        }

    def test_a_run_the_manager_refused_names_no_execution(self, make_pipeline):
        refused = _executor(ExecutionState.FAILED, error="Parameter 'records' must not be empty")
        execute = refused.execute.side_effect

        def rejected(pipeline: Any, runtime_params: Any, **kwargs: Any) -> Any:
            status = execute(pipeline, runtime_params, **kwargs)
            status.metadata["rejected"] = True
            return status

        refused.execute.side_effect = rejected
        pipeline = make_pipeline("routes_refused", ScalarParams)
        client = TestClient(_app(pipeline, refused))

        resp = client.post("/pipelines/routes_refused/run")

        assert resp.status_code == 422
        assert resp.json()["detail"] == {"error": "Parameter 'records' must not be empty"}

    def test_a_run_the_manager_never_got_names_no_execution(self, make_pipeline):
        # The manager refused the API's own token: a 502 named an id whose /status was 404.
        failed = _executor(ExecutionState.FAILED, error="The manager refused the API's token")
        execute = failed.execute.side_effect

        def never_created(pipeline: Any, runtime_params: Any, **kwargs: Any) -> Any:
            status = execute(pipeline, runtime_params, **kwargs)
            status.metadata.update(upstream_error=True, not_created=True)
            return status

        failed.execute.side_effect = never_created
        pipeline = make_pipeline("routes_never_created", ScalarParams)
        client = TestClient(_app(pipeline, failed))

        resp = client.post("/pipelines/routes_never_created/run")

        assert resp.status_code == 502
        assert resp.json()["detail"] == {"error": "The manager refused the API's token"}

    def test_optional_body_params_do_not_require_a_body(self, make_pipeline):
        pipeline = make_pipeline("routes_optional_body", OptionalBodyParams)
        client = TestClient(_app(pipeline))
        resp = client.post("/pipelines/routes_optional_body/run")
        assert resp.status_code == 200, resp.text

    def test_a_run_without_a_body_leaves_the_defaults_to_the_manager(self, make_pipeline):
        manager = _executor()
        pipeline = make_pipeline("routes_body_default", BodyDefaultParams)
        resp = TestClient(_app(pipeline, manager)).post("/pipelines/routes_body_default/run")
        assert resp.status_code == 200, resp.text
        assert manager.execute.call_args.kwargs["runtime_params"] == {}
        assert pipeline.resolve({}).params["tags"] == ["a"]

    def test_an_optional_body_parameter_left_out_is_not_sent_as_null(self, make_pipeline):
        manager = _executor()
        pipeline = make_pipeline("routes_body_null", BodyDefaultParams)
        # `extra` left out is not `extra: null`
        TestClient(_app(pipeline, manager)).post(
            "/pipelines/routes_body_null/run", json={"tags": ["b"]}
        )
        assert manager.execute.call_args.kwargs["runtime_params"] == {"tags": ["b"]}

    def test_a_body_without_the_optional_list_keeps_what_it_sends(self, make_pipeline):
        manager = _executor()
        pipeline = make_pipeline("routes_body_given", BodyDefaultParams)
        resp = TestClient(_app(pipeline, manager)).post(
            "/pipelines/routes_body_given/run", json={"tags": ["b"]}
        )
        assert resp.status_code == 200, resp.text
        assert manager.execute.call_args.kwargs["runtime_params"]["tags"] == ["b"]

    def test_an_undeclared_query_parameter_is_refused(self, make_pipeline):
        manager = _executor()
        pipeline = make_pipeline("routes_typo_query", ScalarParams)
        client = TestClient(_app(pipeline, manager))

        resp = client.post("/pipelines/routes_typo_query/run?evn=prod")

        assert resp.status_code == 422
        assert resp.json()["detail"] == {
            "error": "unknown query parameter(s) ['evn']",
            "declared_parameters": ["env", "verbose"],
        }
        manager.execute.assert_not_called()

    def test_a_body_parameter_sent_in_the_query_string_says_where_it_goes(self, make_pipeline):
        manager = _executor()
        pipeline = make_pipeline("routes_list_in_query", OptionalBodyParams)
        client = TestClient(_app(pipeline, manager))

        resp = client.post("/pipelines/routes_list_in_query/run?tags=a")

        assert resp.status_code == 422
        detail = resp.json()["detail"]
        assert "go in the JSON request body" in detail["error"]
        assert "'tags'" in detail["error"]
        assert detail["declared_parameters"] == ["tags"]
        manager.execute.assert_not_called()

    def test_a_body_sent_to_a_query_only_pipeline_is_refused(self, make_pipeline):
        manager = _executor()
        pipeline = make_pipeline("routes_scalar_body", ScalarParams)
        client = TestClient(_app(pipeline, manager))

        resp = client.post("/pipelines/routes_scalar_body/run", json={"env": "prod"})

        assert resp.status_code == 422
        assert "query string (?env=...)" in resp.json()["detail"]["error"]
        not_json = client.post("/pipelines/routes_scalar_body/run", content=b"env=prod")
        assert not_json.status_code == 422
        assert "(?" not in not_json.json()["detail"]["error"]
        manager.execute.assert_not_called()

    @pytest.mark.parametrize("empty", [b"", b"  ", b"{}", b"null"])
    def test_an_empty_body_is_fine(self, make_pipeline, empty):
        pipeline = make_pipeline("routes_empty_body", ScalarParams)
        client = TestClient(_app(pipeline))
        resp = client.post("/pipelines/routes_empty_body/run", content=empty)
        assert resp.status_code == 200, resp.text

    def test_an_undeclared_body_field_is_refused(self, make_pipeline):
        manager = _executor()
        pipeline = make_pipeline("routes_typo_body", RouteParams)
        client = TestClient(_app(pipeline, manager))

        resp = client.post("/pipelines/routes_typo_body/run?env=dev", json={"tags": [], "tgas": []})

        assert resp.status_code == 422
        manager.execute.assert_not_called()


# ---------------------------------------------------------------------------
# Forwarding to the ReflowManager (real DistributedExecutor, mocked httpx)
# ---------------------------------------------------------------------------


def _distributed(handler: Any) -> DistributedExecutor:
    executor = DistributedExecutor(reflow_manager_url="http://manager:8001/")
    executor._client = httpx.Client(transport=httpx.MockTransport(handler))
    return executor


class TestForwardingToManager:
    def test_run_is_forwarded_to_manager_run(self, make_pipeline):
        seen: List[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request)
            return httpx.Response(200, json={"status": "accepted"})

        pipeline = make_pipeline("routes_forward", RouteParams)
        app = _app(pipeline, _distributed(handler))
        resp = TestClient(app).post(
            "/pipelines/routes_forward/run?mode=local&env=dev&rate_limit=30",
            json={"tags": ["x"], "options": {"k": 1}},
        )

        assert resp.status_code == 200, resp.text
        assert resp.json()["status"]["total_jobs"] == 0
        assert resp.json()["status"]["metadata"]["reflow_manager_url"] == "http://manager:8001"
        assert len(seen) == 1
        assert str(seen[0].url) == "http://manager:8001/run"
        sent = json.loads(seen[0].content)
        assert sent["pipeline_name"] == "routes_forward"
        assert sent["mode"] == "local"
        assert sent["rate_limit"] == 30
        assert sent["execution_id"] == resp.json()["execution_id"]
        assert sent["runtime_params"] == {
            "env": "dev",
            "tags": ["x"],
            "options": {"k": 1},
        }

    def test_a_run_without_mode_sends_none_and_answers_with_the_managers_mode(self, make_pipeline):
        seen: List[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request)
            return httpx.Response(200, json={"status": "accepted", "mode": "local"})

        pipeline = make_pipeline("routes_forward_no_mode", ScalarParams)
        resp = TestClient(_app(pipeline, _distributed(handler))).post(
            "/pipelines/routes_forward_no_mode/run"
        )

        assert resp.status_code == 200, resp.text
        assert json.loads(seen[0].content)["mode"] is None  # the manager decides
        assert resp.json()["mode"] == "local"
        assert resp.json()["status"]["metadata"]["mode"] == "local"

    def test_manager_error_response_fails_the_run(self, make_pipeline):
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(400, json={"detail": "unknown pipeline"})

        pipeline = make_pipeline("routes_manager_400", ScalarParams)
        resp = TestClient(_app(pipeline, _distributed(handler))).post(
            "/pipelines/routes_manager_400/run"
        )
        assert resp.status_code == 422
        assert resp.json()["detail"] == {"error": "unknown pipeline"}

    def test_manager_unreachable_reports_the_manager_error(self, make_pipeline):
        def handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("connection refused", request=request)

        pipeline = make_pipeline("routes_manager_down", ScalarParams)
        resp = TestClient(_app(pipeline, _distributed(handler))).post(
            "/pipelines/routes_manager_down/run"
        )
        assert resp.status_code >= 400
        assert "connection refused" in json.dumps(resp.json())

    def test_manager_unreachable_is_a_gateway_error(self, make_pipeline):
        def handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("connection refused", request=request)

        pipeline = make_pipeline("routes_manager_down_5xx", ScalarParams)
        resp = TestClient(_app(pipeline, _distributed(handler))).post(
            "/pipelines/routes_manager_down_5xx/run"
        )
        assert resp.status_code in (502, 503)


# ---------------------------------------------------------------------------
# Subfolders of the pipeline module: relative paths and Swagger sections
# ---------------------------------------------------------------------------


class TestPipelineFolders:
    """``pipelines/bob1_pipeline/pipeline1.py`` shows up as its own Swagger section."""

    @pytest.fixture(autouse=True)
    def _pipeline_module(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("PIPELINE_MODULE", "pipelines")

    def test_folder_is_relative_to_the_pipeline_module(self, make_pipeline):
        nested = make_pipeline(
            "folders_nested", RuntimeParams, __module__="pipelines.bob1_pipeline.pipeline1"
        )
        deep = make_pipeline("folders_deep", RuntimeParams, __module__="pipelines.a.b.deep")
        top = make_pipeline("folders_top", RuntimeParams, __module__="pipelines.pipeline2")
        outside = make_pipeline("folders_outside", RuntimeParams, __module__="tests.unit.x")

        assert pipeline_folder(nested) == "bob1_pipeline"
        assert pipeline_folder(deep) == "a/b"
        assert pipeline_folder(top) == ""
        assert pipeline_folder(outside) == ""
        assert pipeline_folder(nested, module_name="other") == ""

    def test_nested_pipeline_routes_use_the_relative_path_and_tag(self, make_pipeline):
        pipeline = make_pipeline(
            "folders_route", RuntimeParams, __module__="pipelines.bob1_pipeline.pipeline1"
        )
        paths = _app(pipeline).openapi()["paths"]

        run = paths["/pipelines/bob1_pipeline/folders_route/run"]["post"]
        assert run["tags"] == ["bob1_pipeline"]
        # No flat alias: the folder path is the only one.
        assert "/pipelines/folders_route/run" not in paths

    def test_top_level_pipeline_is_unchanged(self, make_pipeline):
        pipeline = make_pipeline("folders_flat", RuntimeParams, __module__="pipelines.pipeline2")
        paths = _app(pipeline).openapi()["paths"]

        assert paths["/pipelines/folders_flat/run"]["post"]["tags"] == ["pipelines"]

    def test_nested_pipeline_runs_on_its_folder_path_only(self, make_pipeline):
        pipeline = make_pipeline(
            "folders_both", RuntimeParams, __module__="pipelines.bob1_pipeline.pipeline1"
        )
        executor = _executor()
        client = TestClient(_app(pipeline, executor))

        response = client.post("/pipelines/bob1_pipeline/folders_both/run?mode=local")
        assert response.status_code == 200, response.text
        assert response.json()["pipeline_name"] == "folders_both"
        assert client.post("/pipelines/folders_both/run?mode=local").status_code == 404
        assert executor.execute.call_count == 1
