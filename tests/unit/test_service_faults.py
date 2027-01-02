"""Faults of the 2026-12-23 bug hunt in the services and the pipeline model, one test each.

Those of the worker are in ``test_record_rate_parking.py``, of the schedules in
``test_pipeline_scheduler_loop.py``. Map: ``docs/features/service-faults.toml``.
"""

import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Annotated, Any, Dict, List, Literal, Tuple, Union, cast
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from typing_extensions import NotRequired, Required, TypedDict

from reflowfy import AbstractPipeline, Param, PushPipeline, RuntimeParams, secret
from reflowfy.core.abstract_pipeline import PipelineParameter, params_from_typeddict

from reflowfy.core.record_validation import find_invalid_records
from reflowfy.core.registry import pipeline_registry
from reflowfy.destinations.api import ApiDestination
from reflowfy.factories.source_factory import SourceFactory, SourceRoundTripError
from reflowfy.observability.logging import ECSJSONFormatter
from reflowfy.sources.static import StaticSource

# ----- planning ------------------------------------------------------------------------


def test_a_config_that_is_not_json_is_refused_whatever_was_planned_before():
    """Only the first plan of a source type in a process was checked."""
    SourceFactory.serialize(StaticSource([{"day": "2026-01-01"}]))
    with pytest.raises(SourceRoundTripError, match="is not JSON"):
        SourceFactory.serialize(StaticSource([{"day": datetime(2026, 1, 1)}]))


def test_a_list_parameter_grown_in_define_source_stays_with_its_job():
    class Grows(PushPipeline[RuntimeParams]):
        name = "ut_grows"
        records_per_job = 1

        def define_source(self, runtime_params: Any) -> Any:
            runtime_params["kinds"].append(runtime_params["pushed_records"][0])
            return StaticSource([{"kinds": list(runtime_params["kinds"])}])

        def define_transformations(self, records: Any, runtime_params: Any) -> Any:
            return []

        def define_destination(self, records: Any, runtime_params: Any) -> Any:
            return None

    pipeline = Grows()
    params: Dict[str, Any] = {"records": ["t1", "t2", "t3"], "kinds": ["active"]}
    jobs = [pipeline.plan_batch(params, [key]) for key in params["records"]]
    assert [job.params["kinds"] for job in jobs] == [["active", f"t{i}"] for i in (1, 2, 3)]
    assert params["kinds"] == ["active"]
    assert "records" not in pipeline.plan_batch({"kinds": []}, ["x"]).params
    pipeline_registry.unregister("ut_grows")


def test_validate_steps_takes_a_tuple():
    class Row(TypedDict):
        id: int

    assert find_invalid_records(Row, cast(Any, ({"id": 1}, {"id": 2}))) == {}
    assert find_invalid_records(Row, cast(Any, ({"id": 1}, {"id": "2"}))) == {1: "id: int_type"}


# ----- parameters ----------------------------------------------------------------------


class _Unions(RuntimeParams, total=False):
    amount: Required[Union[int, float]]
    top: Annotated[NotRequired[Union[int, float, None]], Param(default=5)]
    key: NotRequired[Union[int, str]]
    flag: NotRequired[Union[bool, Literal["auto"]]]


def _params() -> Dict[str, PipelineParameter]:
    return {p.name: p for p in params_from_typeddict(_Unions)}


def test_a_number_is_a_number_whichever_kind():
    amount, top = _params()["amount"], _params()["top"]
    assert (amount.param_type, top.param_type, top.default) == (float, float, 5)
    assert [amount.validate(v) for v in (5, 5.5)] == [None, None]
    assert amount.coerce("5.5") == 5.5
    assert "must be number" in str(amount.validate("5"))


def test_text_or_a_number_takes_both():
    key, flag = _params()["key"], _params()["flag"]
    assert key.param_type is str
    assert [key.validate(v) for v in (5, "5")] == [None, None]
    assert "must be string" in str(key.validate(True)) and "must be string" in str(key.validate([]))
    assert key.coerce(5) == 5
    assert flag.validate(True) is None and flag.validate("auto") is None


def test_a_union_no_text_can_be_read_as_is_refused_where_it_is_declared():
    class Either(RuntimeParams, total=False):
        what: Required[Union[int, List[int]]]

    with pytest.raises(TypeError, match="Either.what is annotated"):
        params_from_typeddict(Either)


def test_a_flag_a_number_or_a_choice_named_like_a_credential_is_shown(
    monkeypatch: pytest.MonkeyPatch,
):
    """The console read ``***`` as a flag that is on, and ran the pipeline with it. A ``secret()`` was
    shown as a dict, which it sent back as the value."""
    monkeypatch.setenv("UT_REGION", "eu")
    shown = {
        p.name: p.to_dict()["default"]
        for p in (
            PipelineParameter("refresh_token", param_type=bool, default=False),
            PipelineParameter("max_tokens", param_type=int, default=512),
            PipelineParameter("token_ratio", param_type=float, default=0.5),
            PipelineParameter(
                "token_mode", param_type=str, default="fast", choices=["fast", "slow"]
            ),
            PipelineParameter("api_key", param_type=str, default="SUPERSECRET"),
            PipelineParameter("region", param_type=str, default=secret("UT_REGION")),
            PipelineParameter(
                "extra", param_type=dict, default={"x": [secret("UT_REGION")], "n": 1}
            ),
            PipelineParameter("regions", param_type=list, default=["eu", 5, None]),
            PipelineParameter("days", param_type=list, default=(1, 2)),
            PipelineParameter("plain", param_type=dict, default={"a": {"b": 1}}),
        )
    }
    assert shown == {
        "refresh_token": False,
        "max_tokens": 512,
        "token_ratio": 0.5,
        "token_mode": "fast",
        "api_key": "***",
        "region": "***",
        "extra": "***",
        "regions": ["eu", 5, None],
        "days": (1, 2),
        "plain": {"a": {"b": 1}},
    }


@pytest.mark.parametrize("default", [5, False, 1.5])
def test_a_parameter_that_takes_text_needs_a_text_default(default: Any):
    """The console and the CLI's prompt gave an untouched 5 back as "5"."""

    class Codes(RuntimeParams, total=False):
        code: Annotated[NotRequired[Union[int, float, bool, str]], Param(default=default)]

    with pytest.raises(ValueError, match="code has a default that fails: .* needs a text default"):
        params_from_typeddict(Codes)


def test_a_default_that_is_a_credential_is_not_shown():
    class Hidden(RuntimeParams, total=False):
        api_key: Annotated[NotRequired[str], Param(default="SUPERSECRET")]
        db: Annotated[NotRequired[str], Param(default="postgresql://u:HIDDENPW@h/db")]
        extra: Annotated[NotRequired[Dict[str, Any]], Param(default={"password": "SUPERSECRET"})]
        region: Annotated[NotRequired[str], Param(default="eu")]

    class P(AbstractPipeline[Hidden]):
        name = "ut_hidden_defaults"

        def define_source(self, runtime_params: Any) -> Any:
            return StaticSource([])

        def define_transformations(self, records: Any, runtime_params: Any) -> Any:
            return []

        def define_destination(self, records: Any, runtime_params: Any) -> Any:
            return None

    from reflowfy.api.routes import create_pipeline_routes

    try:
        pipeline = cast(Any, pipeline_registry.get("ut_hidden_defaults"))
        app = FastAPI()
        create_pipeline_routes(app, pipeline, None)
        for shown in (json.dumps(pipeline.to_dict()), json.dumps(app.openapi())):
            assert "SUPERSECRET" not in shown and "HIDDENPW" not in shown
            assert '"default": "eu"' in shown
        assert pipeline.apply_defaults({})["api_key"] == "SUPERSECRET"
    finally:
        pipeline_registry.unregister("ut_hidden_defaults")


# ----- the API destination ---------------------------------------------------------------


async def test_a_header_name_http_refuses_fails_before_the_first_send():
    sink = ApiDestination(
        url="http://sink.test/{id}",
        per_record=True,
        headers=lambda record: {record["name"]: "v"},
    )
    with pytest.raises(ValueError, match="header name on record 2 of 2") as refused:
        await sink.send([{"id": 1, "name": "X-Fine"}, {"id": 2, "name": "X-Bad\r\nX: secret"}])
    assert "secret" not in str(refused.value)


@pytest.mark.parametrize("value", ["c\nd", "c\rd", "c\x00d", "c\x7fd"])
async def test_a_header_http_cannot_carry_fails_the_job_before_any_request(value: str):
    asked: List[Any] = []

    def answer(request: httpx.Request) -> httpx.Response:
        asked.append(request)
        return httpx.Response(200)

    sink = ApiDestination(url="http://sink.test/{id}", per_record=True, headers={"X-T": "{t}"})
    sink._open = AsyncMock(return_value=httpx.AsyncClient(transport=httpx.MockTransport(answer)))
    records = [{"id": 1, "t": "a\tb"}, {"id": 2, "t": value}]
    with pytest.raises(ValueError, match="header 'X-T' on record 2 of 2 holds a line break"):
        await sink.send(records)
    assert asked == []


async def test_a_space_at_the_end_of_a_header_is_left_out():
    """The client refuses it as it sends: the records before that one were written."""
    sent: List[Any] = []

    def answer(request: httpx.Request) -> httpx.Response:
        sent.append(request.headers["X-T"])
        return httpx.Response(200)

    sink = ApiDestination(url="http://sink.test/{id}", per_record=True, headers={"X-T": "{t}"})
    sink._open = AsyncMock(return_value=httpx.AsyncClient(transport=httpx.MockTransport(answer)))
    await sink.send([{"id": 1, "t": "a b"}, {"id": 2, "t": " c\t "}])
    assert sorted(sent) == ["a b", "c"]


# ----- names in a URL --------------------------------------------------------------------


def test_an_execution_id_with_a_slash_is_refused():
    from pydantic import ValidationError

    from reflowfy.reflow_manager.schemas import RunPipelineRequest

    assert RunPipelineRequest(pipeline_name="p", execution_id="run #1").execution_id == "run #1"
    with pytest.raises(ValidationError, match="execution_id"):
        RunPipelineRequest(pipeline_name="p", execution_id="a/b")


def test_the_status_of_a_run_whose_id_holds_a_hash(monkeypatch):
    from reflowfy.api import app as api_app

    asked: List[str] = []

    class Client:
        def __init__(self, **_: Any) -> None: ...

        async def __aenter__(self) -> "Client":
            return self

        async def __aexit__(self, *_: Any) -> None: ...

        async def get(self, url: str) -> httpx.Response:
            asked.append(url)
            return httpx.Response(404, request=httpx.Request("GET", url))

    monkeypatch.setattr(api_app.httpx, "AsyncClient", Client)
    TestClient(api_app.create_app()).get("/executions/nightly%20%231/status")
    assert asked[0].endswith("/executions/nightly%20%231/stats")


# ----- logs ------------------------------------------------------------------------------


def _line(**extra: Any) -> Dict[str, Any]:
    record = logging.LogRecord("x", logging.INFO, __file__, 1, "said", (), None)
    record.__dict__.update(extra)
    return cast(Dict[str, Any], json.loads(ECSJSONFormatter().format(record)))


@pytest.mark.parametrize("name", ["error", "host", "trace", "kubernetes"])
def test_an_extra_named_like_an_ecs_object_is_a_label_on_every_line(name: str):
    """One such line first thing in the day made Elasticsearch refuse every exception."""
    line = _line(**{name: "x failed"})
    assert line[f"labels.{name}"] == "x failed" and name not in line


# ----- history ---------------------------------------------------------------------------


def test_cancelled_jobs_are_not_jobs_that_succeeded():
    from reflowfy.analytics.queries import Queries, TimeRange

    asked: Dict[str, Tuple[str, Dict[str, Any]]] = {}
    hour = datetime(2026, 1, 1, tzinfo=timezone.utc)

    class History(Queries):
        def __init__(self) -> None: ...

        def rows(self, query: str, sql: str, parameters: Any = None) -> List[Dict[str, Any]]:
            asked[query] = (sql, dict(parameters))
            if query != "overview":
                return []
            counts = {"cancelled": 200, "completed": 114, "failed": 9}
            return [
                {"of_hour": True, "hour": hour, "outcome": o, "jobs": n, "records_out": 0}
                for o, n in counts.items()
            ]

    history = History()
    window = TimeRange.of(hour, None, max_days=30, now=datetime(2026, 1, 2, tzinfo=timezone.utc))
    overview = history.overview(window)
    assert (overview["jobs"], overview["success_rate"]) == (123, round(114 / 123, 4))
    assert overview["jobs_by_outcome"]["cancelled"] == 200
    history.pipelines(window)
    history.timeseries("p", "p95_duration", "1h", window)
    for name in ("pipelines_jobs", "pipelines_spread", "timeseries_p95_duration"):
        sql, parameters = asked[name]
        assert "outcome != {cancelled:String}" in sql and parameters["cancelled"] == "cancelled"
    # One cancelled while it sent wrote what it sent: those records count, as in the overview.
    history.timeseries("p", "records_out", "1h", window)
    assert "cancelled" not in asked["timeseries_records_out"][0]


# ----- low faults ----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("extra", "shown"),
    [
        ({"counts": {("eu", "ok"): 3}}, {"('eu', 'ok')": 3}),
        (
            {"counts": [float("nan"), {"a": float("inf")}, (1, 2.5)]},
            ["nan", {"a": "inf"}, [1, 2.5]],
        ),
    ],
)
def test_an_extra_json_has_no_form_for_does_not_lose_the_line(extra: Any, shown: Any):
    assert _line(**extra)["counts"] == shown


def test_an_extra_holding_itself_does_not_lose_the_line():
    loop: Dict[str, Any] = {}
    loop["loop"] = loop
    line = _line(counts=loop)
    assert line["message"] and "{...}" in json.dumps(line["counts"])


@pytest.mark.parametrize(
    ("query", "shown"),
    [
        ("api_token=s&note=x%0AINFO:%20FORGED", "api_token=***&note=x%0AINFO:%20FORGED"),
        ("api%5Ftoken=s&flag&n=1", "api%5Ftoken=***&flag&n=1"),
        ("db=postgresql%3A%2F%2Fu%3Apw%40h%2Fx%0Ay", "db=postgresql://u:***@h/x%0Ay"),
    ],
)
def test_a_masked_access_line_stays_one_line(query: str, shown: str):
    from reflowfy.observability.access_log import redact_path

    assert redact_path(f"/run?{query}") == f"/run?{shown}"


async def test_a_refused_request_is_logged_on_one_line(monkeypatch, caplog):
    from reflowfy.core.api_auth import BearerTokenMiddleware

    monkeypatch.setenv("REFLOWFY_API_TOKEN", "t")
    sent: List[Any] = []

    async def send(message: Any) -> None:
        sent.append(message)

    scope = {"type": "http", "method": "GET", "path": "/x\nINFO: forged", "headers": []}
    with caplog.at_level(logging.INFO, logger="reflowfy.core.api_auth"):
        await BearerTokenMiddleware(cast(Any, None))(scope, cast(Any, None), send)
    assert sent[0]["status"] == 401
    assert "/x%0AINFO%3A%20forged" in caplog.text and "\nINFO: forged" not in caplog.text


def test_a_retry_past_the_thousandth_waits_the_longest():
    from reflowfy.core.job_retry import JobRetryConfig

    config = JobRetryConfig(max_retries=5000, backoff_seconds=1, max_backoff_seconds=60)
    assert config.delay_for(3, Exception()) == 4
    assert config.delay_for(2000, Exception()) == 60


def test_a_hook_closed_after_its_loop_ended_says_nothing():
    """As the garbage collector does: no loop runs, so there is no task to compare with."""
    from reflowfy.core.async_utils import _await_user_code

    async def waits() -> None:
        await asyncio.sleep(60)

    async def begin() -> Any:
        left = cast(Any, _await_user_code(waits()))
        left.send(None)  # waiting inside the hook
        return left

    asyncio.run(begin()).close()


async def test_a_generator_exit_of_the_pipelines_own_is_a_failure():
    """It ended the worker's task without a word; closing the coroutine is still a close."""
    from reflowfy.core.async_utils import UserCodeError, await_user_code

    async def raises() -> None:
        raise GeneratorExit

    with pytest.raises(UserCodeError):
        await await_user_code(raises())

    async def waits() -> None:
        await asyncio.sleep(60)

    outer = cast(Any, await_user_code(waits()))
    task = asyncio.create_task(outer)
    await asyncio.sleep(0)
    outer.close()  # from outside the task, as an ending loop does: nothing raised
    task.cancel()
    with pytest.raises((asyncio.CancelledError, RuntimeError)):
        await task


def test_the_range_of_a_history_answer_is_cut_at_whole_hours():
    from reflowfy.analytics.queries import TimeRange

    def at(hour: int, minute: int = 0) -> datetime:
        return datetime(2026, 12, 23, hour, minute, tzinfo=timezone.utc)

    def hours(start: datetime, end: datetime) -> Tuple[str, str]:
        params = TimeRange(start, end).hourly_params()
        return params["first_hour"][11:16], params["last_hour"][11:16]

    assert hours(at(9, 30), at(14, 5)) == ("10:00", "14:00")
    assert hours(at(9), at(14)) == ("09:00", "14:00")
    assert hours(at(14), at(14, 1)) == ("14:00", "14:00")  # no whole hour: the jobs alone


def test_a_heartbeat_shorter_than_a_second_is_shown():
    from reflowfy.contracts.system import WorkerRow

    assert WorkerRow.model_fields["heartbeat_seconds"].annotation == Union[float, None]
