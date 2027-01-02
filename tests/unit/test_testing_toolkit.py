"""reflowfy.testing: run_pipeline, the transformation helpers and the assertions."""

import asyncio
import logging
from typing import Any, Dict, Iterator, List, Literal

import httpx
import pytest
from typing_extensions import Annotated, NotRequired, TypedDict

from reflowfy import (
    AbstractPipeline,
    BaseTransformation,
    PushPipeline,
    Param,
    RuntimeParams,
    SkipJob,
    SkipRecord,
    TransformationError,
    TypedRecord,
    api_destination,
    kafka_destination,
    job,
    pipeline_registry,
    transformation,
)
from reflowfy.core.exceptions import DestinationError
from reflowfy.sources.mock import MockSource
from reflowfy.sources.static import StaticSource
from reflowfy.testing import (
    CaptureDestination,
    UnmockedCallError,
    apply_transformation,
    assert_job_dropped,
    assert_ok,
    assert_sent,
    assert_skipped,
    assert_valid_records,
    make_params,
    make_records,
    mock_network,
    record,
    run_pipeline,
)
from testing_support import isolated_registry


@pytest.fixture(autouse=True)
def registry() -> Iterator[None]:
    with isolated_registry():
        yield


class OrderParams(RuntimeParams, total=False):
    region: Annotated[NotRequired[Literal["eu", "us"]], Param(default="eu")]


@transformation("tk_add_tax")
def add_tax(records: List[Any], params: Dict[str, Any]) -> List[Any]:
    rate = 0.2 if params.get("region", "eu") == "eu" else 0.1
    return [{**r, "tax": round(r["data"]["amount"] * rate, 2)} for r in records]


@transformation("tk_drop_small", per_record=True)
async def drop_small(rec: Any, params: Dict[str, Any]) -> Any:
    if rec["data"]["amount"] < 1:
        raise SkipRecord("too small")
    return None if rec["data"]["amount"] > 1000 else rec


class Orders(AbstractPipeline[OrderParams]):
    name = "tk_orders"

    def define_source(self, runtime_params: OrderParams) -> Any:
        return MockSource(data=[{"id": i, "amount": 10.0 * i} for i in range(1, 6)], batch_size=2)

    def define_transformations(self, records: List[Any], runtime_params: OrderParams) -> Any:
        return [drop_small(), add_tax()]

    def define_destination(self, records: List[Any], runtime_params: OrderParams) -> Any:
        return api_destination(url="https://billing.internal/orders").for_each_record()


class TestRunPipeline:
    def test_records_replace_the_source_and_nothing_real_is_sent(self):
        result = run_pipeline(
            "tk_orders",
            params={"region": "us"},
            records=[
                {"id": 1, "amount": 10.0},
                {"id": 2, "amount": 0.5},
                {"id": 3, "amount": 5000},
            ],
        )
        assert result.ok
        assert result.sent == [{"data": {"id": 1, "amount": 10.0}, "tax": 1.0}]
        assert result.records == result.sent
        assert result.fetched == 3
        assert result.skip_reasons == {"too small": 1}
        assert result.records_skipped == 1
        assert [s.name for s in result.steps] == ["tk_drop_small", "tk_add_tax"]
        assert result.destinations[0].config["url"] == "https://billing.internal/orders"
        assert result.params["region"] == "us" and result.params["pipeline_name"] == "tk_orders"
        assert "ok" in repr(result) and "1 sent" in repr(result)
        assert result.raise_for_error() is result

    def test_the_pipelines_own_source_plans_the_jobs(self):
        result = run_pipeline(Orders)
        assert [len(j.fetched) for j in result.jobs] == [2, 2, 1]
        assert len(result.sent) == 5 and all(j.sent for j in result.jobs)

    def test_limit_stops_fetching(self):
        result = run_pipeline("tk_orders", limit=3)
        assert result.fetched == 3 and len(result.jobs) == 2

    def test_jobs_with_their_own_params(self):
        seen: List[Any] = []

        class Tagged(AbstractPipeline[RuntimeParams]):
            name = "tk_tagged"

            def define_source(self, runtime_params):
                raise AssertionError("the source must not be built")

            def define_transformations(self, records, runtime_params):
                seen.append(runtime_params.get("tenant"))
                return []

            def define_destination(self, records, runtime_params):
                return CaptureDestination()

        result = run_pipeline(
            Tagged, jobs=[job([{"data": 1}], tenant="a"), [{"n": 2}], []], wrap=True
        )
        assert seen == ["a", None]
        assert [j.records for j in result.jobs] == [[{"data": 1}], [{"data": {"n": 2}}]]
        assert result.jobs[0].job_params == {"tenant": "a"}

    def test_wrap_false_uses_records_as_they_are(self):
        result = run_pipeline(Orders, records=[{"data": {"id": 1, "amount": 2.0}}], wrap=False)
        assert result.sent[0]["data"] == {"id": 1, "amount": 2.0}

    def test_an_explicit_source(self):
        result = run_pipeline(Orders, source=StaticSource([{"data": {"id": 7, "amount": 1.0}}]))
        assert [r["data"]["id"] for r in result.sent] == [7]

    def test_only_one_input_may_be_given(self):
        with pytest.raises(ValueError, match="only one of records, jobs and source"):
            run_pipeline(Orders, records=[], jobs=[])

    def test_invalid_params_raise(self):
        with pytest.raises(ValueError, match="region"):
            run_pipeline("tk_orders", params={"region": "mars"}, records=[])

    def test_an_undeclared_param_raises_naming_the_close_one(self):
        # `regoin` was dropped and the test ran on the default region.
        with pytest.raises(
            ValueError, match=r"not declared by tk_orders: 'regoin' \(did you mean 'region'\?\)"
        ):
            run_pipeline("tk_orders", params={"regoin": "us"}, records=[])

    def test_reserved_and_internal_keys_are_not_undeclared(self):
        result = run_pipeline(
            "tk_orders", params={"region": "us", "execution_id": "e", "_x": 1}, records=[]
        )
        assert result.error is None

    def test_unknown_pipeline_name(self, monkeypatch):
        monkeypatch.setattr(
            "reflowfy.core.pipeline_discovery.discover_and_load_pipelines", lambda *a, **k: 0
        )
        with pytest.raises(LookupError, match="No pipeline named 'tk_nope'.*tk_orders"):
            run_pipeline("tk_nope")

    def test_a_name_triggers_discovery_once_it_is_missing(self, monkeypatch):
        def discover(*args: Any, **kwargs: Any) -> int:
            class Late(Orders):
                name = "tk_late"

            return 1

        monkeypatch.setattr(
            "reflowfy.core.pipeline_discovery.discover_and_load_pipelines", discover
        )
        assert run_pipeline("tk_late", records=[]).ok

    def test_an_unregistered_class_and_an_instance(self):
        class Plain(Orders):
            pass  # no `name` of its own in the class body: not registered separately

        pipeline_registry.unregister("tk_orders")
        assert run_pipeline(Plain, records=[{"id": 1, "amount": 3.0}]).ok
        assert run_pipeline(Plain(), records=[{"id": 1, "amount": 3.0}]).ok

    def test_the_registered_instance_is_left_alone(self):
        registered = pipeline_registry.get("tk_orders")
        assert registered is not None
        before = dict(vars(registered))
        run_pipeline("tk_orders", records=[{"id": 1, "amount": 3.0}])
        assert vars(registered) == before

    def test_send_false_stops_before_the_destination(self):
        result = run_pipeline(Orders, records=[{"id": 1, "amount": 3.0}], send=False)
        assert result.sent == [] and len(result.records) == 1
        assert result.destinations != []

    def test_a_destination_of_your_own_and_a_retried_failure(self, capture_destination):
        flaky = CaptureDestination(fail_times=1, error=DestinationError("x", "down"))
        result = run_pipeline(Orders, records=[{"id": 1, "amount": 3.0}], destination=flaky)
        assert result.ok and flaky.attempts == 2
        assert flaky.records == result.sent
        assert flaky.sends[0].metadata["pipeline_name"] == "tk_orders"
        assert asyncio.run(capture_destination.health_check()) is True

    def test_a_failing_destination_fails_the_run(self):
        broken = CaptureDestination(fail_times=5)
        result = run_pipeline(Orders, records=[{"id": 1, "amount": 3.0}], destination=broken)
        assert not result.ok and "told to fail" in str(result.error)
        assert result.sent == []
        with pytest.raises(RuntimeError):
            result.raise_for_error()
        with pytest.raises(AssertionError, match="tk_orders.*failed"):
            assert_ok(result)
        assert "failed: RuntimeError" in repr(result)

    def test_an_unknown_destination_name_is_refused(self):
        """ "reel" was taken as the capture: a test meant to send for real passed."""
        with pytest.raises(ValueError, match="'capture', 'real' or a destination instance"):
            run_pipeline(Orders, records=[{"id": 1, "amount": 3.0}], destination="reel")

    def test_destination_real_sends_to_what_the_pipeline_defined(self, mock_http):
        mock_http.post("https://billing.internal/orders", json={"ok": True})
        result = run_pipeline(Orders, records=[{"id": 1, "amount": 3.0}], destination="real")
        assert result.ok
        assert mock_http.calls[0].json()["data"]["id"] == 1

    def test_destination_real_to_kafka_without_allow_network_is_refused(self):
        # Kafka is not HTTP: the cassette used to let it through, and the test wrote
        # to the real topic.
        class ToKafka(AbstractPipeline[RuntimeParams]):
            name = "tk_to_kafka"

            def define_source(self, runtime_params: RuntimeParams) -> Any:
                return MockSource([{"id": 1}])

            def define_transformations(self, records: Any, runtime_params: Any) -> Any:
                return []

            def define_destination(self, records: Any, runtime_params: Any) -> Any:
                return kafka_destination(topic="t", bootstrap_servers="localhost:1")

        assert run_pipeline(ToKafka).ok  # the capture needs no cluster
        with pytest.raises(UnmockedCallError, match="Kafka connection to localhost:1"):
            run_pipeline(ToKafka, destination="real")

    def test_a_failing_step_is_on_the_result_with_the_steps_before_it(self):
        result = run_pipeline(Orders, records=[{"id": 1}])  # no amount
        assert isinstance(result.error, TransformationError)
        assert result.error.transformation_name == "tk_drop_small"
        assert result.jobs[0].fetched == [{"data": {"id": 1}}]
        assert result.jobs[0].steps == []

    def test_a_source_that_is_not_a_base_source(self):
        class Duck:
            def fetch(self, runtime_params):
                return [{"data": {"id": 1}}, {"data": {"id": 2, "amount": 4.0}}]

        result = run_pipeline(Orders, source=Duck())
        assert isinstance(result.error, TransformationError)
        assert result.jobs[0].fetched == []  # only a BaseSource's fetch can be observed
        assert run_pipeline(Orders, source=Duck(), limit=0).jobs == []

    def test_a_failing_plan_is_on_the_result(self):
        class Broken(Orders):
            def define_source(self, runtime_params):
                raise RuntimeError("no source today")

        result = run_pipeline(Broken)
        assert "no source today" in str(result.error) and result.jobs == []

    def test_skip_job_and_skip_record_are_logged_like_the_worker(self):
        @transformation("tk_drop_job")
        def drop_job(records, params):
            raise SkipJob("nothing to do")

        class Dropping(Orders):
            name = "tk_dropping"

            def define_transformations(self, records, runtime_params):
                return [drop_small(), drop_job()]

        # A handler of its own: other tests configure the `reflowfy` logger not to
        # propagate, which hides its records from caplog.
        seen: List[logging.LogRecord] = []
        handler = logging.Handler()
        handler.emit = seen.append  # type: ignore[method-assign]
        testing_logger = logging.getLogger("reflowfy.testing")
        level = testing_logger.level
        testing_logger.addHandler(handler)
        testing_logger.setLevel(logging.INFO)
        try:
            result = run_pipeline(Dropping, records=[{"amount": 0.1}, {"amount": 5}])
            run_pipeline(Orders, records=[{"amount": 0.1}, {"amount": 5}])
        finally:
            testing_logger.removeHandler(handler)
            testing_logger.setLevel(level)
        assert result.ok and result.jobs_dropped == ["nothing to do"]
        assert result.jobs[0].fetched == [{"data": {"amount": 0.1}}, {"data": {"amount": 5}}]
        assert result.sent == [] and result.destinations == []
        events = [getattr(r, "event", None) for r in seen]
        assert "job_dropped" in events and "records_skipped" in events
        assert_job_dropped(result)
        assert_job_dropped(result, reason="nothing to do")
        with pytest.raises(AssertionError, match="dropped jobs: \\['nothing to do'\\]"):
            assert_job_dropped(result, reason="other")
        with pytest.raises(AssertionError, match="dropped jobs: none"):
            assert_job_dropped(run_pipeline(Orders, records=[]))

    def test_count_asserts_say_when_the_run_failed(self):
        # A failed step cut the run short and the counts looked merely wrong.
        failed = run_pipeline(Orders, records=[{"no_amount": 1}])
        assert not failed.ok
        with pytest.raises(AssertionError, match=r"pipeline 'tk_orders' failed \(.*so the run"):
            assert_skipped(failed, reason="too small", count=3)
        with pytest.raises(AssertionError, match=r"failed \(.*dropped jobs: none"):
            assert_job_dropped(failed)
        with pytest.raises(AssertionError) as plain:
            assert_skipped(run_pipeline(Orders, records=[{"amount": 5}]), count=2)
        assert "failed" not in str(plain.value)


class TestPushPipeline:
    def _pipeline(self) -> Any:
        class Users(PushPipeline[RuntimeParams]):
            name = "tk_users"
            records_per_job = 2

            def define_source(self, runtime_params):
                return [{"user": i} for i in runtime_params["pushed_records"]]

            def define_transformations(self, records, runtime_params):
                assert "records" not in runtime_params
                return []

            def define_destination(self, records, runtime_params):
                return CaptureDestination()

        return Users

    def test_pushed_records_plan_the_jobs_and_the_whole_list_is_stripped(self):
        result = run_pipeline(self._pipeline(), params={"records": [1, 2, 3]})
        assert [j.records for j in result.jobs] == [[{"user": 1}, {"user": 2}], [{"user": 3}]]
        assert result.jobs[1].params["pushed_records"] == [3]

    def test_records_argument_is_the_pushed_input(self):
        result = run_pipeline(self._pipeline(), records=[1, 2, 3])
        assert [j.records for j in result.jobs] == [[{"user": 1}, {"user": 2}], [{"user": 3}]]
        assert result.params["records"] == [1, 2, 3]

    def test_records_go_straight_through_without_define_source(self):
        class Push(PushPipeline[RuntimeParams]):
            name = "tk_push_default"

            def define_transformations(self, records, runtime_params):
                return []

            def define_destination(self, records, runtime_params):
                return CaptureDestination()

        result = run_pipeline(Push, records=[{"user": 9}, {"user": 10}])
        assert result.sent == [{"user": 9}, {"user": 10}]  # not wrapped, not fetched
        assert len(result.jobs) == 1  # records_per_job defaults to 100

    def test_supplied_jobs_need_no_records_param(self):
        result = run_pipeline(self._pipeline(), jobs=[[{"user": 9}]])
        assert result.sent == [{"data": {"user": 9}}]

    def test_without_records_the_records_param_is_required(self):
        with pytest.raises(ValueError, match="records"):
            run_pipeline(self._pipeline())

    @pytest.mark.parametrize(
        ("records", "message"),
        [
            ({"user": 1}, r"records must be a list of records, got dict \(wrap one record"),
            ("ab", "records must be a list of records, got str"),
            (7, "records must be a list of records, got int"),
        ],
    )
    def test_a_dict_or_string_of_records_is_refused_not_split(self, records: Any, message: str):
        # list() of a dict is its keys and of a string its characters: the run went
        # ahead on the record "user".
        with pytest.raises(ValueError, match=message):
            run_pipeline(self._pipeline(), records=records)

    def test_a_dict_among_supplied_jobs_is_refused(self):
        with pytest.raises(ValueError, match=r"jobs\[1\] must be a list of records, got dict"):
            run_pipeline(Orders, jobs=[[{"id": 1}], {"id": 2}])

    def test_a_dict_of_records_is_refused_on_a_pulling_pipeline_too(self):
        with pytest.raises(ValueError, match="records must be a list of records, got dict"):
            run_pipeline(Orders, records={"id": 1, "amount": 1.0})

    def test_records_may_be_any_iterable_of_records(self):
        rows: Any = ({"id": i, "amount": 100.0} for i in range(3))
        result = run_pipeline(Orders, records=rows)
        assert result.ok and len(result.sent) == 3


class TestNetwork:
    def _pipeline(self, step: Any) -> Any:
        class Calls(Orders):
            def define_transformations(self, records, runtime_params):
                return [step()]

        return Calls

    def test_an_unmocked_request_raises_naming_the_step(self):
        @transformation("tk_calls_out")
        def calls_out(records, params):
            httpx.get("https://crm.internal/customers/1")
            return records

        with pytest.raises(UnmockedCallError, match="step 'tk_calls_out' made GET https://crm"):
            run_pipeline(self._pipeline(calls_out), records=[{"id": 1}])

    def test_an_unmocked_request_while_planning_names_the_pipeline(self):
        class Plans(Orders):
            def define_source(self, runtime_params):
                httpx.get("https://crm.internal/plan")
                return []

        with pytest.raises(UnmockedCallError, match="the pipeline made GET"):
            run_pipeline(Plans)

    def test_mock_network_outside_pytest_and_source_stubs(self):
        class Lookup(MockSource):
            pass

        @transformation("tk_lookup", per_record=True)
        async def lookup(rec, params):
            async with httpx.AsyncClient() as client:
                rec["tier"] = (await client.get("https://crm.internal/tier")).json()["tier"]
            rec["invoices"] = Lookup(data=[{"real": True}]).fetch(params)
            return rec

        with mock_network() as net:
            net.http.get("https://crm.internal/tier", json={"tier": "gold"})
            result = run_pipeline(
                self._pipeline(lookup),
                records=[{"id": 1}],
                source_stubs={"Lookup": [{"invoice": "A1"}]},
            )
        assert result.sent == [
            {"data": {"id": 1}, "tier": "gold", "invoices": [{"data": {"invoice": "A1"}}]}
        ]
        assert net.http.calls[0].step == "tk_lookup"
        assert net.sources.calls[0].source_type == "Lookup"

    def test_allow_network_lets_requests_through(self, monkeypatch):
        @transformation("tk_real_call")
        def real_call(records, params):
            return [
                {**r, "status": httpx.get("https://crm.internal/x").status_code} for r in records
            ]

        monkeypatch.setattr(
            "reflowfy.testing.cassette._httpx_sync",
            lambda transport, request: httpx.Response(204),
        )
        result = run_pipeline(self._pipeline(real_call), records=[{"id": 1}], allow_network=True)
        assert result.sent[0]["status"] == 204


class TestApplyTransformation:
    def test_a_decorated_function_or_an_instance(self):
        out, skips = apply_transformation(
            add_tax, make_records([{"amount": 10.0}]), params={"region": "eu"}
        )
        assert out == [{"data": {"amount": 10.0}, "tax": 2.0}] and skips == {}
        assert (
            apply_transformation(add_tax(), make_records([{"amount": 1.0}])).records[0]["tax"]
            == 0.2
        )

    def test_a_per_record_step_reports_its_skips(self):
        result = apply_transformation(
            drop_small, make_records([{"amount": 0.5}, {"amount": 5}, {"amount": 5000}])
        )
        assert result.records == [{"data": {"amount": 5}}]
        assert result.skip_reasons == {"too small": 1}

    def test_a_failure_is_a_transformation_error(self):
        with pytest.raises(TransformationError) as excinfo:
            apply_transformation(add_tax, [{"data": {}}])
        assert isinstance(excinfo.value.original_error, KeyError)

    def test_an_unmocked_call_is_refused_not_sent(self, monkeypatch):
        # It went out to the real host when the test had no mock_http.
        sent: List[str] = []
        monkeypatch.setattr(
            "reflowfy.testing.cassette._httpx_sync",
            lambda transport, request: sent.append(str(request.url)) or httpx.Response(204),
        )

        @transformation("tk_apply_calls_out")
        def calls_out(records, params):
            httpx.get("https://crm.example/customers/1")
            return records

        with pytest.raises(UnmockedCallError, match="made GET https://crm.example"):
            apply_transformation(calls_out, make_records([{"id": 1}]))
        assert sent == []

    def test_inside_mock_http_the_mock_answers(self, mock_http):
        mock_http.get("https://crm.example/customers/1", json={"tier": "gold"})

        @transformation("tk_apply_mocked")
        def mocked(records, params):
            tier = httpx.get("https://crm.example/customers/1").json()["tier"]
            return [{**r, "tier": tier} for r in records]

        out, _ = apply_transformation(mocked, make_records([{"id": 1}]))
        assert out[0]["tier"] == "gold"

    def test_a_step_without_a_name(self):
        class Anonymous(BaseTransformation):
            def apply(self, records, runtime_params):
                return records[::-1]

        assert apply_transformation(Anonymous(), [1, 2]).records == [2, 1]

    def test_building_inputs(self):
        assert record({"id": 1}, tax=2.0) == {"data": {"id": 1}, "tax": 2.0}
        assert make_records(["a"]) == [{"data": "a"}]
        params = make_params("tk_orders", extra=1)
        assert params["region"] == "eu" and params["extra"] == 1
        assert params["pipeline_name"] == "tk_orders" and params["execution_id"]


class TestAssertions:
    def test_assert_sent(self):
        result = run_pipeline(
            Orders, records=[{"id": 1, "amount": 10.0}, {"id": 2, "amount": 20.0}]
        )
        first, second = record({"id": 1, "amount": 10.0}, tax=2.0), record(
            {"id": 2, "amount": 20.0}, tax=4.0
        )
        assert_sent(result, [first, second])
        assert_sent(result, [second, first], ordered=False)
        assert_sent(result, [record({"id": 1, "amount": 10.0}, tax=9), second], ignore=["tax"])
        with pytest.raises(AssertionError, match=r"sent\[0\].tax: 9 → 2.0"):
            assert_sent(result, [record({"id": 1, "amount": 10.0}, tax=9), second])
        with pytest.raises(AssertionError, match="sent: 1 item\\(s\\) → 2"):
            assert_sent(result, [first])

    def test_unordered_records_match_whatever_the_order_of_their_keys(self):
        """They were paired by their repr, so the order of the keys decided the pairs."""
        result = run_pipeline(
            Orders,
            records=[
                {"amount": 20.0, "id": 1, 3: 0, "n": [1]},
                {"amount": 10.0, "id": 2, "n": [2]},
            ],
        )
        want = [
            record({"id": 1, "amount": 20, "n": [1.0], 3: 0}, tax=4),
            record({"id": 2, "amount": 10, "n": [2.0]}, tax=2.0),
        ]
        assert_sent(result, want, ordered=False)

    def test_assert_sent_fails_on_a_failed_run(self):
        with pytest.raises(AssertionError, match="failed"):
            assert_sent(run_pipeline(Orders, records=[{"id": 1}]), [])

    def test_assert_skipped(self):
        result = run_pipeline(Orders, records=[{"amount": 0.1}, {"amount": 0.2}, {"amount": 3}])
        assert_skipped(result)
        assert_skipped(result, reason="too small")
        assert_skipped(result, reason="too small", count=2)
        assert_skipped(result, count=2)
        with pytest.raises(AssertionError, match="expected 1 record.*'too small'.*got 2"):
            assert_skipped(result, reason="too small", count=1)
        with pytest.raises(AssertionError, match="at least 1.*with a reason, got 0.*none"):
            assert_skipped(run_pipeline(Orders, records=[{"amount": 3}]))

    def test_assert_valid_records(self):
        class Order(TypedDict):
            id: int

        class Typed(Orders):
            record_type = TypedRecord[Order]

        assert_valid_records(TypedRecord[Order], [{"data": {"id": 1}}])
        assert_valid_records(Typed, [{"data": {"id": 1}}])
        with pytest.raises(AssertionError, match="record 1 of 1 does not match.*data.id"):
            assert_valid_records(Typed, [{"data": {}}])


@transformation("tk_lookup_or_skip", per_record=True, on_error="skip")
def lookup_or_skip(record: Any, params: Any) -> Any:
    httpx.get("http://crm.internal/customers/1")
    return record


class SkipsInPipeline(AbstractPipeline[RuntimeParams]):
    name = "tk_skips_unmocked"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return MockSource([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return [lookup_or_skip]

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return CaptureDestination()


class TestUnansweredCallsAreNotSkipped:
    """on_error="skip" turned UnmockedCallError into a skip: the test passed, and
    --update-fixture saved {"UnmockedCallError": n} as the expected skips."""

    def test_apply_transformation_raises_it(self):
        with pytest.raises(UnmockedCallError, match="GET http://crm.internal/customers/1"):
            apply_transformation(lookup_or_skip, make_records([{"id": 1}]))

    def test_run_pipeline_raises_it(self):
        with pytest.raises(UnmockedCallError):
            run_pipeline(SkipsInPipeline)

    def test_a_refusal_from_an_earlier_run_in_the_session_is_not_raised_again(self):
        with mock_network() as net:
            with pytest.raises(UnmockedCallError):
                run_pipeline(SkipsInPipeline)
            net.http.get("http://crm.internal/customers/1", json={})
            assert run_pipeline(SkipsInPipeline).ok
            assert (
                apply_transformation(lookup_or_skip, make_records([{"id": 1}])).skip_reasons == {}
            )


@transformation("tk_fail_on_id")
def fail_on_id(records: Any, params: Any, *, bad: int) -> Any:
    if any(r["id"] == bad for r in records):
        raise ValueError("bad id")
    return records


class FailsMidPlan(AbstractPipeline[RuntimeParams]):
    name = "tk_fails_mid_plan"
    bad_id = 2

    def define_jobs(self, runtime_params: Any) -> Any:
        for i in range(1, 5):
            yield job([{"id": i}])

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return [fail_on_id(bad=self.bad_id)]

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return CaptureDestination()


class TestStoppingAtAFailedJob:
    """The run stops at the first failed job; nothing said the plan had more."""

    def test_more_planned_jobs_are_reported_as_not_run(self):
        result = run_pipeline(FailsMidPlan)
        assert len(result.jobs) == 2 and isinstance(result.error, TransformationError)
        assert result.jobs_not_run is True

    def test_the_last_job_failing_leaves_nothing_not_run(self):
        class FailsLast(FailsMidPlan):
            name = "tk_fails_last"
            bad_id = 4

        result = run_pipeline(FailsLast)
        assert len(result.jobs) == 4 and result.error is not None
        assert result.jobs_not_run is False

    def test_a_plan_that_breaks_after_the_failure_counts_as_more(self):
        from reflowfy.testing.runner import _more_planned

        def plan() -> Iterator[Any]:
            raise RuntimeError("planning broke")
            yield

        assert _more_planned(plan()) is True


class TestDedupKey:
    """``run_pipeline`` reads each record's ``dedup_key`` as the worker does before it sends."""

    def _run(self, key: Any, duplicates: bool = False, **kwargs: Any) -> Any:
        class Keyed(AbstractPipeline[RuntimeParams]):
            name = "tk_keyed"
            enable_duplicate_records = duplicates
            dedup_key = key

            def define_source(self, runtime_params: Any) -> Any:
                raise AssertionError("the test gives the records")

            def define_transformations(self, records: Any, runtime_params: Any) -> Any:
                return []

            def define_destination(self, records: Any, runtime_params: Any) -> Any:
                return CaptureDestination()

        return run_pipeline(Keyed, records=[{"id": 1}, {"id": 2}], **kwargs)

    @pytest.mark.parametrize("send", [True, False])
    def test_a_record_without_the_key_fails_the_run(self, send: bool) -> None:
        result = self._run("order_id", send=send)
        assert not result.ok and result.sent == []
        assert str(result.error) == "dedup_key 'order_id': a record has no field 'order_id'"

    def test_a_key_function_gets_the_record_and_the_params(self) -> None:
        seen: List[Any] = []

        def key(rec: Any, params: Any) -> Any:
            seen.append((rec["data"]["id"], params["pipeline_name"]))

        assert_ok(self._run(staticmethod(key)))
        assert seen == [(1, "tk_keyed"), (2, "tk_keyed")]

    def test_a_field_under_data_and_no_key_at_all_pass(self) -> None:
        assert len(self._run("id").sent) == 2
        assert len(self._run(None, duplicates=True).sent) == 2
