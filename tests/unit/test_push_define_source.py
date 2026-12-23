"""``define_source(records, runtime_params)`` of a PushPipeline: it gets the pushed records.

A pipeline that sends to another one (``pipeline_destination``) pushes whole records,
``{"data": {"id": ...}}``. They reached the child's source as if they were ids: the API
source asked for ``/users/{'data': ...}``, a 404 that is skipped, and Elasticsearch read
every key and value in a record as a term.
"""

import threading
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List

import mypy.api
import pytest

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    PipelineStartError,
    PushPipeline,
    RuntimeParams,
    console_destination,
    elastic_source,
    fan_out,
    id_based_api_source,
    job,
    mock_source,
    pipeline_destination,
    start_pipeline,
    transformation,
)
from reflowfy.core.registry import pipeline_registry
from reflowfy.core.start_buffer import collect_starts
from reflowfy.execution.job_runner import (
    plan_slices,
    resolve_destination_async,
    run_job_records_async,
)
from reflowfy.sources.base import SourceContractError
from reflowfy.sources.static import StaticSource
from reflowfy.testing import run_pipeline
from reflowfy.worker.executor import WorkerExecutor

WHOLE = [{"data": {"id": "a", "friend": "b"}}, {"data": {"id": "c"}}]
API = "https://api.test"


class _Keyed(PushPipeline[RuntimeParams]):
    name = "ut_push_source"
    records_per_job = 1

    def define_source(self, records: List[Any], runtime_params: Any) -> Any:
        return mock_source([{"key": r["data"]["id"]} for r in records])

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return console_destination()


class _Sender(AbstractPipeline[RuntimeParams]):
    name = "ut_push_source_sender"

    def define_source(self, runtime_params: Any) -> Any:
        return mock_source([{"id": "a"}, {"id": "c"}])

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return pipeline_destination(_Keyed.name)


class _Checked(_Keyed):
    """Reads the pushed records in its own ``validate_parameters``."""

    name = "ut_push_source_checked"

    def define_source(self, records: List[Any], runtime_params: Any) -> Any:
        return mock_source(records)

    def validate_parameters(self, runtime_params: Any) -> List[str]:
        errors = super().validate_parameters(runtime_params)
        records = runtime_params.get("records") or []
        bad = [i for i, r in enumerate(records, 1) if not isinstance(r, dict)]
        return errors + [f"record {i}: not an object" for i in bad]


class _WithHeader(_Checked):
    """Its check is about the pushed records together: one of them must be the header."""

    name = "ut_push_source_header"

    def validate_parameters(self, runtime_params: Any) -> List[str]:
        errors = super().validate_parameters(runtime_params)
        found = any(r.get("header") for r in runtime_params["records"])
        return errors if found else [*errors, "no header record"]


class _Written(BaseDestination):
    """Keeps what it is sent."""

    def __init__(self, config: Dict[str, Any]) -> None:
        super().__init__(config)
        self.records: List[Any] = []

    async def send(self, records: List[Any], metadata: Any = None) -> None:
        self.records.extend(records)

    async def health_check(self) -> bool:
        return True


@transformation("ut_push_source_as_is", per_record=True)
def _as_is(record: Any, runtime_params: Any) -> Any:
    return record


async def _resolved(chosen: Any, records: List[Any]) -> Any:
    pipeline = SimpleNamespace(name="p", define_destination=lambda records, params: chosen)
    return (await resolve_destination_async(pipeline, records, {}))[1]


def _with(define_source: Any, **attributes: Any) -> Any:
    """A push pipeline with this ``define_source``, not registered (its name is the base's)."""
    return type("Pushed", (_Keyed,), {"define_source": define_source, **attributes})


class TestTheRecordsArriveAsAnArgument:
    def test_what_another_pipeline_sends_arrives_whole(self) -> None:
        (request,) = run_pipeline(_Sender.name).started_pipelines
        assert request.records == [{"data": {"id": "a"}}, {"data": {"id": "c"}}]

        child = run_pipeline(_Keyed.name, records=request.records)

        # records_per_job = 1: define_source is called once per record.
        assert [j.params["pushed_records"] for j in child.jobs] == [[r] for r in request.records]
        assert [r["data"]["key"] for r in child.records] == ["a", "c"]

    @pytest.mark.parametrize(
        "old",
        [
            lambda self, runtime_params: [runtime_params["pushed_records"]],
            lambda self, runtime_params, extra=None: [runtime_params["pushed_records"]],
            lambda self, *args: [args[0]["pushed_records"]] if len(args) == 1 else None,
        ],
    )
    def test_the_form_up_to_1_2_0_gets_the_params(self, old: Any) -> None:
        assert _with(old)().resolve_source({"pushed_records": [1, 2]}) == [[1, 2]]

    @pytest.mark.parametrize(
        "new",
        [
            lambda self, records, runtime_params=None: list(records),
            lambda self, records, *more: list(records),
        ],
    )
    def test_one_whose_params_are_optional_gets_the_records(self, new: Any) -> None:
        assert _with(new)().resolve_source({"pushed_records": [1, 2]}) == [1, 2]

    def test_the_params_are_the_jobs_own(self) -> None:
        def define_source(self: Any, records: List[Any], runtime_params: Any) -> Any:
            runtime_params["seen"] = list(records)
            records.clear()  # its own list: the job's records stay
            return mock_source([{"id": 1}])

        planned = _with(define_source, records_per_job=2)().plan_batch({"env": "x"}, [1, 2])
        assert planned.params == {"env": "x", "pushed_records": [1, 2], "seen": [1, 2]}

    @pytest.mark.parametrize(
        "wrong",
        [
            lambda self: [],
            lambda self, records: [],
            lambda self, records, **more: [],
            lambda self, records, runtime_params, more: [],
        ],
    )
    def test_one_that_cannot_be_called_is_refused(self, wrong: Any) -> None:
        with pytest.raises(TypeError, match=r"define_source\(self, records, runtime_params\)"):
            _with(wrong)()

    def test_mypy_takes_the_form_in_a_users_class(self, tmp_path: Path) -> None:
        """mypy compared it with AbstractPipeline's too; pyright reads the e2e pipelines."""
        user = tmp_path / "user.py"
        user.write_text(
            "from typing import Any, List\n"
            "from typing_extensions import override\n"
            "from reflowfy import PushPipeline, RuntimeParams\n"
            "class Mine(PushPipeline[RuntimeParams]):\n"
            "    @override\n"
            "    def define_source(\n"
            "        self, records: List[Any], runtime_params: RuntimeParams\n"
            "    ) -> List[Any]:\n"
            "        return records\n"
        )
        report, _, status = mypy.api.run(["--strict", "--follow-imports=silent", str(user)])
        assert status == 0, report

    def test_a_pipeline_that_is_not_pushed_to_has_no_records_to_give(self) -> None:
        source = {"define_source": lambda self, records, runtime_params: []}
        with pytest.raises(TypeError, match=r"must be def define_source\(self, runtime_params\)"):
            type("NotPushed", (_Sender,), source)()

    def test_a_description_is_of_no_records(self) -> None:
        described = pipeline_registry.get(_Checked.name).describe_source()
        assert described is not None and described["config"]["data"] == "0 items"


class TestStarting:
    """The target's own check sees the records, not a placeholder."""

    def test_start_pipeline_validates_the_real_records(self) -> None:
        with collect_starts() as buffer:
            start_pipeline(_Checked.name, records=[{"id": 1}])  # was refused: [None]
            with pytest.raises(PipelineStartError, match="record 2: not an object"):
                start_pipeline(_Checked.name, records=[{"id": 1}, 5])
        assert len(buffer.requests) == 1

    def test_the_check_sees_the_records_as_the_child_gets_them(self) -> None:
        class _Marks(_Checked):
            name = "ut_push_source_marks"

            def validate_parameters(self, runtime_params: Any) -> List[str]:
                (record,) = runtime_params["records"]
                record["seen"] = True
                return [] if "1" in record else ["no '1'"]

        mine: Dict[Any, Any] = {1: "a"}
        with collect_starts():
            start_pipeline(_Marks.name, records=[mine])
        assert mine == {1: "a"}

    async def test_the_targets_check_runs_off_the_event_loop(self) -> None:
        threads: List[Any] = []

        class _Where(_Checked):
            name = "ut_push_source_where"

            def validate_parameters(self, runtime_params: Any) -> List[str]:
                threads.append(threading.current_thread())
                return []

        with collect_starts():
            await pipeline_destination(_Where.name).send([{"id": 1}])
        assert threads and threading.current_thread() not in threads

    async def test_pipeline_destination_validates_them_when_it_sends(self) -> None:
        destination = pipeline_destination(_Checked.name)  # was refused when built
        with collect_starts() as buffer:
            await destination.send([{"id": 1}])
            with pytest.raises(PipelineStartError, match="record 1: not an object"):
                await destination.send([5])
        assert [r.records for r in buffer.requests] == [[{"id": 1}]]

    @pytest.mark.parametrize("retry", [True, False])
    async def test_refused_records_reach_no_other_destination(self, retry: bool) -> None:
        written = _Written({})
        destination = await _resolved(
            [written, pipeline_destination(_WithHeader.name)], [{"id": 1}]
        )
        send = destination.send_with_retry if retry else destination.send
        with pytest.raises(PipelineStartError, match="no header record"):
            await send([{"id": 1}], {})
        assert written.records == []

    async def test_a_trial_slice_of_a_limited_job_is_not_what_is_checked(self) -> None:
        """A rate-limited job resolves its destination for its first records, then for all
        of them once it knows it cannot be sent in slices: only those are its records."""
        records = [{"id": n, "header": n == 9} for n in range(10)]
        written = _Written({})

        class _Pipe(_Sender):
            name = "ut_push_source_limited"

            def define_transformations(self, records: Any, runtime_params: Any) -> Any:
                return [_as_is]

            def define_destination(self, records: Any, runtime_params: Any) -> Any:
                return [written, pipeline_destination(_WithHeader.name)]

        slices = WorkerExecutor._slices(10, 30.0, first=True)
        _, sent, _, destination = await run_job_records_async(
            StaticSource(records), pipeline_registry.get(_Pipe.name), {}, slices=slices
        )
        with collect_starts() as buffer:
            await destination.send_with_retry(sent, {})
        assert [r.records for r in buffer.requests] == [records] == [written.records]

    async def test_records_dedup_left_are_checked_before_any_send(self) -> None:
        records = [{"id": n, "header": n == 1} for n in range(2)]
        written = _Written({})
        destination = await _resolved([written, pipeline_destination(_WithHeader.name)], records)
        with pytest.raises(PipelineStartError, match="no header record"):
            await destination.send_with_retry(records[:1], {})
        assert written.records == []

    async def test_an_optional_one_that_refuses_does_not_fail_the_job(self) -> None:
        child = pipeline_destination(_WithHeader.name)
        records = [{"id": 1}]
        destination = await _resolved(
            fan_out(console_destination(), child, optional=[child]), records
        )
        with collect_starts() as buffer:
            await destination.send_with_retry(records, {})
        assert destination.failed_optional and buffer.requests == []

    @pytest.mark.parametrize("child", [_WithHeader.name, "ut_push_source_raises"])
    @pytest.mark.parametrize("optional", [True, False])
    def test_the_toolkit_treats_an_optional_one_as_the_worker_does(
        self, optional: bool, child: str
    ) -> None:
        class _Raises(_Checked):
            name = "ut_push_source_raises"

            def validate_parameters(self, runtime_params: Any) -> List[str]:
                return [r["missing"] for r in runtime_params["records"]]

        class _Pipe(_Sender):
            name = f"ut_push_source_toolkit_{optional}_{child}"

            def define_destination(self, records: Any, runtime_params: Any) -> Any:
                target = pipeline_destination(child)
                chosen = [target] if optional else []
                return fan_out(console_destination(), target, optional=chosen)

        result = run_pipeline(_Pipe.name)
        assert result.ok is optional and result.started_pipelines == []

    def test_a_test_that_supplies_the_jobs_is_not_refused_for_a_placeholder(self) -> None:
        assert run_pipeline(_Checked.name, jobs=[[{"id": 1}]]).ok


class TestPlanning:
    def test_a_source_is_split_with_its_jobs_own_params(self) -> None:
        source = id_based_api_source(API, "/{{ tenant }}/{id}")
        planned = list(plan_slices(job(source, ids=["a", "b"]), {"tenant": "t"}))
        assert [p.source.config["ids"] for p in planned] == [["a", "b"]]  # was no job at all


class TestWholeRecordsWhereAValueBelongs:
    def test_the_api_source_refuses_one(self) -> None:
        with pytest.raises(SourceContractError, match=r"id 2 of 3 .*keys: data") as refused:
            list(id_based_api_source(API, "/users/{id}", ids=["x", *WHOLE]).split({}))
        assert "[r['data']['id'] for r in records]" in str(refused.value) and "friend" not in str(
            refused.value
        )

    @pytest.mark.parametrize(
        "wrap",
        [
            lambda terms: terms,
            lambda terms: {"terms": {"id": tuple(terms["terms"]["id"])}},
            lambda terms: {"bool": {"filter": [{"term": {"x": 1}}, terms]}},
            lambda terms: {"bool": {"filter": (terms,)}},
            lambda terms: {"match_all": {}, "aggs": {"c": {"filter": terms}}},
        ],
    )
    def test_elasticsearch_terms_refuse_one(self, wrap: Any) -> None:
        query = {"query": wrap({"terms": {"id": ["x", *WHOLE]}})}
        with pytest.raises(SourceContractError, match=r"terms on 'id': value 2 of 3 .*keys: data"):
            elastic_source(url="http://es:9200", index="i", base_query=query)

    @pytest.mark.parametrize(
        "query",
        [
            {"query": {"terms": {"id": ["a", 1], "boost": 2.0}}},
            {"query": {"terms": {"id": {"index": "users", "id": "2", "path": "ids"}}}},
            {"query": {"script_score": {"script": {"params": {"terms": {"w": [{"t": 1}]}}}}}},
            {"query": {"percolate": {"field": "q", "document": {"terms": {"a": [{"b": 1}]}}}}},
            {"aggs": {"by": {"terms": {"field": "customer"}}}},
            {"aggs": {"by": {"terms": {"script": "1", "order": [{"_count": "desc"}]}}}},
            {"aggs": {"by": {"terms": {"field": "c", "order": [{"_count": "desc"}]}}}},
        ],
    )
    def test_other_terms_are_left_alone(self, query: Dict[str, Any]) -> None:
        assert elastic_source(url="http://es:9200", index="i", base_query=query)
