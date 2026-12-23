"""``record_key``: which field of a pushed record is the key ``define_source`` fetches with.

A pipeline that sends to another one (``pipeline_destination``) pushes whole records,
``{"data": {"id": ...}}``. They reached the child's source as if they were ids: the API
source asked for ``/users/{'data': ...}``, a 404 that is skipped, and Elasticsearch read
every key and value in a record as a term.
"""

import json
from types import SimpleNamespace
from typing import Any, Dict, List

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
from reflowfy.execution.content_dedup import compute_record_hash
from reflowfy.execution.job_runner import (
    plan_slices,
    resolve_destination_async,
    run_job_records_async,
)
from reflowfy.sources.base import SourceContractError
from reflowfy.sources.static import StaticSource
from reflowfy.testing import run_pipeline
from reflowfy.testing.diff import REDACTED
from reflowfy.testing.fixtures import record_fixture
from reflowfy.worker.executor import WorkerExecutor

WHOLE = [{"data": {"id": "a", "friend": "b"}}, {"data": {"id": "c"}}]
API = "https://api.test"


class _Keyed(PushPipeline[RuntimeParams]):
    name = "ut_record_key"
    records_per_job = 1
    record_key = "data.id"

    def define_source(self, runtime_params: Any) -> Any:
        return mock_source([{"key": k} for k in runtime_params["pushed_keys"]])

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return console_destination()


class _Sender(AbstractPipeline[RuntimeParams]):
    name = "ut_record_key_sender"

    def define_source(self, runtime_params: Any) -> Any:
        return mock_source([{"id": "a"}, {"id": "c"}])

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return pipeline_destination(_Keyed.name)


class _Checked(_Keyed):
    """Reads the pushed records in its own ``validate_parameters``."""

    name = "ut_record_key_checked"
    record_key = None

    def define_source(self, runtime_params: Any) -> Any:
        return mock_source(runtime_params["pushed_records"])

    def validate_parameters(self, runtime_params: Any) -> List[str]:
        errors = super().validate_parameters(runtime_params)
        records = runtime_params.get("records") or []
        bad = [i for i, r in enumerate(records, 1) if not isinstance(r, dict)]
        return errors + [f"record {i}: not an object" for i in bad]


class _WithHeader(_Checked):
    """Its check is about the pushed records together: one of them must be the header."""

    name = "ut_record_key_header"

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


@transformation("ut_record_key_as_is", per_record=True)
def _as_is(record: Any, runtime_params: Any) -> Any:
    return record


async def _resolved(chosen: Any, records: List[Any]) -> Any:
    pipeline = SimpleNamespace(name="p", define_destination=lambda records, params: chosen)
    return (await resolve_destination_async(pipeline, records, {}))[1]


def _keyed() -> Any:
    return pipeline_registry.get(_Keyed.name)


class TestKeys:
    def test_what_another_pipeline_sends_reaches_define_source_as_plain_keys(self) -> None:
        (request,) = run_pipeline(_Sender.name).started_pipelines
        assert request.records == [{"data": {"id": "a"}}, {"data": {"id": "c"}}]

        child = run_pipeline(_Keyed.name, records=request.records)

        assert [j.params["pushed_keys"] for j in child.jobs] == [["a"], ["c"]]
        assert [j.params["pushed_records"] for j in child.jobs] == [[r] for r in request.records]
        assert [r["data"]["key"] for r in child.records] == ["a", "c"]

    def test_a_plain_value_is_its_own_key(self) -> None:
        assert _keyed().keys_of([7, "x", {"data": {"id": 8}}]) == [7, "x", 8]

    @pytest.mark.parametrize(
        ("records", "message"),
        [
            ([{"data": {"id": 1}}, {"id": "s3cret"}], r"2 of 2.*'data.id' is missing \(keys: id\)"),
            ([{"data": {"id": None}}], "1 of 1: its record_key 'data.id' is NoneType"),
            ([{"data": {"id": {"x": 1}}}], "is dict"),
            ([[1, 2]], r"is list$"),
        ],
    )
    def test_a_record_without_a_key_is_refused_before_the_run(
        self, records: List[Any], message: str
    ) -> None:
        with pytest.raises(ValueError, match=message) as refused:
            run_pipeline(_Keyed.name, records=records)
        assert "s3cret" not in str(refused.value)

    def test_a_description_has_the_empty_keys(self) -> None:
        assert _keyed().describe_params()["pushed_keys"] == []
        assert "pushed_keys" not in pipeline_registry.get(_Checked.name).describe_params()

    def test_the_keys_only_say_which_slice_a_job_is(self) -> None:
        def hashed(params: Dict[str, Any]) -> Any:
            return compute_record_hash("p", {"id": 1}, console_destination(), params)

        assert hashed({"pushed_keys": [1]}) == hashed({"pushed_keys": [1, 2]})


class TestDeclaration:
    @pytest.mark.parametrize("key", ["", 5])
    def test_a_record_key_must_name_a_field(self, key: Any) -> None:
        with pytest.raises(TypeError, match="record_key must be the name of a field"):
            type("Bad", (_Keyed,), {"record_key": key})

    def test_a_record_key_without_define_source_is_refused(self) -> None:
        class _Unused(PushPipeline[RuntimeParams]):
            record_key = "id"

            def define_transformations(self, records: Any, runtime_params: Any) -> Any:
                return []

            def define_destination(self, records: Any, runtime_params: Any) -> Any:
                return console_destination()

        with pytest.raises(ValueError, match="sets record_key but no define_source"):
            _Unused()


class TestStarting:
    """The target's own check sees the records, not a placeholder."""

    def test_start_pipeline_validates_the_real_records(self) -> None:
        with collect_starts() as buffer:
            start_pipeline(_Checked.name, records=[{"id": 1}])  # was refused: [None]
            with pytest.raises(PipelineStartError, match="record 2: not an object"):
                start_pipeline(_Checked.name, records=[{"id": 1}, 5])
            with pytest.raises(PipelineStartError, match="its record_key 'data.id' is missing"):
                start_pipeline(_Keyed.name, records=[{"id": 1}])
        assert len(buffer.requests) == 1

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
        destination = await _resolved([written, pipeline_destination(_Keyed.name)], [{"id": 1}])
        send = destination.send_with_retry if retry else destination.send
        with pytest.raises(PipelineStartError, match="record 1 of 1: its record_key"):
            await send([{"id": 1}], {})
        assert written.records == []

    async def test_a_trial_slice_of_a_limited_job_is_not_what_is_checked(self) -> None:
        """A rate-limited job resolves its destination for its first records, then for all
        of them once it knows it cannot be sent in slices: only those are its records."""
        records = [{"id": n, "header": n == 9} for n in range(10)]
        written = _Written({})

        class _Pipe(_Sender):
            name = "ut_record_key_limited"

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
        child = pipeline_destination(_Keyed.name)
        records = [{"id": 1}]
        destination = await _resolved(
            fan_out(console_destination(), child, optional=[child]), records
        )
        with collect_starts() as buffer:
            await destination.send_with_retry(records, {})
        assert destination.failed_optional and buffer.requests == []

    def test_a_test_that_supplies_the_jobs_is_not_refused_for_a_placeholder(self) -> None:
        assert run_pipeline(_Checked.name, jobs=[[{"id": 1}]]).ok


class TestFixtures:
    @pytest.mark.parametrize("field", ["data.id", "data"])
    def test_a_redacted_key_is_masked_in_the_keys_too(self, field: str) -> None:
        fixture = record_fixture(
            _Keyed.name, params={"records": [{"data": {"id": "a@b.c"}}]}, redact_fields=[field]
        )
        assert fixture.job_params[0]["pushed_keys"] == [REDACTED]
        assert "a@b.c" not in json.dumps([fixture.job_params, fixture.params])

    def test_other_keys_are_saved_as_they_are(self) -> None:
        records = [{"data": {"id": 7, "email": "a@b.c"}}]
        fixture = record_fixture(_Keyed.name, params={"records": records}, redact_fields=["email"])
        assert fixture.job_params[0]["pushed_keys"] == [7]

    def test_keys_attached_without_their_records_are_masked(self) -> None:
        class _Own(_Keyed):
            name = "ut_record_key_own_jobs"

            def define_jobs(self, runtime_params: Any) -> Any:
                yield job([{"id": 1}], pushed_keys=["a@b.c"])

        fixture = record_fixture(
            _Own.name, params={"records": [{"data": {"id": "a@b.c"}}]}, redact_fields=["data.id"]
        )
        assert fixture.job_params[0]["pushed_keys"] == [REDACTED]


class TestPlanning:
    def test_a_source_is_split_with_its_jobs_own_params(self) -> None:
        source = id_based_api_source(API, "/{{ tenant }}/{id}")
        planned = list(plan_slices(job(source, pushed_keys=["a", "b"]), {"tenant": "t"}))
        assert [p.source.config["ids"] for p in planned] == [["a", "b"]]  # was no job at all


class TestWholeRecordsWhereAValueBelongs:
    def test_the_api_source_refuses_one(self) -> None:
        with pytest.raises(SourceContractError, match=r"id 2 of 3 .*keys: data") as refused:
            list(id_based_api_source(API, "/users/{id}", ids=["x", *WHOLE]).split({}))
        assert "record_key" in str(refused.value) and "friend" not in str(refused.value)

    def test_the_api_source_takes_the_keys_by_itself(self) -> None:
        source = id_based_api_source(API, "/users/{id}")
        (planned,) = source.split({"pushed_records": WHOLE, "pushed_keys": ["a", "c"]})
        assert planned.config["ids"] == ["a", "c"]

    @pytest.mark.parametrize(
        "wrap",
        [
            lambda terms: terms,
            lambda terms: {"terms": {"id": tuple(terms["terms"]["id"])}},
            lambda terms: {"bool": {"filter": [{"term": {"x": 1}}, terms]}},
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
            {"aggs": {"by": {"terms": {"field": "customer"}}}},
            {"aggs": {"by": {"terms": {"script": "1", "order": [{"_count": "desc"}]}}}},
            {"aggs": {"by": {"terms": {"field": "c", "order": [{"_count": "desc"}]}}}},
        ],
    )
    def test_other_terms_are_left_alone(self, query: Dict[str, Any]) -> None:
        assert elastic_source(url="http://es:9200", index="i", base_query=query)
