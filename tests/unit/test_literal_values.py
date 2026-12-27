"""Record values are data: one put into a query is never run as a template.

A pushed id ``{{ 6*7 }}`` used to reach Elasticsearch as ``42``, and a fetched
``{"$secret": "ENV"}`` was swapped for the worker's environment variable.
"""

import json
from collections import OrderedDict
from contextlib import nullcontext
from types import SimpleNamespace
from typing import Any, Dict, List, NamedTuple

import pytest
from pydantic import ConfigDict, TypeAdapter
from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    Param,
    PushPipeline,
    RuntimeParams,
    literal,
    s3_source,
    secret,
)
from reflowfy.core import literal as literal_module
from reflowfy.core.execution_context import parameter_resolver
from reflowfy.core.literal import LiteralStr, own_records, unmark_records, unmarked
from reflowfy.core.planning import ResolvedPlan
from reflowfy.core.registry import pipeline_registry
from reflowfy.core.secrets import decode_secret_refs, encode_secret_refs, redact_config
from reflowfy.destinations.console import console_destination
from reflowfy.execution.job_runner import run_job_records_async
from reflowfy.factories.source_factory import SourceFactory
from reflowfy.sources.elastic import ElasticSource, elastic_source
from reflowfy.sources.sql import SqlTemplateError, render_sql_template, sql_source
from reflowfy.sources.static import StaticSource
from reflowfy.sources.step_fetch import job_fetches
from reflowfy.worker.executor import WorkerExecutor
from reflowfy.worker.job_stats import JobStats
from reflowfy.worker.parking import ParkPlan

EVIL = "{{ ''.__class__.__name__ }}"
VALUES = ["{{ 6*7 }}", EVIL, "{% x", "{{ pipeline_name }}"]


class Text(str):
    """A str subclass of someone else's."""


class Pair(NamedTuple):
    first: str
    second: str


def term(value: Any) -> ElasticSource:
    return elastic_source(url="http://es", index="c", base_query={"query": {"term": {"id": value}}})


def sent_id(source: ElasticSource, params: Dict[str, Any]) -> Any:
    return source.resolve_parameters(params)["base_query"]["query"]["term"]["id"]


def over_the_wire(source: Any) -> Any:
    """The source as a worker rebuilds it from the job message."""
    return SourceFactory.from_descriptor(json.loads(json.dumps(SourceFactory.serialize(source))))


class TestLiteral:
    def test_only_template_text_is_marked_and_deep(self):
        plain = {"a": ["x", 1, None], "b": ("y",)}
        assert literal(plain) is plain
        marked: Any = literal({"a": ["{{ x }}", "x"], "b": ({"c": "{% y"},), "n": 1})
        assert marked == {"a": ["{{ x }}", "x"], "b": ({"c": "{% y"},), "n": 1}
        assert type(marked["a"][0]) is LiteralStr and type(marked["b"][0]["c"]) is LiteralStr
        assert type(marked["a"][1]) is str

    @pytest.mark.parametrize("value", VALUES)
    def test_a_marked_value_is_sent_as_it_is_on_both_sides_of_the_wire(self, value: str):
        source = term(literal(value))
        assert sent_id(source, {"pipeline_name": "p"}) == value
        assert sent_id(over_the_wire(source), {"pipeline_name": "p"}) == value

    def test_templates_still_render_and_a_param_value_is_not_rendered_again(self):
        assert sent_id(term("{{ id }}"), {"id": 7}) == "7"
        rendered = parameter_resolver.resolve({"q": "{{ id }}"}, {"id": "{{ 6*7 }}"})
        # A slice baked by split() is resolved once more on the worker.
        assert parameter_resolver.resolve(rendered, {}) == {"q": "{{ 6*7 }}"}

    def test_a_marked_string_passes_strict_validation(self):
        adapter = TypeAdapter(Dict[str, str], config=ConfigDict(strict=True))
        assert adapter.validate_python({"a": literal("{{ x }}")})

    def test_records_are_plain_again_for_the_send_and_the_same_objects(self):
        record: Any = literal({"a": "{{ x }}", "b": [{"c": ("{% y", {"d": "{{ z }}"})}], "n": 1})
        untouched, shared = {"a": "x"}, literal({"id": "{{ x }}"})
        record["shared"] = shared
        records = own_records([record, untouched, literal("{{ scalar }}")])
        (sent, *_), before = records, record
        record = records[0]
        unmark_records(records)
        assert sent is not before and type(shared["id"]) is type(before["a"]) is LiteralStr
        del record["shared"]
        assert records[0] is record and records[1] is untouched
        assert record == {"a": "{{ x }}", "b": [{"c": ("{% y", {"d": "{{ z }}"})}], "n": 1}
        first, second = record["b"][0]["c"]
        assert type(record["a"]) is type(first) is type(second["d"]) is str

    def test_a_value_that_holds_itself_is_looked_at_once(self):
        cyclic: Any = {"a": "x"}
        cyclic["me"] = cyclic
        assert literal([cyclic])[0] is cyclic

    def test_plain_records_cost_no_call_per_field(self, monkeypatch: pytest.MonkeyPatch):
        """The walk is 14% of a busy worker: a string without a brace is looked at in place."""
        looked: List[str] = []
        real = literal_module.has_template
        monkeypatch.setattr(
            literal_module, "has_template", lambda text: looked.append(text) or real(text)
        )
        records: List[Any] = [{"id": i, "a": "x", "b": [{"c": "y"}]} for i in range(20)]
        assert literal(records) is records
        assert own_records(records) == records
        unmark_records(records)
        assert looked == []
        assert literal([{"a": "{one"}, {"a": "{{ two"}]) and "{{ two" in looked

    @pytest.mark.parametrize(
        "value",
        [
            "{{ x",
            "a {% x",
            {"{{ key }}": 1},
            {1: {"{% key": None}},
            {("a", ("{{ in a tuple key",)): 1},
            [[], {}, (), [{"a": ({"b": ["x", "{{"]},)}]],
            Text("{{ a str subclass"),
            {Text("{% a str subclass"): 1},
            [Text("plain"), Text("{{ x")],
            OrderedDict(a=OrderedDict(b="{{ x")),
            Pair("a", "{{ x"),
            [LiteralStr("{{ marked already")],
        ],
    )
    def test_template_text_is_found_wherever_it_is(self, value: Any):
        assert literal_module._holds_template(value)
        assert literal_module._holds_template([1, {"deep": [value]}])

    @pytest.mark.parametrize(
        "value",
        [
            None,
            7,
            b"{{ bytes",
            {"{{ a set"},
            "{ {",
            {"{": "{"},
            ["{", "%"],
            Text("{"),
            [Text("x"), {1: 1.5, None: True}],
        ],
    )
    def test_what_holds_no_template_text_is_left_as_it_is(self, value: Any):
        assert not literal_module._holds_template([value])
        assert literal(value) is value

    def test_a_shared_value_is_walked_once_and_still_found(self):
        shared: Any = ["x"]
        for _ in range(60):  # 2 ** 60 lists for a walk that follows every reference
            shared = [shared, shared]
        assert literal(shared) is shared
        cyclic: Any = {"a": "x"}
        cyclic["me"] = [cyclic, "{{ x"]
        assert literal_module._holds_template(cyclic)

    def test_unmarked_gives_the_driver_plain_strings(self):
        values: List[Any] = unmarked([literal("{{ x }}"), 1])
        assert [type(v) for v in values] == [str, int]
        assert unmarked((literal("{{ x }}"), 3)) == ("{{ x }}", 3)


class TestSandbox:
    ESCAPE = "{{ ''.__class__.__mro__ }}"

    def test_a_template_cannot_reach_python_internals(self):
        with pytest.raises(ValueError, match="Not allowed in a template"):
            term(self.ESCAPE).resolve_parameters({})
        with pytest.raises(SqlTemplateError, match="Not allowed in a query template"):
            render_sql_template(f"SELECT {self.ESCAPE}", {})

    def test_a_marked_sql_param_reaches_the_driver_as_a_plain_string(self):
        source = sql_source("sqlite://", "SELECT :v AS v", params={"v": literal("{{ 6*7 }}")})
        bound = source.resolve_parameters({})["params"]["v"]
        assert bound == "{{ 6*7 }}" and type(bound) is str
        assert source.fetch({}) == [{"data": {"v": "{{ 6*7 }}"}}]


class TestSecretsInData:
    def test_a_record_shaped_like_a_secret_is_not_swapped_for_the_variable(self, monkeypatch):
        monkeypatch.setenv("UT_LITERAL_DB", "s3cr3t")
        for value in ({"$secret": "UT_LITERAL_DB"}, {"$literal": {"$secret": "UT_LITERAL_DB"}}):
            records = [{"id": 1, "x": value}]
            assert over_the_wire(StaticSource(records)).fetch({}) == records

    @pytest.mark.parametrize("value", [{"$literal": "{{ 6*7 }}"}, {"$secret": "{{ 6*7 }}"}])
    def test_template_text_inside_such_a_record_is_still_data(self, value):
        assert sent_id(over_the_wire(term(literal(value))), {}) == value

    def test_a_literal_round_trips_and_shows_as_sent(self):
        config = {"q": literal("{{ x }}")}
        encoded = encode_secret_refs(config)
        assert encoded == {"q": {"$literal": "{{ x }}"}}
        decoded = decode_secret_refs(json.loads(json.dumps(encoded)))
        assert decoded == config and type(decoded["q"]) is LiteralStr
        assert redact_config(encoded, ()) == encoded

    def test_a_reference_is_shown_by_name_not_value(self, monkeypatch):
        monkeypatch.setenv("UT_LITERAL_DB", "s3cr3t")
        ref = secret("UT_LITERAL_DB")
        shown = {"$secret": "UT_LITERAL_DB"}
        assert redact_config({"plain": ref, "password": ref}, ()) == {
            "plain": shown,
            "password": shown,
        }
        assert redact_config({"plain": shown, "password": shown}, ())["password"] == shown


class _Collect:
    """A pipeline double that keeps the id its lookup would send."""

    name = "ut_literal_job"

    def __init__(self) -> None:
        self.sent: List[Any] = []

    def define_transformations(self, records: List[Any], params: Dict[str, Any]) -> List[Any]:
        self.sent += [sent_id(term(r["id"]), params) for r in records]
        self.sent += [sent_id(term(params["who"]), params)]
        return []

    def define_destination(self, records: List[Any], params: Dict[str, Any]) -> Any:
        return console_destination()


def test_a_fetched_value_put_into_a_second_lookup_is_data():
    """Inside a job and outside one (``define_jobs``), read at once or lazily."""

    class Rows(StaticSource):
        def fetch(self, runtime_params: Any, limit: Any = None) -> Any:
            return iter(super().fetch(runtime_params, limit))

    for source in (StaticSource([{"id": EVIL}]), Rows([{"id": EVIL}])):
        for scope in (nullcontext(), job_fetches()):
            with scope:
                (row,) = source.fetch({})
            assert sent_id(term(row["id"]), {}) == EVIL


async def test_a_resumed_jobs_records_are_data_in_define_destination():
    class Resumed:
        name = "ut_literal_resumed"

        def define_destination(self, records: List[Any], params: Dict[str, Any]) -> Any:
            sent.extend(sent_id(term(v), params) for v in (records[0]["id"], params["who"]))
            return console_destination()

    sent: List[Any] = []
    plan = ParkPlan(records=[{"id": EVIL}], runtime_params={"who": EVIL}, starts=[])
    worker = WorkerExecutor(database_url="postgresql://x/y")
    _, routed, _, _ = await worker._resume("j", plan, JobStats(), Resumed(), 1)
    assert sent == [EVIL, EVIL] and type(routed[0]["id"]) is str


async def test_records_and_params_of_a_job_are_data_in_its_hooks():
    pipeline = _Collect()
    await run_job_records_async(StaticSource([{"id": v} for v in VALUES]), pipeline, {"who": EVIL})
    assert pipeline.sent == [*VALUES, EVIL]


@pytest.fixture
def push_pipelines():
    class Keys(PushPipeline[RuntimeParams]):
        name = "ut_literal_keys"
        records_per_job = 1

        def define_source(self, runtime_params: Any) -> Any:
            return term(runtime_params["pushed_records"][0]["id"])

        def define_transformations(self, records: Any, runtime_params: Any) -> Any:
            return []

        def define_destination(self, records: Any, runtime_params: Any) -> Any:
            return console_destination()

    class Planned(PushPipeline[RuntimeParams]):
        name = "ut_literal_planned"

        def define_jobs(self, runtime_params: Any) -> Any:
            for record in runtime_params["records"]:
                yield term(record["id"])

        def define_transformations(self, records: Any, runtime_params: Any) -> Any:
            return []

        def define_destination(self, records: Any, runtime_params: Any) -> Any:
            return console_destination()

    yield [Keys(), Planned()]
    for name in (Keys.name, Planned.name):
        pipeline_registry.unregister(name)


def test_a_pushed_value_is_data_in_define_source_and_define_jobs(push_pipelines):
    for pipeline in push_pipelines:
        plan: ResolvedPlan = pipeline.resolve({"records": [{"id": v} for v in VALUES]})
        sources = [getattr(job, "source", job) for job in plan.jobs]
        assert [sent_id(over_the_wire(s), {"pipeline_name": "p"}) for s in sources] == VALUES


def test_a_default_is_the_authors_own_text_and_may_be_a_template():
    class Params(RuntimeParams, total=False):
        index: Annotated[NotRequired[str], Param(default="logs-{{ env }}")]
        env: NotRequired[str]

    class Defaulted(AbstractPipeline[Params]):
        name = "ut_literal_default"

        def define_source(self, runtime_params: Any) -> Any:
            return term(runtime_params["index"])

        def define_transformations(self, records: Any, runtime_params: Any) -> Any:
            return []

        def define_destination(self, records: Any, runtime_params: Any) -> Any:
            return console_destination()

    try:
        plan = Defaulted().resolve({"env": "{{ 6*7 }}"})
        assert sent_id(term(plan.params["index"]), plan.params) == "logs-{{ 6*7 }}"
        given = Defaulted().resolve({"index": "{{ env }}", "env": "x"})
        assert sent_id(term(given.params["index"]), given.params) == "{{ env }}"
    finally:
        pipeline_registry.unregister(Defaulted.name)


class _PlanningCluster:
    """An Elasticsearch whose values, met while planning, look like templates."""

    def __init__(self) -> None:
        self.pages = 0

    def count(self, **kwargs: Any) -> Any:
        return {"count": 0 if "must_not" in str(kwargs) else 3}

    def open_point_in_time(self, **kwargs: Any) -> Any:
        return {"id": "pit"}

    def close_point_in_time(self, **kwargs: Any) -> None: ...

    def field_caps(self, **kwargs: Any) -> Any:
        return {"fields": {"k": {"keyword": {}}}}

    def search(self, body: Any, **kwargs: Any) -> Any:
        if body.get("track_total_hits"):  # a snapshot plan's count
            one_value_each = {"values": {"value": 3}}
            return {"hits": {"total": {"value": 3}, "hits": []}, "aggregations": one_value_each}
        self.pages += 1
        if "aggs" in body:
            buckets = [{"key": {"k": VALUES[0]}, "doc_count": 1}] if self.pages < 3 else []
            agg = {"buckets": buckets, "after_key": {"k": VALUES[0]}}
            return {"aggregations": {"a": agg}, "hits": {"hits": []}}
        hits = [{"_id": "1", "_source": {}, "sort": [VALUES[0]]}] if self.pages < 4 else []
        return {"hits": {"hits": hits}}


@pytest.mark.parametrize("mode", ["composite", "snapshot", "range"])
def test_a_value_read_while_planning_elasticsearch_jobs_is_data(mode, monkeypatch):
    cluster = _PlanningCluster()
    monkeypatch.setattr(ElasticSource, "_get_client", lambda self: cluster)
    query: Dict[str, Any] = {"sort": [{"k": "asc"}]}
    if mode == "composite":
        spec = {"sources": [{"k": {"terms": {"field": "k"}}}]}
        query = {"aggs": {"a": {"composite": spec}}}
    options = {} if mode == "composite" else {"window_mode": mode}
    source = elastic_source(
        url="http://es", index="c", base_query=query, docs_per_job=1, size=1, **options
    )
    jobs = [over_the_wire(sub).resolve_parameters({}) for sub in source.split({})]
    assert len(jobs) > 1
    planned = json.dumps([j.get("window") or j.get("composite_page") for j in jobs])
    assert VALUES[0] in planned and "42" not in planned


def test_an_s3_key_is_data(monkeypatch):
    source = s3_source("b", page_size=1)
    pages = [{"Contents": [{"Key": "in/{{ 6*7 }}.json"}]}]
    paginator = SimpleNamespace(paginate=lambda **kwargs: pages)
    client = SimpleNamespace(get_paginator=lambda name: paginator)
    monkeypatch.setattr(source, "_get_client", lambda: client)
    (job,) = source.split({})
    assert over_the_wire(job).resolve_parameters({})["keys"] == ["in/{{ 6*7 }}.json"]


def test_a_field_name_is_data_too_and_plain_again_for_the_send() -> None:
    [record] = literal([{"{{ 6*7 }}": 1, "b": {"{{ 1 }}": 2}, 3: 4}])
    assert parameter_resolver.resolve({"f": list(record)}, {}) == {"f": ["{{ 6*7 }}", "b", 3]}
    unmark_records([record])
    assert record == {"{{ 6*7 }}": 1, "b": {"{{ 1 }}": 2}, 3: 4}
    assert [type(k) for k in record] == [str, str, int]
    assert type(next(iter(record["b"]))) is str
