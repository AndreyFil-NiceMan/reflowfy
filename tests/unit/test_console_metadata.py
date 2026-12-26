"""What the console reads about a pipeline and a job: each step's mode, the source and the
destination, the end-of-run hook (``AbstractPipeline.to_dict``), a source's ``describe``,
the job's ``destination_type`` and the time of each retried error."""

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Any, Dict, List

import pytest

from reflowfy.core.abstract_pipeline import AbstractPipeline
from reflowfy.core.push_pipeline import PushPipeline
from reflowfy.core.runtime_params import RuntimeParams
from reflowfy.core.secrets import secret
from reflowfy.destinations.api import api_destination
from reflowfy.destinations.console import ConsoleDestination, console_destination
from reflowfy.destinations.decorators import destination
from reflowfy.destinations.fan_out import fan_out
from reflowfy.sources.base import BaseSource
from reflowfy.sources.static import StaticSource
from reflowfy.transformations.decorators import transformation
from reflowfy.worker.job_stats import JobStats, destination_type
from reflowfy.worker.job_store import _history_entry


@transformation
def meta_sync_step(records: List[Any], params: Any) -> List[Any]:
    return records


@transformation
async def meta_async_step(records: List[Any], params: Any) -> List[Any]:
    return records


@transformation(per_record=True)
async def meta_per_record_step(record: Any, params: Any) -> Any:
    return record


@transformation(per_record=True)
def meta_sync_per_record_step(record: Any, params: Any) -> Any:
    return record


@destination(per_record=True)
def meta_router(record: Any, params: Any) -> Any:
    return console_destination()


class _Described(AbstractPipeline[RuntimeParams]):
    name = "console_meta_described"

    def define_source(self, runtime_params: Any) -> Any:
        return StaticSource([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return [meta_sync_step, meta_async_step(), meta_per_record_step, meta_sync_per_record_step]

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return [console_destination(), meta_router]

    def on_execution_failed(self, summary: Any, runtime_params: Any) -> None:
        pass


class _Opaque(AbstractPipeline[RuntimeParams]):
    """Nothing can be told without a run."""

    name = "console_meta_opaque"

    def define_source(self, runtime_params: Any) -> Any:
        return StaticSource(runtime_params["ids"])  # a parameter only a run has

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        raise RuntimeError("needs records")

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        raise RuntimeError("needs records")


class _NoDestination(AbstractPipeline[RuntimeParams]):
    name = "console_meta_no_destination"

    def define_source(self, runtime_params: Any) -> Any:
        return [{"id": 1}]  # a list, used verbatim

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return None


class _NotASource:
    """define_source returned something with no describe (a duck-typed source)."""

    def fetch(self, runtime_params: Any, limit: Any = None) -> List[Any]:
        return []


class _Duck(_NoDestination):
    name = "console_meta_duck"

    def define_source(self, runtime_params: Any) -> Any:
        return _NotASource()


class _Pushed(PushPipeline[RuntimeParams]):
    name = "console_meta_pushed"
    records_per_job = 25

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return console_destination()


class _PushedKeys(_Pushed):
    name = "console_meta_pushed_keys"

    def define_source(self, runtime_params: Any) -> Any:
        return StaticSource(list(runtime_params.get("pushed_records") or []))


def test_a_pipeline_says_how_each_step_runs_and_what_it_reads_and_writes() -> None:
    meta = _Described().to_dict()

    assert meta["steps"] == [
        {"name": "meta_sync_step", "mode": "sync"},
        {"name": "meta_async_step", "mode": "async"},
        {"name": "meta_per_record_step", "mode": "per_record"},
        {"name": "meta_sync_per_record_step", "mode": "per_record"},
    ]
    assert meta["transformations"] == [s["name"] for s in meta["steps"]]
    assert meta["source"] == {"type": "StaticSource", "config": {"records": "2 items"}}
    assert meta["destination"] == {"type": "ConsoleDestination, meta_router"}
    assert meta["has_end_hook"] is True


def test_what_cannot_be_told_without_a_run_is_none() -> None:
    meta = _Opaque().to_dict()

    assert meta["steps"] == [] and meta["transformations"] == []
    assert meta["source"] is None and meta["destination"] is None
    assert meta["has_end_hook"] is False and meta["end_hooks"] == []
    assert meta["computes_rate_limit"] is False and meta["computes_record_rate_limit"] is False


class _Computed(_Opaque):
    name = "console_meta_computed"
    rate_limit = 5

    def define_rate_limit(self, runtime_params: Any) -> Any:
        return 100

    def on_execution_failed(self, summary: Any, runtime_params: Any) -> None: ...


def test_a_limit_worked_out_for_each_run_and_the_hooks_defined_are_said() -> None:
    meta = _Computed().to_dict()

    # The attribute is not what a run gets, so the console must not claim it.
    assert meta["computes_rate_limit"] is True and meta["computes_record_rate_limit"] is False
    assert meta["has_end_hook"] is True and meta["end_hooks"] == ["on_execution_failed"]


class _Nameless(_Opaque):
    name = "console_meta_nameless"

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return [object()]  # not a step: no name to list


def test_a_step_list_that_cannot_be_read_is_empty() -> None:
    assert _Nameless().to_dict()["steps"] == []


def test_the_end_hooks_are_the_ones_the_manager_fires() -> None:
    from reflowfy.reflow_manager.lifecycle import HOOK_NAMES

    assert HOOK_NAMES == {
        "completed": "on_execution_complete",
        "failed": "on_execution_failed",
        "cancelled": "on_execution_cancelled",
    }


def test_an_object_that_is_no_pipeline_overrides_only_the_hooks_it_has() -> None:
    from reflowfy.core.abstract_pipeline import overrides

    class Duck:
        def on_execution_failed(self) -> None: ...

    assert overrides(Duck(), "on_execution_failed")
    assert not overrides(Duck(), "on_execution_complete")
    assert not overrides(None, "on_execution_complete")
    assert not overrides(_Opaque(), "define_rate_limit")


def test_a_list_source_a_duck_source_and_no_destination() -> None:
    assert _NoDestination().to_dict()["source"] == {
        "type": "list",
        "config": {"records": "1 items"},
    }
    assert _NoDestination().describe_destination() is None
    assert _Duck().describe_source() is None


def test_a_push_pipeline_reads_its_pushed_records_unless_they_are_keys() -> None:
    assert _Pushed().to_dict()["source"] == {
        "type": "pushed records",
        "config": {"records_per_job": 25},
    }
    assert _PushedKeys().describe_source() == {
        "type": "StaticSource",
        "config": {"records": "0 items"},
    }
    assert _Pushed().describe_destination() == {"type": "ConsoleDestination"}


class _Secretive(BaseSource):
    secret_fields = ("password",)

    def __init__(self, password: str, url: str, when: Any) -> None:
        super().__init__({"password": password, "url": url, "when": when, "ids": (1, 2, 3)})

    def fetch(self, runtime_params: Dict[str, Any], limit: Any = None) -> List[Any]:
        return []

    def health_check(self) -> bool:
        return True


def test_a_source_describes_its_settings_without_credentials(monkeypatch: Any) -> None:
    monkeypatch.setenv("META_PW", "hunter2")
    source = _Secretive(secret("META_PW"), "postgresql://u:pw@db/x", datetime(2026, 1, 2))

    described = source.describe()

    assert described["type"] == "_Secretive"
    shown = described["config"]
    assert "hunter2" not in str(shown) and ":pw@" not in str(shown)
    assert shown["ids"] == "3 items"
    assert shown["when"] == "2026-01-02 00:00:00"  # not JSON: as text


async def test_a_job_names_the_destination_it_sent_to() -> None:
    assert destination_type(console_destination()) == "ConsoleDestination"

    routed = fan_out(console_destination(), api_destination(url="http://h/x"))
    assert destination_type(routed) == "FanOut"  # nothing routed yet
    await routed.route([{"id": 1}], {})
    assert destination_type(routed) == "ApiDestination, ConsoleDestination"

    stats = JobStats()
    assert "destination_type" not in stats.to_dict()
    stats.destination_type = destination_type(ConsoleDestination())
    assert stats.to_dict()["destination_type"] == "ConsoleDestination"


def test_each_retried_error_says_when_it_failed() -> None:
    entry = _history_entry(KeyError("k"), "2026-12-20T10:00:00.123000", JobStats())

    assert entry == {"type": "KeyError", "message": "'k'", "at": "2026-12-20T10:00:00.123000"}
    # Without the database's time the entry says nothing rather than this clock.
    assert "at" not in _history_entry(KeyError("k"), None, JobStats())


class _NestedLists(BaseSource):
    def __init__(self, ids: List[int], must: List[Any]) -> None:
        super().__init__({"params": {"ids": ids}, "query": {"bool": {"must": must}}})

    def fetch(self, runtime_params: Dict[str, Any], limit: Any = None) -> List[Any]:
        return []

    def health_check(self) -> bool:
        return True


def test_a_long_list_deep_in_the_settings_is_shown_by_its_length() -> None:
    """A SQL source's ``params={"ids": [...]}`` held 100 000 ids, and every GET /pipelines
    returned them all; a short list (an Elasticsearch ``bool.must``) stays readable."""
    must = [{"term": {"status": "active"}}, {"terms": {"region": ["eu", "us"]}}]
    shown = _NestedLists(list(range(100_000)), must).describe()["config"]

    assert shown["params"] == {"ids": "100000 items"}
    assert shown["query"] == {"bool": {"must": must}}


def test_twenty_items_are_shown_and_twenty_one_are_counted() -> None:
    def ids(n: int) -> Any:
        return _NestedLists(list(range(n)), []).describe()["config"]["params"]["ids"]

    assert ids(20) == list(range(20))
    assert ids(21) == "21 items"


class _CountsHooks(AbstractPipeline[RuntimeParams]):
    name = "console_meta_counts_hooks"
    config = {"password": "hunter2", "region": "eu"}
    calls: Dict[str, int] = {"source": 0, "transformations": 0, "destination": 0}

    def define_source(self, runtime_params: Any) -> Any:
        type(self).calls["source"] += 1
        return StaticSource([{"id": 1}])

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        type(self).calls["transformations"] += 1
        return [meta_sync_step]

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        type(self).calls["destination"] += 1
        return console_destination()

    def health_check(self) -> bool:
        return True


def test_the_pipelines_code_is_described_once_per_process() -> None:
    """Every GET /pipelines (the console polls it) used to call each pipeline's hooks
    again, which may connect or read a secret."""
    pipeline = _CountsHooks()
    _CountsHooks.calls = {"source": 0, "transformations": 0, "destination": 0}
    first = pipeline.to_dict()
    first["steps"].append({"name": "changed by a caller", "mode": "sync"})

    second = pipeline.to_dict()

    assert _CountsHooks.calls == {"source": 1, "transformations": 1, "destination": 1}
    assert second["steps"] == [{"name": "meta_sync_step", "mode": "sync"}]  # a copy each time
    assert second["source"] is not None and second["source"]["type"] == "StaticSource"


def test_the_managers_pipeline_list_hides_credentials_in_config() -> None:
    """The manager's GET /pipelines and /pipelines/{name} serve ``to_dict``: its config is
    redacted there as on the API."""
    from reflowfy.reflow_manager.app import get_pipeline, list_pipelines

    listed = next(p for p in list_pipelines() if p["name"] == _CountsHooks.name)
    one = get_pipeline(_CountsHooks.name)

    for served in (listed, one):
        assert "hunter2" not in str(served)
        assert served["config"]["region"] == "eu"


def test_the_pipeline_routes_run_in_the_threadpool_not_on_the_event_loop() -> None:
    """to_dict calls the pipelines' own hooks (once each), which may block: an ``async def``
    route ran them on the event loop every other request waits on. Every route of either
    service that describes a pipeline is a plain ``def``, wherever it is mounted."""
    import ast
    import inspect
    import textwrap

    from fastapi.routing import APIRoute

    from reflowfy.api.app import create_app
    from reflowfy.reflow_manager.app import app as manager

    pipelines = {"pipeline", "p", "pipeline_obj"}  # the receivers of a pipeline's to_dict()

    def describes_a_pipeline(fn: Any) -> bool:
        tree = ast.parse(textwrap.dedent(inspect.getsource(fn)))
        return any(
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "to_dict"
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id in pipelines
            for node in ast.walk(tree)
        )

    describing = {
        f"{name} {route.path}": route.endpoint
        for name, app in (("api", create_app()), ("manager", manager))
        for route in app.routes
        if isinstance(route, APIRoute) and describes_a_pipeline(route.endpoint)
    }

    assert {
        "api /pipelines",
        "manager /pipelines",
        "manager /pipelines/{pipeline_name}",
        "manager /stats/pipelines/{pipeline_name}",
    } <= set(describing)
    assert not [path for path, fn in describing.items() if inspect.iscoroutinefunction(fn)]


class _FailsToDescribe(AbstractPipeline[RuntimeParams]):
    name = "console_meta_fails_to_describe"
    calls = 0

    def define_source(self, runtime_params: Any) -> Any:
        type(self).calls += 1
        raise ConnectionError("db down")  # a source that connects while it is built

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return console_destination()

    def health_check(self) -> bool:
        return True


def test_a_source_that_cannot_be_described_is_tried_once_per_process(caplog: Any) -> None:
    """The description is a property of the code: a define_source that connects while it is
    built fails on every call, so it is asked once, not on every console poll, and stays
    "needs a run" (None) until the next start, with the reason logged once at info."""
    caplog.set_level("INFO")
    pipeline = _FailsToDescribe()
    _FailsToDescribe.calls = 0

    assert pipeline.to_dict()["source"] is None
    assert pipeline.to_dict()["source"] is None

    assert _FailsToDescribe.calls == 1
    (logged,) = [r for r in caplog.records if getattr(r, "event", "") == "pipeline_not_describable"]
    assert (logged.levelname, logged.pipeline_name, logged.part, logged.error_type) == (
        "INFO",
        _FailsToDescribe.name,
        "source",
        "ConnectionError",
    )
    assert "db down" not in logged.getMessage()  # the type, not the message


class _DescribeRaises:
    """A duck source whose own describe() fails (a config that is not a dict)."""

    def describe(self) -> Dict[str, Any]:
        raise AttributeError("'str' object has no attribute 'items'")


class _SourceDescribeFails(AbstractPipeline[RuntimeParams]):
    name = "console_meta_source_describe_fails"
    hook_calls = 0

    def define_source(self, runtime_params: Any) -> Any:
        return _DescribeRaises()

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        type(self).hook_calls += 1
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return console_destination()

    def health_check(self) -> bool:
        return True


def test_a_source_whose_describe_raises_is_not_describable_not_a_failed_list(
    caplog: Any,
) -> None:
    """Only the hooks used to be guarded: a describe() that raised escaped to_dict, and
    every GET /pipelines answered 500 for the whole list, on every poll."""
    caplog.set_level("INFO")
    pipeline = _SourceDescribeFails()

    assert pipeline.to_dict()["source"] is None
    assert pipeline.to_dict()["destination"] == {"type": "ConsoleDestination"}
    (logged,) = [r for r in caplog.records if getattr(r, "event", "") == "pipeline_not_describable"]
    assert (logged.part, logged.error_type) == ("source", "AttributeError")


class _OddDescription:
    """A duck source whose describe() answers something other than a type and settings."""

    def __init__(self, described: Any) -> None:
        self.described = described

    def describe(self) -> Any:
        return self.described


class _SourceDescribedOddly(AbstractPipeline[RuntimeParams]):
    name = "console_meta_source_described_oddly"
    described: Any = None

    def define_source(self, runtime_params: Any) -> Any:
        return _OddDescription(type(self).described)

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return console_destination()

    def health_check(self) -> bool:
        return True


@pytest.mark.parametrize(
    "described",
    ["SqlSource", {"config": {}}, {"type": "Mine", "config": ["a"]}],
)
def test_a_source_described_in_another_shape_is_not_describable(
    caplog: Any, described: Any
) -> None:
    """GET /pipelines promises a source as a type and its settings (contracts.SourceInfo),
    and the API checks its answer: a describe() of another shape made the whole list a 500.
    It is "not describable", like a describe() that raises."""
    caplog.set_level("INFO")
    _SourceDescribedOddly.described = described

    assert _SourceDescribedOddly().describe_source() is None
    (logged,) = [r for r in caplog.records if getattr(r, "event", "") == "pipeline_not_describable"]
    assert (logged.part, logged.error_type) == ("source", "TypeError")


def test_a_source_described_without_settings_keeps_its_type() -> None:
    _SourceDescribedOddly.described = {"type": "Mine", "config": None}

    assert _SourceDescribedOddly().describe_source() == {"type": "Mine", "config": None}


def test_the_transformation_names_come_from_the_one_description() -> None:
    """get_transformation_names reads the description worked out once per process: it
    used to call define_transformations again, and log a failure again, on every call."""
    pipeline = _SourceDescribeFails()
    _SourceDescribeFails.hook_calls = 0

    assert pipeline.get_transformation_names() == []
    assert pipeline.get_transformation_names() == []
    pipeline.to_dict()

    assert _SourceDescribeFails.hook_calls == 1


class _SlowToDescribe(AbstractPipeline[RuntimeParams]):
    name = "console_meta_slow_to_describe"
    calls = 0

    def define_source(self, runtime_params: Any) -> Any:
        type(self).calls += 1
        time.sleep(0.05)  # long enough for the other requests to arrive meanwhile
        return StaticSource([{"id": 1}])

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return console_destination()

    def health_check(self) -> bool:
        return True


def test_requests_arriving_together_describe_the_pipeline_once() -> None:
    """The pipeline routes run in a threadpool, and the console's first requests to a new
    process arrive together: each used to run the pipeline's hooks."""
    pipeline = _SlowToDescribe()
    _SlowToDescribe.calls = 0
    start = threading.Barrier(8)

    def request() -> Any:
        start.wait()
        return pipeline.to_dict()["source"]

    with ThreadPoolExecutor(8) as pool:
        sources = list(pool.map(lambda _: request(), range(8)))

    assert _SlowToDescribe.calls == 1
    assert all(source is not None and source["type"] == "StaticSource" for source in sources)


@transformation
def meta_reads_its_share(records: List[Any], params: Any) -> List[Any]:
    return records


class _ReadsItsShare(PushPipeline[RuntimeParams]):
    """Its hooks subscript the job's share, as a push pipeline's may: every job has one."""

    name = "console_meta_reads_its_share"

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        assert runtime_params["pushed_records"] == []
        return [meta_reads_its_share]

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        assert runtime_params["pushed_records"] == []
        return console_destination()


def test_a_push_pipeline_is_described_as_an_empty_job() -> None:
    """The steps were described with no pushed_records at all, so a push pipeline whose
    define_transformations reads its share listed no step."""
    meta = _ReadsItsShare().to_dict()

    assert meta["steps"] == [{"name": "meta_reads_its_share", "mode": "sync"}]
    assert meta["transformations"] == ["meta_reads_its_share"]
    assert meta["destination"] == {"type": "ConsoleDestination"}
    assert _ReadsItsShare().get_transformation_names() == ["meta_reads_its_share"]


class _Hangs(AbstractPipeline[RuntimeParams]):
    name = "console_meta_hangs"
    entered = threading.Event()
    release = threading.Event()

    def define_source(self, runtime_params: Any) -> Any:
        type(self).entered.set()
        type(self).release.wait(10)
        return StaticSource([{"id": 1}])

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return console_destination()

    def health_check(self) -> bool:
        return True


def test_a_pipeline_whose_hook_hangs_holds_up_only_its_own_description() -> None:
    hanging = threading.Thread(target=_Hangs().to_dict, daemon=True)
    hanging.start()
    try:
        assert _Hangs.entered.wait(5)
        with ThreadPoolExecutor(1) as pool:
            other = pool.submit(_Described().to_dict)
            assert other.result(timeout=5)["source"] is not None  # not behind _Hangs
    finally:
        _Hangs.release.set()
        hanging.join(5)
