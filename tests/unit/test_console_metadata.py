"""What the console reads about a pipeline and a job: each step's mode, the source and the
destination, the end-of-run hook (``AbstractPipeline.to_dict``), a source's ``describe``,
the job's ``destination_type`` and the time of each retried error."""

from datetime import datetime
from typing import Any, Dict, List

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
    assert meta["has_end_hook"] is False


class _Nameless(_Opaque):
    name = "console_meta_nameless"

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return [object()]  # not a step: no name to list


def test_a_step_list_that_cannot_be_read_is_empty() -> None:
    assert _Nameless().to_dict()["steps"] == []


def test_the_end_hooks_are_the_ones_the_manager_fires() -> None:
    from reflowfy.core.abstract_pipeline import END_HOOKS
    from reflowfy.reflow_manager.lifecycle import HOOK_NAMES, defines_end_hook

    assert sorted(END_HOOKS) == sorted(HOOK_NAMES.values())
    for pipeline in (_Described(), _Opaque()):
        assert pipeline.has_end_hook() is defines_end_hook(pipeline)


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
    entry = _history_entry(KeyError("k"))

    assert (entry["type"], entry["message"]) == ("KeyError", "'k'")
    assert datetime.fromisoformat(entry["at"]).tzinfo is None  # naive UTC, as stored
