"""What a test, a preview and the stats route show of the runs a pipeline starts."""

import json
from datetime import datetime, timezone
from typing import Any, List

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from typer.testing import CliRunner

from reflowfy import AbstractPipeline, RuntimeParams, pipeline_destination, start_pipeline
from reflowfy.cli.main import app
from reflowfy.core.start_buffer import ORIGIN_CALL, ORIGIN_DESTINATION, StartRequest
from reflowfy.destinations.console import ConsoleDestination
from reflowfy.destinations.decorators import destination
from reflowfy.reflow_manager.manager import ReflowManager
from reflowfy.sources.static import StaticSource
from reflowfy.store.models import Base, Execution, PipelineStart
from reflowfy.testing import run_pipeline
from reflowfy.transformations.decorators import transformation
from test_pipeline_starts import PLAIN, PUSH  # type: ignore[import-not-found]

EU = {"region": "eu"}


@transformation
def ask_for_enrichment(records: List[Any], params: Any) -> List[Any]:
    start_pipeline(PUSH, records=[r["id"] for r in records], params=EU)
    return records


@transformation
def ask_then_fail(records: List[Any], params: Any) -> List[Any]:
    raise KeyError("bug")


class _Caller(AbstractPipeline[RuntimeParams]):
    name = "starts_surface_caller"

    def define_source(self, params: Any) -> Any:
        return StaticSource([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: Any, params: Any) -> Any:
        return [ask_for_enrichment]

    def define_destination(self, records: Any, params: Any) -> Any:
        return ConsoleDestination(max_records_display=0)


class _ToPush(AbstractPipeline[RuntimeParams]):
    name = "starts_surface_to_push"

    def define_source(self, params: Any) -> Any:
        return StaticSource([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: Any, params: Any) -> Any:
        return []

    def define_destination(self, records: Any, params: Any) -> Any:
        return pipeline_destination(PUSH, params=EU)


@destination(per_record=True)
def by_parity(record: Any, params: Any) -> Any:
    if record["id"] % 2:
        return ConsoleDestination(max_records_display=0)
    return pipeline_destination(PUSH, params=EU)


class _Routed(AbstractPipeline[RuntimeParams]):
    name = "starts_surface_routed"

    def define_source(self, params: Any) -> Any:
        return StaticSource([{"id": 1}, {"id": 2}, {"id": 4}])

    def define_transformations(self, records: Any, params: Any) -> Any:
        return []

    def define_destination(self, records: Any, params: Any) -> Any:
        return by_parity


class _Failing(_Caller):
    name = "starts_surface_failing"

    def define_transformations(self, records: Any, params: Any) -> Any:
        return [ask_for_enrichment, ask_then_fail]


# ----- reflowfy.testing -----------------------------------------------------------------


def test_a_test_run_reports_what_start_pipeline_asked() -> None:
    result = run_pipeline(_Caller.name)

    assert result.ok, result.error
    assert result.started_pipelines == [
        StartRequest(PUSH, records=[1, 2], params=EU, origin=ORIGIN_CALL)
    ]
    assert result.jobs[0].started_pipelines == result.started_pipelines


@pytest.mark.parametrize("send", [True, False])
def test_a_pipeline_destination_is_reported_although_the_records_are_captured(send: bool) -> None:
    result = run_pipeline(_ToPush.name, send=send)

    assert result.ok, result.error
    assert result.started_pipelines == [
        StartRequest(PUSH, records=[{"id": 1}, {"id": 2}], params=EU, origin=ORIGIN_DESTINATION)
    ]


def test_sent_to_the_real_destination_it_asks_once() -> None:
    result = run_pipeline(_ToPush.name, destination="real")

    assert [r.records for r in result.started_pipelines] == [[{"id": 1}, {"id": 2}]]


def test_records_routed_per_record() -> None:
    result = run_pipeline(_Routed.name)

    assert [r.records for r in result.started_pipelines] == [[{"id": 2}, {"id": 4}]]


def test_a_failed_job_reports_no_start() -> None:
    result = run_pipeline(_Failing.name)

    assert not result.ok
    assert result.started_pipelines == []


# ----- reflowfy test --------------------------------------------------------------------


def _invoke(*args: str) -> Any:
    # Listing mode: tests/unit/test_cli_follow_starts.py runs the starts (the default).
    return CliRunner().invoke(app, ["test", "--no-follow-starts", *args])


@pytest.mark.parametrize("dry_run", [True, False])
def test_the_preview_says_what_would_start(dry_run: bool) -> None:
    args = [_Caller.name, "--no-input"] + (["--dry-run"] if dry_run else [])
    result = _invoke(*args)

    assert result.exit_code == 0, result.output
    assert f"→ would start {PUSH} (2 records, params {{'region': 'eu'}})" in result.output


def test_the_preview_of_a_pipeline_destination() -> None:
    result = _invoke(_ToPush.name, "--no-input")

    assert result.exit_code == 0, result.output
    assert f"→ would start {PUSH} (2 records" in result.output


def test_the_json_report_lists_the_starts() -> None:
    result = _invoke(_Caller.name, "--no-input", "--dry-run", "--json")

    assert result.exit_code == 0, result.output
    report = json.loads(result.stdout)  # stdout holds the report alone (logs go to stderr)
    batches = report.get("batches") or [report]
    starts = [s for b in batches for s in b.get("started_pipelines", [])]
    assert starts == [{"pipeline": PUSH, "records": 2, "params": EU, "rate_limit": None}]


def test_render_starts_of_a_plain_target() -> None:
    from reflowfy.cli.commands.preview_report import BatchReport, render_starts
    from reflowfy.cli.utils import console

    report = BatchReport(started_pipelines=[StartRequest(PLAIN)])
    with console.capture() as captured:
        render_starts(report)
    assert f"→ would start {PLAIN} (no records)" in captured.get()


# ----- /executions/{id}/stats -----------------------------------------------------------


@pytest.fixture
def db(tmp_path: Any) -> Any:
    engine = create_engine(f"sqlite:///{tmp_path}/s.db", connect_args={"timeout": 30})
    Base.metadata.create_all(engine)
    session = sessionmaker(bind=engine)()
    yield session
    session.close()
    engine.dispose()


def _start(db: Session, eid: str, status: str, records: Any = None, **cols: Any) -> None:
    db.add(
        PipelineStart(
            execution_id=eid,
            parent_execution_id="e",
            parent_job_id="j",
            pipeline_name=PUSH,
            params=EU,
            records=records,
            status=status,
            created_at=datetime.now(timezone.utc).replace(tzinfo=None),
            **cols,
        )
    )


def test_stats_list_the_child_runs(db: Session) -> None:
    db.add(Execution(execution_id="e", pipeline_name="p", state="running", depth=1))
    db.add(Execution(execution_id="c1", pipeline_name=PUSH, state="completed", depth=2))
    _start(db, "c1", "started", records=[1, 2, 3])
    _start(db, "c2", "failed", error="Invalid parameters")
    _start(db, "c3", "pending", records=[4])
    db.commit()

    stats = ReflowManager(db, execution_mode="local").get_execution_stats("e")

    assert stats is not None
    assert stats["depth"] == 1
    children = stats["child_pipelines"]
    assert children["counts"] == {"started": 1, "failed": 1, "pending": 1}
    by_id = {run["execution_id"]: run for run in children["runs"]}
    assert by_id["c1"]["state"] == "completed" and by_id["c1"]["records"] == 3
    assert by_id["c2"]["state"] is None and by_id["c2"]["error"] == "Invalid parameters"
    assert by_id["c3"]["status"] == "pending"


def test_stats_without_children(db: Session) -> None:
    db.add(Execution(execution_id="e", pipeline_name="p", state="running"))
    db.commit()

    stats = ReflowManager(db, execution_mode="local").get_execution_stats("e")

    assert stats is not None
    assert stats["child_pipelines"] == {"counts": {}, "runs": []}
    assert stats["depth"] == 0


# ----- fixtures -------------------------------------------------------------------------


@pytest.mark.parametrize("pipeline", [_Caller.name, _ToPush.name])
def test_a_fixture_pins_the_runs_a_pipeline_starts(pipeline: str) -> None:
    from reflowfy.testing.fixtures import diff_fixture, record_fixture, replay

    fixture = record_fixture(pipeline)

    starts = fixture.expected["started_pipelines"]
    assert [[s["pipeline"] for s in job] for job in starts] == [[PUSH]]
    assert starts[0][0]["params"] == EU
    assert diff_fixture(replay(fixture), fixture) == []

    starts[0][0]["records"] = starts[0][0]["records"][:1]
    lines = diff_fixture(replay(fixture), fixture)
    assert any(line.startswith("started_pipelines[0][0].records") for line in lines), lines


def test_a_fixture_saved_before_started_pipelines_still_matches() -> None:
    from reflowfy.testing.fixtures import diff_fixture, record_fixture, replay

    fixture = record_fixture(_Caller.name)
    del fixture.expected["started_pipelines"]

    assert diff_fixture(replay(fixture), fixture) == []
