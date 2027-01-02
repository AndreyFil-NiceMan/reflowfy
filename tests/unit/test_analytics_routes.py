"""The manager's ``/analytics/*`` routes on SQLite and a scripted ClickHouse: off, the
range, the live + history merge, paging, and what needs telemetry."""

from datetime import datetime, timedelta, timezone
from itertools import count
from typing import Any, Callable, Dict, Iterator, List, Optional

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

import reflowfy.reflow_manager.app as app_module
from analytics_support import settings
from reflowfy.analytics import telemetry_queries
from reflowfy.analytics.queries import HistoryUnavailable, Queries, decode_cursor, decode_run_cursor
from reflowfy.contracts.run_list import RunFilters, RunGroup, RunOrder
from reflowfy.reflow_manager import analytics_routes
from reflowfy.reflow_manager.analytics_routes import get_queries, get_settings, get_telemetry
from reflowfy.reflow_manager.database import get_db
from reflowfy.store.idle import idle_millis, idle_period
from reflowfy.store.models import AnalyticsSyncState, Base, Execution, Job

NOW = datetime.now(timezone.utc).replace(microsecond=0)


def ago(**delta: float) -> datetime:
    return NOW - timedelta(**delta)


class _NoRows:
    def query_named(self, sql: str, parameters: Dict[str, Any]) -> List[Dict[str, Any]]:
        return []

    def close(self) -> None:
        pass


class _Telemetry:
    """The telemetry database's client: each query gets the next scripted answer."""

    def __init__(self) -> None:
        self.answers: List[List[Dict[str, Any]]] = []
        self.asked: List[Dict[str, Any]] = []
        self.sql: List[str] = []
        self.closed = 0

    def query_named(self, sql: str, parameters: Dict[str, Any]) -> List[Dict[str, Any]]:
        self.sql.append(sql)
        self.asked.append(parameters)
        return self.answers.pop(0)

    def close(self) -> None:
        self.closed += 1


def span(span_id: str, parent: str = "", nanos: int = 0, failed: bool = False) -> Dict[str, Any]:
    return {
        "span_id": span_id,
        "parent": parent,
        "name": "process_job",
        "service": "worker",
        "started_at": NOW,
        "nanos": 10**18 + nanos,
        "duration": 2_000_000,
        "status": "Error" if failed else "Unset",
        "attributes": {"reflowfy.records_in": "4", "http": "x"},
        "event_names": ["retry"],
        "event_attributes": [{"reflowfy.attempt": "1"}],
        "event_nanos": [10**18 + 1_000_000],
    }


def _lasted(row: Dict[str, Any]) -> int:
    start = row["started_at"] or row["created_at"]
    return (
        datetime.fromisoformat(row["completed_at"]) - datetime.fromisoformat(start)
    ) // timedelta(milliseconds=1)


#: What ClickHouse sorts a run by, for each ``sort``.
HISTORY_VALUES: Dict[str, Any] = {
    "created_at": lambda r: datetime.fromisoformat(r["created_at"]),
    "pipeline": lambda r: r["pipeline_name"],
    "jobs": lambda r: r["total_jobs"],
    "records_out": lambda r: r["records_out"],
    "duration": _lasted,
}


class FakeQueries:
    """:class:`Queries` whose answers are set by the test; ``asked`` keeps the calls."""

    def __init__(self) -> None:
        self.asked: List[Any] = []
        self.history: List[Dict[str, Any]] = []
        self.known: Dict[str, Dict[str, Any]] = {}
        self.jobs: List[Dict[str, Any]] = []
        self.attempts: List[Dict[str, Any]] = []
        self.down = False
        #: Called before each answer: what happens while a request is under way.
        self.meanwhile: Callable[[], None] = lambda: None

    def _check(self, *call: Any) -> None:
        self.asked.append(call)
        self.meanwhile()
        if self.down:
            raise HistoryUnavailable("ClickHouse did not answer (ConnectionError)")

    def overview(self, window: Any) -> Dict[str, Any]:
        self._check("overview", window)
        return {
            "window": window.window(),
            "jobs": 0,
            "jobs_by_outcome": {},
            "records_out": 0,
            "failures": 0,
            "success_rate": None,
            "top_failing": [],
            "hourly": [],
        }

    def pipelines(self, window: Any) -> Dict[str, Any]:
        self._check("pipelines", window)
        return {"window": window.window(), "pipelines": []}

    def timeseries(self, pipeline: str, metric: str, interval: str, window: Any) -> Any:
        self._check("timeseries", pipeline, metric, interval)
        return Queries("rf", _NoRows).timeseries(pipeline, metric, interval, window)

    def errors(self, pipeline: str, window: Any, parts: int) -> Dict[str, Any]:
        self._check("errors", pipeline, parts)
        return {"window": window.window(), "pipeline": pipeline, "errors": []}

    def errors_across(self, window: Any, parts: int) -> Dict[str, Any]:
        self._check("errors_across", parts)
        return {"window": window.window(), "errors": []}

    def steps(self, pipeline: str, window: Any) -> Dict[str, Any]:
        self._check("steps", pipeline)
        return {"window": window.window(), "pipeline": pipeline, "steps": []}

    def skip_reasons(self, pipeline: str, window: Any) -> Dict[str, Any]:
        self._check("skip_reasons", pipeline)
        return {"window": window.window(), "pipeline": pipeline, "records": [], "jobs": []}

    def executions(
        self,
        window: Any,
        filters: RunFilters,
        order: RunOrder,
        position: Any,
        limit: int,
        now: datetime,
        idle: Dict[str, int],
        without: Any = (),
    ) -> List[Dict[str, Any]]:
        self._check("executions", filters, order, position, limit)

        def value(r: Dict[str, Any]) -> Any:
            found = HISTORY_VALUES[order.sort](r)
            return found - idle.get(r["execution_id"], 0) if order.sort == "duration" else found

        rows = [((value(r), r["execution_id"]), r) for r in self._held(window, without)]
        rows.sort(key=lambda row: row[0], reverse=order.descending)
        if position is not None:
            rows = [r for r in rows if (r[0] < position) == order.descending and r[0] != position]
        return [row for _, row in rows[:limit]]

    def _held(self, window: Any, without: Any) -> List[Dict[str, Any]]:
        return [
            r
            for r in self.history
            if window.start <= datetime.fromisoformat(r["created_at"]) < window.end
            and r["execution_id"] not in without
        ]

    def run_groups(self, window: Any, filters: RunFilters, without: Any = ()) -> List[RunGroup]:
        self._check("run_groups", filters, without)
        return [
            RunGroup(
                r["pipeline_name"],
                r["state"],
                r["triggered_by"],
                r.get("jobs_failed", 0) > 0,
                r["state"] == "completed" and r["total_jobs"] == 0,
                1,
            )
            for r in self._held(window, without)
        ]

    def execution(self, execution_id: str) -> Optional[Dict[str, Any]]:
        self._check("execution", execution_id)
        return self.known.get(execution_id)

    def execution_detail(self, execution: Any) -> Dict[str, Any]:
        self._check("execution_detail", execution["execution_id"])
        return {
            "execution": dict(execution),
            "jobs_by_outcome": {"completed": 1},
            "failures": 0,
            "durations": dict.fromkeys(("min_ms", "p50_ms", "p90_ms", "p99_ms", "max_ms")),
            "slowest_jobs": [],
        }

    def execution_jobs(self, execution: Any, **filters: Any) -> List[Dict[str, Any]]:
        self._check("execution_jobs", filters)
        return self.jobs[: filters["limit"]]

    def lineage(self, execution_id: str, max_depth: int) -> Dict[str, Any]:
        self._check("lineage", execution_id, max_depth)
        return {"execution_id": execution_id, "children": [], "truncated": False}

    def job(self, job_id: str, execution: Any) -> List[Dict[str, Any]]:
        self._check("job", job_id, execution and execution["execution_id"])
        return self.attempts


def history_row(execution_id: str, created: datetime, state: str = "completed") -> Dict[str, Any]:
    return {
        "execution_id": execution_id,
        "pipeline_name": "orders",
        "state": state,
        "source": "history",
        "triggered_by": "api",
        "mode": "local",
        "parent_execution_id": None,
        "depth": 0,
        "total_jobs": 1,
        "records_in": 2,
        "records_out": 2,
        "error_message": None,
        "created_at": created.isoformat(),
        "started_at": created.isoformat(),
        "completed_at": (created + timedelta(seconds=5)).isoformat(),
    }


def history_job(job_id: str, completed: datetime) -> Dict[str, Any]:
    return {
        "job_id": job_id,
        "execution_id": "e1",
        "pipeline_name": "orders",
        "outcome": "completed",
        "error_type": None,
        "error_message": None,
        "attempts": 1,
        "retry_count": 0,
        "records_input": 1,
        "records_output": 1,
        "records_skipped": 0,
        "records_deduplicated": 0,
        "destination_type": None,
        "duration_ms": 1.0,
        "skip_reason": None,
        "created_at": completed.isoformat(),
        "completed_at": completed.isoformat(),
    }


@pytest.fixture
def factory() -> "sessionmaker[Session]":
    return new_database()


def new_database() -> "sessionmaker[Session]":
    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool
    )
    Base.metadata.create_all(engine)
    return sessionmaker(bind=engine)


@pytest.fixture
def db(factory: "sessionmaker[Session]") -> Iterator[Session]:
    session = factory()
    yield session
    session.close()


@pytest.fixture
def queries() -> FakeQueries:
    return FakeQueries()


@pytest.fixture
def client(factory: "sessionmaker[Session]", queries: FakeQueries) -> Iterator[TestClient]:
    def override_db() -> Iterator[Session]:
        session = factory()
        try:
            yield session
        finally:
            session.close()

    overrides = app_module.app.dependency_overrides
    overrides[get_db] = override_db
    overrides[get_settings] = lambda: settings(retention_days=30)
    overrides[get_queries] = lambda: queries
    yield TestClient(app_module.app)
    overrides.clear()


def add_execution(
    db: Session,
    execution_id: str,
    state: str,
    created: datetime,
    completed_at: Optional[datetime] = None,
    **cols: Any,
) -> None:
    def naive(moment: datetime) -> datetime:
        return moment.replace(tzinfo=None)

    db.add(
        Execution(
            execution_id=execution_id,
            pipeline_name=cols.pop("pipeline_name", "orders"),
            state=state,
            created_at=naive(created),
            completed_at=(
                naive(completed_at or created + timedelta(seconds=5))
                if state not in ("running", "paused")
                else None
            ),
            total_jobs=1,
            triggered_by=cols.pop("triggered_by", "api"),
            **cols,
        )
    )
    db.commit()


def copied_until(db: Session, moment: datetime, execution_id: str = "") -> None:
    db.add(
        AnalyticsSyncState(
            stream="executions",
            watermark_ts=moment.replace(tzinfo=None),
            watermark_id=execution_id,
        )
    )
    db.commit()


class TestOff:
    def test_every_route_says_how_to_turn_it_on(self, monkeypatch: Any) -> None:
        monkeypatch.delenv("ANALYTICS_ENABLED", raising=False)
        client = TestClient(app_module.app)
        for path in (
            "/analytics/status",
            "/analytics/overview",
            "/analytics/executions",
            "/analytics/jobs/j1/trace",
            "/analytics/system",
        ):
            response = client.get(path)
            assert response.status_code == 404, path
            assert "ANALYTICS_ENABLED=true" in response.json()["detail"]

    def test_on_the_reader_is_made_from_the_deployments_settings(self, monkeypatch: Any) -> None:
        monkeypatch.setenv("ANALYTICS_ENABLED", "true")
        monkeypatch.setenv("CLICKHOUSE_URL", "http://ch:8123")
        monkeypatch.setenv("CLICKHOUSE_DATABASE", "hist")
        made: List[Any] = []
        monkeypatch.setattr(analytics_routes, "connect_reader", lambda s: made.append(s) or None)
        request = get_queries(get_settings())
        found = next(request)
        assert found.db == "hist"
        found._client_factory()
        assert made[0].database == "hist"

    def test_the_requests_reader_is_closed_when_it_ends(self, monkeypatch: Any) -> None:
        monkeypatch.setenv("ANALYTICS_ENABLED", "true")
        monkeypatch.setenv("CLICKHOUSE_URL", "http://ch:8123")
        closed: List[str] = []

        class Reader:
            def query_named(self, sql: str, parameters: Dict[str, Any]) -> List[Dict[str, Any]]:
                return []

            def close(self) -> None:
                closed.append("closed")

        monkeypatch.setattr(analytics_routes, "connect_reader", lambda s: Reader())
        request = get_queries(get_settings())
        next(request).lineage("e1", 3)
        assert closed == []
        assert next(request, None) is None and closed == ["closed"]


class TestRange:
    def test_the_default_is_the_last_day(self, client: TestClient, queries: FakeQueries) -> None:
        window = client.get("/analytics/overview").json()["window"]
        start, end = (datetime.fromisoformat(window[k]) for k in ("start", "end"))
        assert end - start == timedelta(days=1)

    def test_from_and_to_are_passed_on(self, client: TestClient, queries: FakeQueries) -> None:
        response = client.get(
            "/analytics/pipelines",
            params={"from": ago(days=3).isoformat(), "to": ago(days=1).isoformat()},
        )
        assert response.status_code == 200
        _, window = queries.asked[0]
        assert (window.start, window.end) == (ago(days=3), ago(days=1))

    def test_a_range_past_the_retention_is_a_422(self, client: TestClient) -> None:
        response = client.get("/analytics/overview", params={"from": ago(days=31).isoformat()})
        assert response.status_code == 422 and "at most 30 days" in response.json()["detail"]

    def test_clickhouse_not_answering_is_a_503(
        self, client: TestClient, queries: FakeQueries
    ) -> None:
        queries.down = True
        response = client.get("/analytics/overview")
        assert response.status_code == 503 and "ClickHouse" in response.json()["detail"]


class TestErrors:
    def test_across_pipelines_in_parts_of_the_range(
        self, client: TestClient, queries: FakeQueries
    ) -> None:
        assert client.get("/analytics/errors", params={"parts": 7}).json()["errors"] == []
        assert queries.asked == [("errors_across", 7)]
        assert client.get("/analytics/errors", params={"parts": 0}).status_code == 422


class TestOnePipeline:
    def test_each_route_asks_for_its_pipeline(
        self, client: TestClient, queries: FakeQueries
    ) -> None:
        for path in ("errors", "steps", "skip-reasons"):
            response = client.get(f"/analytics/pipelines/orders/{path}")
            assert response.status_code == 200 and response.json()["pipeline"] == "orders"
        assert [call[0] for call in queries.asked] == ["errors", "steps", "skip_reasons"]

    def test_errors_are_cut_into_the_parts_asked_for(
        self, client: TestClient, queries: FakeQueries
    ) -> None:
        path = "/analytics/pipelines/orders/errors"
        assert client.get(path, params={"parts": 6}).status_code == 200
        assert client.get(path).status_code == 200
        assert [call[2] for call in queries.asked] == [6, 24]
        assert client.get(path, params={"parts": 0}).status_code == 422

    def test_a_metric_not_listed_is_a_422(self, client: TestClient) -> None:
        response = client.get("/analytics/pipelines/orders/timeseries", params={"metric": "x"})
        assert response.status_code == 422 and "metric is one of" in response.json()["detail"]


class TestExecutions:
    def test_open_runs_come_from_postgres_finished_ones_from_history(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        add_execution(db, "running", "running", ago(minutes=1))
        add_execution(db, "copied", "completed", ago(minutes=30))
        add_execution(db, "fresh", "failed", ago(minutes=5), error_message="pg://u:pw@h/d down")
        copied_until(db, ago(minutes=20))
        queries.history = [history_row("copied", ago(minutes=30)), history_row("old", ago(hours=5))]
        rows = client.get("/analytics/executions").json()["executions"]
        assert [(r["execution_id"], r["source"]) for r in rows] == [
            ("running", "live"),
            ("fresh", "live"),  # ended after the watermark: not copied yet
            ("copied", "history"),  # in Postgres too, but history has it
            ("old", "history"),
        ]
        assert "pw" not in rows[1]["error_message"]
        assert rows[0]["completed_at"] is None

    def test_a_run_whose_hook_failed_after_the_watermark_is_live_until_it_is_copied(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        """The sync reads such a run by the time its hook ended; judged by the time the run
        did, it was on neither list until then."""
        add_execution(
            db,
            "hooked",
            "completed",
            ago(minutes=30),
            hook_error="boom",
            hooks_finished_at=ago(minutes=10).replace(tzinfo=None),
        )
        copied_until(db, ago(minutes=20))
        rows = client.get("/analytics/executions").json()["executions"]
        assert [(r["execution_id"], r["source"]) for r in rows] == [("hooked", "live")]

    def test_nothing_copied_yet_is_all_live(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        add_execution(db, "done", "completed", ago(minutes=3))
        rows = client.get("/analytics/executions").json()["executions"]
        assert [(r["execution_id"], r["source"]) for r in rows] == [("done", "live")]

    def test_a_live_run_carries_its_jobs_and_records_as_a_history_one_does(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        """Counted from the jobs table, as ``GET /executions`` counts: the row's own
        counters are written at drive-loop checkpoints only (none yet, here)."""
        add_execution(
            db, "open", "running", ago(minutes=3), records_skipped=3, records_deduplicated=5
        )
        states = ["completed"] * 2 + ["deduplicated"] * 2 + ["failed", "running"]
        for n, state in enumerate(states):
            db.add(Job(job_id=f"j{n}", execution_id="open", job_payload={}, state=state))
        db.commit()
        (row,) = client.get("/analytics/executions").json()["executions"]
        assert (row["jobs_completed"], row["jobs_failed"], row["deduplicated_jobs"]) == (4, 1, 2)
        assert (row["records_skipped"], row["records_deduplicated"]) == (3, 5)
        assert row["triggered_by"] == "api"

    def test_a_run_in_both_is_shown_once_as_postgres_has_it(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        # reopened by /retry-failed: history still holds the end before
        add_execution(db, "again", "running", ago(minutes=9))
        queries.history = [history_row("again", ago(minutes=9), state="failed")]
        rows = client.get("/analytics/executions").json()["executions"]
        assert [(r["execution_id"], r["state"], r["source"]) for r in rows] == [
            ("again", "running", "live")
        ]

    def test_a_retried_run_lists_when_it_lay_ended(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        """ClickHouse has no column for it: a copied run's is Postgres's while it has the run.
        By duration, that time is no part of what a run took."""
        day_ago, now = ago(days=1).replace(tzinfo=None), ago(minutes=1).replace(tzinfo=None)
        ran = {"jobs_failed": 12, "jobs_requeued": 5, "error_type": "KeyError"}
        periods = [{**idle_period(day_ago, now), **ran}]
        idle: Dict[str, Any] = {"idle_periods": periods, "idle_ms": idle_millis(periods)}
        begun = ago(days=1, minutes=10)
        add_execution(db, "live", "completed", begun, ago(), **idle)
        add_execution(db, "copied", "completed", begun, ago(seconds=40), **idle)
        add_execution(db, "longer", "completed", ago(hours=2), ago())
        copied_until(db, ago(seconds=30))
        queries.history = [
            {**history_row(name, begun), "completed_at": ago(seconds=40).isoformat()}
            for name in ("copied", "purged")
        ]
        found: Dict[str, Dict[str, Any]] = {}
        params = {"sort": "duration", "from": ago(days=2).isoformat(), "limit": "1"}
        while True:
            answer = client.get("/analytics/executions", params=params).json()
            found.update({r["execution_id"]: r for r in answer["executions"]})
            if answer["next_cursor"] is None:
                break
            params["cursor"] = answer["next_cursor"]
        # Eleven minutes, and forty seconds less: under the run of two hours in both stores.
        assert list(found) == ["purged", "longer", "live", "copied"]
        for name in ("live", "copied"):
            (period,) = found[name]["idle_periods"]
            assert set(period) == {"ended_at", "reopened_at", *ran}
            assert {name: period[name] for name in ran} == ran
            assert period["ended_at"].endswith("+00:00")
        # Gone from Postgres: nothing says when it lay ended.
        assert "idle_periods" not in found["purged"]
        assert found["longer"]["idle_periods"] == []

    def test_a_run_keeps_its_failed_records_and_reason_once_copied(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        """ClickHouse has no column for them: 200 newer runs later, a run with two failed
        records looked clean."""
        begun = ago(minutes=50)
        facts: Dict[str, Any] = {"records_failed": 2, "reason": "Month end"}
        add_execution(db, "live", "completed", begun, ago(), **facts)
        add_execution(db, "copied", "completed", begun, ago(minutes=40), **facts)
        add_execution(db, "plain", "completed", begun, ago(minutes=40))
        copied_until(db, ago(minutes=30))
        queries.history = [history_row(name, begun) for name in ("copied", "plain", "purged")]
        rows = client.get("/analytics/executions").json()["executions"]
        found = {r["execution_id"]: r for r in rows}
        assert {name: r["source"] for name, r in found.items()} == {
            "live": "live",
            "copied": "history",
            "plain": "history",
            "purged": "history",
        }
        for name in ("live", "copied"):
            assert facts.items() <= found[name].items(), name
        assert (found["plain"]["records_failed"], found["plain"]["reason"]) == (0, None)
        # Gone from Postgres: nothing says whether it had any.
        assert not {"records_failed", "reason"} & set(found["purged"])

    @pytest.mark.parametrize("sort", ["created_at", "duration"])
    def test_every_retried_run_has_its_idle_periods_whatever_their_number(
        self, client: TestClient, queries: FakeQueries, db: Session, monkeypatch: Any, sort: str
    ) -> None:
        monkeypatch.setattr(analytics_routes, "MOST_IDLE", 2)
        begun = ago(minutes=50)
        for n in range(5):
            ended = (begun + timedelta(minutes=1)).replace(tzinfo=None)
            periods = [idle_period(ended, ended + timedelta(minutes=10 + n))]
            idle: Dict[str, Any] = {"idle_periods": periods, "idle_ms": idle_millis(periods)}
            add_execution(db, f"r{n}", "completed", begun, ago(minutes=30), **idle)
            queries.history.append(
                {**history_row(f"r{n}", begun), "completed_at": ago(minutes=30).isoformat()}
            )
        copied_until(db, ago(minutes=20))
        rows: List[Dict[str, Any]] = []
        params = {"sort": sort, "limit": "2"}
        while True:
            answer = client.get("/analytics/executions", params=params).json()
            rows += answer["executions"]
            if answer["next_cursor"] is None:
                break
            params["cursor"] = answer["next_cursor"]
        assert sorted(r["execution_id"] for r in rows) == [f"r{n}" for n in range(5)]
        assert all(len(r["idle_periods"]) == 1 for r in rows)

    def test_a_run_reopened_since_its_copy_is_not_listed_by_its_old_state(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        """Asked for failed runs: Postgres has the run running again, so it does not pass
        the filter there, and history's copy of its failed end is not the run any more."""
        add_execution(db, "again", "running", ago(minutes=9))
        add_execution(db, "ended", "failed", ago(minutes=30))
        copied_until(db, ago(minutes=20))
        queries.history = [
            history_row("again", ago(minutes=9), state="failed"),
            history_row("ended", ago(minutes=30), state="failed"),
        ]
        rows = client.get("/analytics/executions", params={"state": "failed"}).json()
        assert [(r["execution_id"], r["source"]) for r in rows["executions"]] == [
            ("ended", "history")
        ]
        # A copy that is left out leaves no gap: the page goes on to the next run.
        page = client.get("/analytics/executions", params={"state": "failed", "limit": 1}).json()
        assert [r["execution_id"] for r in page["executions"]] == ["ended"]
        assert page["next_cursor"] is None

    @pytest.mark.parametrize("order", ["asc", "desc"])
    @pytest.mark.parametrize("sort", ["created_at", "duration", "records_out"])
    @pytest.mark.parametrize("limit", [2, 5])
    def test_runs_reopened_since_their_copy_leave_no_run_out(
        self,
        client: TestClient,
        queries: FakeQueries,
        db: Session,
        sort: str,
        order: str,
        limit: int,
    ) -> None:
        """A reopened run has another place in the order than its copy: taking the page's end
        from it left every finished run between the two on no page."""
        copied_until(db, ago(minutes=5))
        ids = [f"r{i:02}" for i in range(20)]
        for i, run_id in enumerate(ids):
            created = ago(minutes=60 - i)
            queries.history.append(
                {
                    **history_row(run_id, created, state="failed"),
                    # It waited before it began, or its row is from before that was kept.
                    "started_at": (
                        (created + timedelta(milliseconds=900 * i)).isoformat() if i % 2 else None
                    ),
                    "completed_at": (created + timedelta(seconds=i + 1)).isoformat(),
                    "records_out": i,
                }
            )
            if i in (1, 2, 3, 4, 5, 6, 12):
                add_execution(db, run_id, "running", created, records_out=1000 + i)
        seen: List[str] = []
        params: Dict[str, Any] = {"sort": sort, "order": order, "limit": limit}
        for _ in range(len(ids)):
            page = client.get("/analytics/executions", params=params).json()
            seen += [r["execution_id"] for r in page["executions"]]
            if page["next_cursor"] is None:
                break
            assert len(page["executions"]) == limit
            params["cursor"] = page["next_cursor"]
        assert sorted(seen) == ids

    def test_runs_of_one_millisecond_are_paged_by_id_as_history_orders_them(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        """ClickHouse keeps milliseconds, Postgres microseconds. Three open runs of one
        millisecond, their ids against their microseconds: every page size shows each
        once, in the list's order (id within the millisecond)."""
        base = ago(minutes=1)
        add_execution(db, "a", "running", base + timedelta(microseconds=900))
        add_execution(db, "b", "running", base + timedelta(microseconds=500))
        add_execution(db, "c", "running", base + timedelta(microseconds=100))
        add_execution(db, "older", "running", base - timedelta(milliseconds=1))
        add_execution(db, "newer", "running", base + timedelta(milliseconds=1))
        for limit in (1, 2, 3, 4):
            seen: List[str] = []
            cursor: Optional[str] = None
            for _ in range(6):
                params: Dict[str, Any] = {"limit": limit}
                if cursor:
                    params["cursor"] = cursor
                page = client.get("/analytics/executions", params=params).json()
                seen += [r["execution_id"] for r in page["executions"]]
                cursor = page["next_cursor"]
                if cursor is None:
                    break
            assert seen == ["newer", "c", "b", "a", "older"], limit

    def test_a_history_row_of_the_cursors_millisecond_does_not_hide_a_live_one(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        base = ago(minutes=1)
        copied_until(db, ago())
        add_execution(db, "live", "running", base + timedelta(microseconds=700))
        queries.history = [history_row("zz-copied", base)]
        first = client.get("/analytics/executions", params={"limit": 1}).json()
        assert [r["execution_id"] for r in first["executions"]] == ["zz-copied"]
        queries.history = []
        second = client.get(
            "/analytics/executions", params={"limit": 1, "cursor": first["next_cursor"]}
        ).json()
        assert [r["execution_id"] for r in second["executions"]] == ["live"]

    def test_filters_reach_both_stores(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        add_execution(db, "a", "running", ago(minutes=1))
        add_execution(db, "b", "paused", ago(minutes=2), triggered_by="schedule")
        add_execution(db, "c", "paused", ago(minutes=3), pipeline_name="other")
        response = client.get(
            "/analytics/executions",
            params={"pipeline": "orders", "state": "paused,failed", "triggered_by": "schedule"},
        )
        assert [r["execution_id"] for r in response.json()["executions"]] == ["b"]
        filters = queries.asked[0][1]
        assert (filters.pipelines, filters.states, filters.triggers) == (
            ("orders",),
            ("paused", "failed"),
            ("schedule",),
        )

    def test_the_runs_active_in_a_range_come_from_both_stores(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        add_execution(db, "open", "running", ago(hours=5))
        add_execution(db, "ended", "failed", ago(hours=5), completed_at=ago(hours=1))
        add_execution(db, "over", "failed", ago(hours=5), completed_at=ago(hours=4))
        since = ago(hours=2)
        rows = client.get("/analytics/executions", params={"active_since": since.isoformat()})
        listed = [r["execution_id"] for r in rows.json()["executions"]]
        assert sorted(listed) == ["ended", "open"]
        filters = queries.asked[0][1]
        assert filters.active_since.replace(tzinfo=None) == since.replace(tzinfo=None)
        refused = client.get("/analytics/executions", params={"active_since": "0001-01-01"})
        assert refused.status_code == 422

    def test_a_trigger_or_outcome_that_is_none_is_a_422(
        self, client: TestClient, queries: FakeQueries
    ) -> None:
        """A misspelt filter is told so: it used to answer an empty list, which reads as
        "no such runs"."""
        response = client.get("/analytics/executions", params={"triggered_by": "cron"})
        assert response.status_code == 422
        assert "triggered_by is one or more of api, " in response.json()["detail"]
        queries.known["e1"] = history_row("e1", ago(hours=1))
        response = client.get("/analytics/executions/e1/jobs", params={"outcome": "done"})
        assert response.status_code == 422
        assert response.json()["detail"] == (
            "outcome is one of completed, failed, deduplicated, cancelled, skipped"
        )
        assert client.get("/analytics/executions/e1/jobs?outcome=skipped").status_code == 200

    def test_a_state_that_is_none_is_a_422(self, client: TestClient) -> None:
        response = client.get("/analytics/executions", params={"state": "done"})
        assert (
            response.status_code == 422 and "state is one or more of" in response.json()["detail"]
        )

    def test_pages_follow_the_cursor_across_both_stores(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        copied_until(db, ago())
        add_execution(db, "l1", "running", ago(minutes=1))
        add_execution(db, "l2", "running", ago(minutes=3))
        queries.history = [history_row("h1", ago(minutes=2)), history_row("h2", ago(minutes=4))]
        seen: List[str] = []
        cursor: Optional[str] = None
        for _ in range(3):
            params: Dict[str, Any] = {"limit": 2}
            if cursor:
                params["cursor"] = cursor
            page = client.get("/analytics/executions", params=params).json()
            seen += [r["execution_id"] for r in page["executions"]]
            cursor = page["next_cursor"]
            if cursor is None:
                break
        assert seen == ["l1", "h1", "l2", "h2"]
        (*_, first_position, first_limit), (*_, second_position, _) = queries.asked
        assert first_limit == 3 and first_position is None
        cursor = client.get("/analytics/executions", params={"limit": 2}).json()["next_cursor"]
        assert second_position == decode_run_cursor(cursor, RunOrder())[0]

    @pytest.mark.parametrize(
        "sort, most_first",
        [
            ("created_at", ["l1", "h1", "l2", "h2"]),
            ("pipeline", ["l2", "h2", "h1", "l1"]),
            ("jobs", ["h1", "l2", "l1", "h2"]),
            ("records_out", ["l1", "h2", "h1", "l2"]),
            ("duration", ["l2", "l1", "h2", "h1"]),
        ],
    )
    @pytest.mark.parametrize("limit", [1, 3, 10])
    def test_any_order_is_paged_across_both_stores(
        self,
        client: TestClient,
        queries: FakeQueries,
        db: Session,
        sort: str,
        most_first: List[str],
        limit: int,
    ) -> None:
        """Each run once, in one order over all pages, whichever store has it. Open runs
        last until the first page was read; equal values go by id."""
        copied_until(db, ago())
        add_execution(db, "l1", "running", ago(minutes=1), pipeline_name="a", records_out=9)
        add_execution(db, "l2", "running", ago(minutes=3), pipeline_name="z")
        db.query(Execution).filter_by(execution_id="l2").update({"total_jobs": 4})
        db.commit()
        queries.history = [
            {**history_row("h1", ago(minutes=2)), "total_jobs": 7, "records_out": 1},
            {**history_row("h2", ago(minutes=4)), "total_jobs": 0, "records_out": 3},
        ]
        for order, expected in (("desc", most_first), ("asc", most_first[::-1])):
            seen: List[str] = []
            params: Dict[str, Any] = {"sort": sort, "order": order, "limit": limit}
            while True:
                page = client.get("/analytics/executions", params=params).json()
                seen += [r["execution_id"] for r in page["executions"]]
                if page["next_cursor"] is None:
                    break
                params["cursor"] = page["next_cursor"]
            assert seen == expected, order

    def test_a_run_that_ends_between_two_pages_keeps_its_place(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        for run_id, minutes in (("long", 9), ("ends", 6), ("short", 3)):
            add_execution(db, run_id, "running", ago(minutes=minutes))
        params: Dict[str, Any] = {"sort": "duration", "limit": 1}
        first = client.get("/analytics/executions", params=params).json()
        # By the time it ended it had lasted longer than the run the page before ended with.
        db.query(Execution).filter_by(execution_id="ends").update(
            {"state": "completed", "completed_at": ago(minutes=-5)}
        )
        db.commit()
        params["cursor"] = first["next_cursor"]
        second = client.get("/analytics/executions", params=params).json()
        assert [p["executions"][0]["execution_id"] for p in (first, second)] == ["long", "ends"]

    def test_oldest_first_keeps_every_run_of_one_millisecond(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        base = ago(minutes=1)
        add_execution(db, "a", "running", base + timedelta(microseconds=900))
        add_execution(db, "b", "running", base + timedelta(microseconds=500))
        add_execution(db, "c", "running", base + timedelta(microseconds=100))
        add_execution(db, "newer", "running", base + timedelta(milliseconds=1))
        seen: List[str] = []
        params: Dict[str, Any] = {"order": "asc", "limit": 1}
        for _ in range(4):
            page = client.get("/analytics/executions", params=params).json()
            seen += [r["execution_id"] for r in page["executions"]]
            params["cursor"] = page["next_cursor"]
        assert seen == ["a", "b", "c", "newer"] and params["cursor"] is None

    def test_a_cursor_of_another_order_is_a_422(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        for n in range(2):
            add_execution(db, f"r{n}", "running", ago(minutes=n + 1))
        first = client.get("/analytics/executions", params={"limit": 1, "sort": "jobs"}).json()
        response = client.get(
            "/analytics/executions", params={"limit": 1, "cursor": first["next_cursor"]}
        )
        assert response.status_code == 422 and "another order" in response.json()["detail"]

    def test_the_counts_are_of_both_stores_each_run_once(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        add_execution(db, "open", "running", ago(minutes=1), pipeline_name="refunds")
        # reopened: history still counts its failed end, and Postgres has it running
        add_execution(db, "again", "running", ago(minutes=30))
        copied_until(db, ago(minutes=20))
        queries.history = [
            {**history_row("again", ago(minutes=30), state="failed"), "jobs_failed": 1},
            {**history_row("old", ago(hours=2), state="failed"), "jobs_failed": 1},
            {**history_row("empty", ago(hours=3)), "total_jobs": 0},
        ]
        counts = client.get("/analytics/executions/counts").json()
        assert counts == {
            "total": 4,
            "pipelines": {"refunds": 1, "orders": 3},
            "states": {"running": 2, "failed": 1, "completed": 1},
            "triggers": {"api": 4},
            "jobs": {"failed": 1, "none": 1, "some": 3},
        }
        only = client.get("/analytics/executions/counts", params={"state": "failed"}).json()
        assert (only["total"], only["pipelines"]) == (1, {"orders": 1})
        assert only["states"] == counts["states"]  # what choosing another state would show
        assert client.get("/analytics/executions/counts?state=done").status_code == 422

    def test_before_the_first_copy_every_run_is_counted_once(
        self, client: TestClient, db: Session
    ) -> None:
        add_execution(db, "open", "running", ago(minutes=1))
        assert client.get("/analytics/executions/counts").json()["total"] == 1

    def test_a_cursor_no_answer_gave_is_a_422(self, client: TestClient) -> None:
        response = client.get("/analytics/executions", params={"cursor": "%%%"})
        assert response.status_code == 422


def ended_and_copied(db: Session, history: List[Dict[str, Any]]) -> None:
    """The open run ends, and the sync copies it and moves its watermark."""
    db.query(Execution).filter_by(execution_id="moves").update(
        {"state": "failed", "completed_at": ago(minutes=1).replace(tzinfo=None)}
    )
    db.query(AnalyticsSyncState).update({"watermark_ts": ago(minutes=1).replace(tzinfo=None)})
    history[:] = [r for r in history if r["execution_id"] != "moves"]
    history.append(history_row("moves", ago(minutes=30), state="failed"))


def retried(db: Session, history: List[Dict[str, Any]]) -> None:
    """A copied run is opened again: its copy stays as it is."""
    period = idle_period(ago(minutes=29, seconds=55).replace(tzinfo=None), ago())
    db.query(Execution).filter_by(execution_id="moves").update(
        {"state": "running", "completed_at": None, "idle_periods": [period]}
    )


def retried_ended_and_copied(db: Session, history: List[Dict[str, Any]]) -> None:
    retried(db, history)
    ended_and_copied(db, history)


class TestRunsThatMoveDuringARequest:
    """Postgres and ClickHouse are read one after the other, and a run that ends, is copied or is
    retried between two reads was in the answer twice or not at all."""

    @pytest.mark.parametrize("sort", ["created_at", "duration", "counts"])
    @pytest.mark.parametrize(
        "state, copy, change",
        [
            ("running", False, ended_and_copied),
            ("running", True, ended_and_copied),  # reopened before: history has its first end
            ("failed", True, retried),
            ("failed", True, retried_ended_and_copied),
        ],
    )
    def test_each_run_is_in_the_answer_once_whenever_it_moves(
        self, state: str, copy: bool, change: Any, sort: str
    ) -> None:
        """The change at every place a request can be: before its first statement, its second..."""
        for place in count():
            sessions, queries = new_database(), FakeQueries()
            with sessions() as db:
                copied_until(db, ago(minutes=10))
                add_execution(db, "moves", state, ago(minutes=30))
                add_execution(db, "open", "running", ago(minutes=5))
                add_execution(db, "ended", "failed", ago(minutes=40))
            queries.history = [history_row(r, ago(minutes=40)) for r in ("ended", "purged")]
            if copy:
                queries.history.append(history_row("moves", ago(minutes=30), state="failed"))
            places = count()
            changed = False

            def meanwhile(*_: Any) -> None:
                nonlocal changed
                if not changed and next(places) == place:
                    changed = True
                    with sessions() as other:
                        change(other, queries.history)
                        other.commit()

            def override_db() -> Iterator[Session]:
                with sessions() as session:
                    yield session

            queries.meanwhile = meanwhile
            event.listen(sessions.kw["bind"], "before_cursor_execute", meanwhile)
            overrides = app_module.app.dependency_overrides
            overrides.update(
                {
                    get_db: override_db,
                    get_settings: lambda: settings(retention_days=30),
                    get_queries: lambda: queries,
                }
            )
            try:
                client = TestClient(app_module.app)
                if sort == "counts":
                    found = client.get("/analytics/executions/counts").json()
                    assert found["total"] == sum(found["states"].values()) == 4, place
                else:
                    rows = client.get(f"/analytics/executions?sort={sort}").json()["executions"]
                    listed = sorted(r["execution_id"] for r in rows)
                    assert listed == ["ended", "moves", "open", "purged"], place
                    # The end it is listed with is not one it lay ended after.
                    (moves,) = [r for r in rows if r["execution_id"] == "moves"]
                    ends = [p["ended_at"] for p in moves["idle_periods"]]
                    assert moves["completed_at"] is None or moves["completed_at"] not in ends, place
            finally:
                overrides.clear()
            if not changed:
                break
        assert place > 2

    def test_a_run_that_ended_just_behind_the_watermark_is_not_missing(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        """Its end was committed after a later one was copied: the sync's next round takes it, and
        until then it was in neither store's part. Once copied it is still there once."""
        copied_until(db, ago(minutes=10))
        add_execution(db, "late", "completed", ago(minutes=20), ago(minutes=10, seconds=20))
        for _ in range(2):
            rows = client.get("/analytics/executions").json()["executions"]
            assert [(r["execution_id"], r["source"]) for r in rows] == [("late", "history")]
            assert client.get("/analytics/executions/counts").json()["total"] == 1
            queries.history = [history_row("late", ago(minutes=20))]

    def test_the_last_run_copied_is_listed_after_its_purge(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        """No run ended since, so the watermark is still at its end."""
        copied_until(db, ago(hours=2) + timedelta(seconds=5), "last")
        queries.history = [history_row("last", ago(hours=2))]
        rows = client.get("/analytics/executions").json()["executions"]
        assert [r["execution_id"] for r in rows] == ["last"]
        assert client.get("/analytics/executions/counts").json()["total"] == 1

    def test_the_first_copy_ever_during_a_request_adds_no_run(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        add_execution(db, "done", "completed", ago(minutes=3))
        queries.history = [history_row("before", ago(hours=3))]  # of a database before this one

        def first_copy() -> None:
            queries.history = [queries.history[0], history_row("done", ago(minutes=3))]

        queries.meanwhile = first_copy
        rows = client.get("/analytics/executions").json()["executions"]
        assert [r["execution_id"] for r in rows] == ["done", "before"]
        assert client.get("/analytics/executions/counts").json()["total"] == 2

    def test_many_open_runs_are_named_in_parts_and_counted_once(
        self, client: TestClient, queries: FakeQueries, db: Session, monkeypatch: Any
    ) -> None:
        """A statement names few ids, and no run is in two parts: two runs here share a moment."""
        monkeypatch.setattr(analytics_routes, "IDS_ASKED", 2)
        copied_until(db, ago(minutes=1))
        for n, minutes in enumerate((9, 8, 7, 7, 7, 5, 4)):
            add_execution(db, f"open{n}", "running", ago(minutes=minutes))
            queries.history.append(history_row(f"open{n}", ago(minutes=minutes), state="failed"))
        queries.history += [history_row(f"h{n}", ago(minutes=n)) for n in range(3, 11)]
        rows = client.get("/analytics/executions").json()["executions"]
        assert len(rows) == len({r["execution_id"] for r in rows}) == 15
        assert sum(r["state"] == "running" for r in rows) == 7
        assert len([c for c in queries.asked if c[0] == "executions"]) > 2
        assert client.get("/analytics/executions/counts").json()["states"] == {
            "running": 7,
            "completed": 8,
        }


class TestOneRun:
    def test_a_run_not_in_the_history_is_a_404_saying_why(self, client: TestClient) -> None:
        for path in ("/analytics/executions/e1", "/analytics/executions/e1/jobs"):
            response = client.get(path)
            assert response.status_code == 404
            assert "not copied yet" in response.json()["detail"]

    def test_the_breakdown_of_a_run_history_has(
        self, client: TestClient, queries: FakeQueries
    ) -> None:
        queries.known["e1"] = history_row("e1", ago(hours=1))
        body = client.get("/analytics/executions/e1").json()
        assert body["execution"]["execution_id"] == "e1"
        assert body["jobs_by_outcome"] == {"completed": 1}

    def test_its_jobs_page_by_cursor(self, client: TestClient, queries: FakeQueries) -> None:
        queries.known["e1"] = history_row("e1", ago(hours=1))
        queries.jobs = [history_job(f"j{i}", ago(minutes=i)) for i in range(1, 4)]
        page = client.get(
            "/analytics/executions/e1/jobs",
            params={"limit": 2, "outcome": "completed", "error_type": "KeyError"},
        ).json()
        assert [j["job_id"] for j in page["jobs"]] == ["j1", "j2"]
        assert decode_cursor(page["next_cursor"]) == (ago(minutes=2), "j2")
        _, filters = queries.asked[-1]
        assert (filters["outcome"], filters["error_type"], filters["limit"]) == (
            "completed",
            "KeyError",
            3,
        )
        queries.jobs = queries.jobs[:2]
        last = client.get(
            "/analytics/executions/e1/jobs", params={"limit": 2, "cursor": page["next_cursor"]}
        ).json()
        assert last["next_cursor"] is None
        assert queries.asked[-1][1]["before"] == (ago(minutes=2), "j2")

    def test_lineage_goes_as_deep_as_a_chain_may(
        self, client: TestClient, queries: FakeQueries, monkeypatch: Any
    ) -> None:
        monkeypatch.setenv("PIPELINE_START_MAX_DEPTH", "4")
        body = client.get("/analytics/executions/e1/lineage").json()
        assert body == {"execution_id": "e1", "children": [], "truncated": False}
        assert queries.asked == [("lineage", "e1", 4)]


class TestOneJob:
    def test_a_job_not_in_the_history_is_a_404(self, client: TestClient) -> None:
        response = client.get("/analytics/jobs/j1")
        assert (response.status_code, response.json()["detail"]) == (404, "Job not in the history")

    def test_its_attempts_found_by_id_or_within_its_run(
        self, client: TestClient, queries: FakeQueries
    ) -> None:
        queries.known["e1"] = history_row("e1", ago(hours=1))
        attempt = {
            **history_job("j1", ago(minutes=1)),
            "error_traceback": None,
            "error_history": [],
            "step_retries": {},
            "started_pipelines": {},
            "trace_id": None,
            "trace_kept": False,
            "steps": [],
        }
        queries.attempts = [attempt]
        assert client.get("/analytics/jobs/j1").json() == {"job_id": "j1", "attempts": [attempt]}
        assert client.get("/analytics/jobs/j1", params={"execution_id": "e1"}).status_code == 200
        assert [call for call in queries.asked if call[0] == "job"] == [
            ("job", "j1", None),
            ("job", "j1", "e1"),
        ]
        assert client.get("/analytics/jobs/j1", params={"execution_id": "gone"}).status_code == 404


class TestTelemetry:
    @pytest.mark.parametrize("path", ["/analytics/jobs/j1/trace", "/analytics/system"])
    def test_without_it_the_answer_says_so_and_is_no_error(
        self, client: TestClient, path: str
    ) -> None:
        response = client.get(path)
        assert (response.status_code, response.json()) == (
            200,
            {"available": False, "reason": analytics_routes.NO_TELEMETRY},
        )

    @pytest.fixture
    def on(self, client: TestClient) -> _Telemetry:
        """Telemetry on, its database answering with what the test scripts."""
        reader = _Telemetry()
        overrides = app_module.app.dependency_overrides
        overrides[get_settings] = lambda: settings(telemetry=True)
        overrides[get_telemetry] = lambda: Queries("otel", lambda: reader)
        return reader

    def _job(self, db: Session, state: str = "completed", **stats: Any) -> None:
        db.add(Execution(execution_id="e1", pipeline_name="orders", state="completed"))
        db.add(Job(job_id="j1", execution_id="e1", job_payload={}, state=state, stats=stats))
        db.commit()

    def test_a_live_jobs_newest_trace_then_the_failed_runs_before_it(
        self, client: TestClient, db: Session, on: _Telemetry
    ) -> None:
        history = [{"type": "OSError", "trace_id": "t1"}, {"type": "KeyError"}]
        self._job(db, trace_id="t2", trace_kept=True, error_history=history)
        on.answers = [[span("s1"), span("s2", parent="s1", nanos=5_000_000, failed=True)]]
        body = client.get("/analytics/jobs/j1/trace").json()
        assert body["available"] and body["trace_id"] == "t2" and not body["truncated"]
        assert body["traces"] == [
            {"trace_id": "t2", "error_type": None},
            {"trace_id": "t1", "error_type": "OSError"},
        ]
        assert on.asked[0]["trace_id"] == "t2"
        top, child = body["spans"]
        assert (top["parent_span_id"], top["offset_ms"], top["failed"]) == (None, 0.0, False)
        assert (child["parent_span_id"], child["offset_ms"], child["failed"]) == ("s1", 5.0, True)
        assert top["duration_ms"] == 2.0 and top["attributes"] == {"records_in": "4", "http": "x"}
        assert top["events"] == [
            {"name": "retry", "offset_ms": 1.0, "attributes": {"attempt": "1"}}
        ]

    def test_no_postgres_transaction_is_open_while_clickhouse_answers(
        self,
        client: TestClient,
        db: Session,
        queries: FakeQueries,
        on: _Telemetry,
        monkeypatch: Any,
    ) -> None:
        """A connection waiting for ClickHouse with its transaction open is one fewer for
        the manager's runs, for as long as ClickHouse takes."""
        self._job(db, trace_id="t1", trace_kept=True)
        on.answers = [[span("s1")]]
        opened: List[Session] = []
        real_get_db = app_module.app.dependency_overrides[get_db]

        def watched() -> Iterator[Session]:
            for session in real_get_db():
                opened.append(session)
                yield session

        app_module.app.dependency_overrides[get_db] = watched
        open_then: List[bool] = []
        job, rows = queries.job, on.query_named

        def history(*args: Any) -> Any:
            open_then.append(opened[0].in_transaction())
            return job(*args)

        def spans(*args: Any) -> Any:
            open_then.append(opened[0].in_transaction())
            return rows(*args)

        monkeypatch.setattr(queries, "job", history)
        monkeypatch.setattr(on, "query_named", spans)
        assert client.get("/analytics/jobs/j1/trace").json()["available"] is True
        assert open_then == [False, False]

    def test_an_earlier_run_is_asked_for_by_its_trace(
        self, client: TestClient, db: Session, on: _Telemetry
    ) -> None:
        # A job that failed for good: its last run is in both places, listed once.
        history = [{"type": "OSError", "trace_id": "t1"}, {"type": "KeyError", "trace_id": "t2"}]
        self._job(db, trace_id="t2", trace_kept=True, error_type="KeyError", error_history=history)
        on.answers = [[span("s1")]]
        body = client.get("/analytics/jobs/j1/trace", params={"trace_id": "t1"}).json()
        assert body["trace_id"] == "t1" == on.asked[0]["trace_id"]
        assert [t["trace_id"] for t in body["traces"]] == ["t2", "t1"]
        other = client.get("/analytics/jobs/j1/trace", params={"trace_id": "someone-elses"})
        assert other.status_code == 422

    @pytest.mark.parametrize(
        ("stats", "said"),
        [
            ({"trace_id": "t1", "trace_kept": False}, "not kept"),
            ({}, "not traced"),
        ],
    )
    def test_a_job_without_a_kept_trace_says_why(
        self, client: TestClient, db: Session, on: _Telemetry, stats: Any, said: str
    ) -> None:
        self._job(db, **stats)
        body = client.get("/analytics/jobs/j1/trace").json()
        assert body["available"] is False and said in body["reason"] and body["traces"] == []
        assert on.asked == []

    def test_a_trace_that_did_not_arrive_is_not_an_empty_one(
        self, client: TestClient, db: Session, on: _Telemetry
    ) -> None:
        self._job(db, trace_id="t1", trace_kept=True)
        on.answers = [[]]
        body = client.get("/analytics/jobs/j1/trace").json()
        assert body["available"] is False and "not arrived" in body["reason"]
        assert body["trace_id"] == "t1" and "spans" not in body

    def test_a_long_trace_is_cut_and_says_so(
        self, client: TestClient, db: Session, on: _Telemetry, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(telemetry_queries, "MAX_SPANS", 1)
        self._job(db, trace_id="t1", trace_kept=True)
        on.answers = [[span("s1"), span("s2")]]
        body = client.get("/analytics/jobs/j1/trace").json()
        assert len(body["spans"]) == 1 and body["truncated"] is True

    def test_a_job_run_again_keeps_its_earlier_runs_traces(
        self, client: TestClient, db: Session, queries: FakeQueries, on: _Telemetry
    ) -> None:
        """/retry-failed clears the row's stats: the first run's trace is in the history."""
        self._job(db, state="pending")
        assert "not finished" in client.get("/analytics/jobs/j1/trace").json()["reason"]
        first = {"trace_id": "t1", "trace_kept": True, "error_type": "OSError"}
        queries.attempts = [{**history_job("j1", NOW), **first, "error_history": []}]
        on.answers = [[span("s1")], [span("s1")]]
        assert client.get("/analytics/jobs/j1/trace").json()["trace_id"] == "t1"
        # read by the tables' keys, the run being known
        assert queries.asked[-1] == ("job", "j1", "e1")
        job = db.get(Job, "j1")
        assert job is not None
        job.state, job.stats = "completed", {"trace_id": "t2", "trace_kept": True}
        db.commit()
        body = client.get("/analytics/jobs/j1/trace", params={"trace_id": "t1"}).json()
        assert [t["trace_id"] for t in body["traces"]] == ["t2", "t1"]

    def test_the_system_range_is_the_telemetrys_retention(
        self, client: TestClient, on: _Telemetry
    ) -> None:
        overrides = app_module.app.dependency_overrides
        overrides[get_settings] = lambda: settings(telemetry=True, telemetry_retention_days=60)
        on.answers = [[], [], []]
        long = {"from": ago(hours=24 * 50).isoformat()}
        assert client.get("/analytics/system", params=long).status_code == 200
        overrides[get_settings] = lambda: settings(telemetry=True, telemetry_retention_days=7)
        assert client.get("/analytics/system", params=long).status_code == 422

    def test_a_purged_jobs_traces_come_from_its_history(
        self, client: TestClient, queries: FakeQueries, on: _Telemetry
    ) -> None:
        kept = {"trace_id": "t2", "trace_kept": True}
        unkept = {"trace_id": "t0", "trace_kept": False}
        error = {"type": "OSError", "message": "", "at": None, "trace_id": "t1"}
        queries.attempts = [
            {**history_job("j1", NOW), **kept, "error_history": [error]},
            {**history_job("j1", NOW), **unkept, "error_history": []},
        ]
        on.answers = [[span("s1")]]
        body = client.get("/analytics/jobs/j1/trace").json()
        assert [t["trace_id"] for t in body["traces"]] == ["t2", "t1"]
        queries.attempts = [{**history_job("j1", NOW), **unkept, "error_history": []}]
        assert "not kept" in client.get("/analytics/jobs/j1/trace").json()["reason"]
        queries.attempts = []
        assert client.get("/analytics/jobs/j1/trace").status_code == 404

    def test_system_per_process_with_cpu_over_the_time_observed(
        self, client: TestClient, on: _Telemetry
    ) -> None:
        w1 = {"service": "worker", "instance": "w-1", "at": NOW}
        counted = [
            {**w1, "metric": "process_cpu_seconds_total", "growth": 15.0, "seconds": 30},
            {**w1, "metric": "process_cpu_seconds_total", "growth": 0.0, "seconds": 0},
            {**w1, "metric": "reflowfy_logs_dropped_total", "growth": 3.0, "seconds": 30},
            {**w1, "instance": "no-memory", "metric": "x", "growth": 1.0, "seconds": 1},
        ]
        on.answers = [counted, [{**w1, "value": 5.0, "seen": NOW}], [{"at": NOW, "value": 2.0}]]
        body = client.get("/analytics/system", params={"from": ago(hours=1).isoformat()}).json()
        assert body["available"] and body["step_seconds"] == 60
        at = NOW.isoformat()
        assert body["processes"] == [
            {
                "service": "worker",
                "instance": "w-1",
                "last_seen_at": at,
                "logs_dropped": 3,
                "cpu_cores": [{"at": at, "value": 0.5}],
                "memory_bytes": [{"at": at, "value": 5.0}],
            }
        ]
        assert body["dlq_depth"] == [{"at": at, "value": 2.0}]

    def test_the_telemetry_reader_reads_its_own_database_and_is_closed(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        reader = _Telemetry()
        monkeypatch.setattr(analytics_routes, "connect_reader", lambda _: reader)
        reader.answers = [[]]
        given = get_telemetry(settings(telemetry=True, telemetry_database="spans"))
        assert telemetry_queries.spans(next(given), "t1") == ([], False)
        assert "FROM spans.otel_traces" in reader.sql[0]
        assert list(given) == [] and reader.closed == 1


class TestStatus:
    def test_it_reads_postgres_and_answers_with_clickhouse_down(
        self, client: TestClient, queries: FakeQueries, db: Session
    ) -> None:
        queries.down = True
        add_execution(db, "waiting", "completed", ago(minutes=10))
        body = client.get("/analytics/status").json()
        assert body["enabled"] is True and body["telemetry"] is False
        assert (body["retention_days"], body["max_range_days"]) == (30, 30)
        streams = {s["stream"]: s for s in body["streams"]}
        assert set(streams) == {"executions", "jobs", "pipeline_starts"}
        assert streams["executions"]["lag_seconds"] > 500
        assert streams["executions"]["synced_until"] is None and streams["jobs"]["lag_seconds"] == 0
        assert queries.asked == []

    def test_it_says_whether_telemetry_is_on(self, client: TestClient) -> None:
        overrides = app_module.app.dependency_overrides
        overrides[get_settings] = lambda: settings(telemetry=True)
        assert client.get("/analytics/status").json()["telemetry"] is True
