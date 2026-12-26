"""GET /system/health: the manager's report, part by part (reflow_manager/system_health.py)."""

import asyncio
import logging
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, cast

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from reflowfy.reflow_manager import system_health as sh
from reflowfy.store.models import Base, WorkerProcess
from reflowfy.store.states import HealthStatus


class _Events(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.seen: List[Dict[str, Any]] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.seen.append(
            {"event": getattr(record, "event", ""), "component": getattr(record, "component", "")}
        )


@pytest.fixture
def events() -> Any:
    handler = _Events()
    target = sh.logger
    old, propagate = target.level, target.propagate
    target.addHandler(handler)
    target.setLevel(logging.DEBUG)
    yield handler.seen
    target.removeHandler(handler)
    target.setLevel(old)
    target.propagate = propagate


@pytest.fixture
def factory(tmp_path: Path) -> Any:
    engine = create_engine(f"sqlite:///{tmp_path / 'health.db'}")
    Base.metadata.create_all(engine)
    yield sessionmaker(bind=engine)
    engine.dispose()


NOW = datetime(2026, 12, 19, 12, 0, 0)


def _worker(
    worker_id: str,
    *,
    beat_ago: float,
    stopped: bool = False,
    partitions: Optional[List[int]] = None,
    job: Optional[str] = None,
) -> WorkerProcess:
    beat = NOW - timedelta(seconds=beat_ago)
    return WorkerProcess(
        worker_id=worker_id,
        hostname="h",
        pid=1,
        version="1",
        heartbeat_seconds=10,
        started_at=beat - timedelta(seconds=int(worker_id[-1])),
        heartbeat_at=beat,
        stopped_at=beat if stopped else None,
        partitions=partitions or [],
        current_job_id=job,
        job_outcomes={},
    )


def test_worst_of_the_statuses() -> None:
    assert sh.worst([]) == HealthStatus.OK
    assert sh.worst([HealthStatus.OK, HealthStatus.DEGRADED]) == HealthStatus.DEGRADED
    assert (
        sh.worst([HealthStatus.DEGRADED, HealthStatus.DOWN, HealthStatus.OK]) == HealthStatus.DOWN
    )


class TestPostgres:
    def test_a_round_trip_on_another_database(self, factory: Any) -> None:
        with factory() as db:
            component = sh.postgres_component(db)

        assert component["status"] == HealthStatus.OK
        assert component["detail"].startswith("answering in ")
        assert "connections" not in component

    @pytest.mark.parametrize("used, status", [(31, HealthStatus.OK), (180, HealthStatus.DEGRADED)])
    def test_connections_of_max_on_postgresql(self, used: int, status: str) -> None:
        answers = {"pg_stat_activity": used, "max_connections": "200"}
        asked: List[str] = []

        def execute(statement: Any) -> Any:
            sql = str(statement)
            asked.append(sql)
            [answer] = [a for key, a in answers.items() if key in sql] or [None]
            return SimpleNamespace(scalar_one=lambda: answer)

        db = SimpleNamespace(
            get_bind=lambda: SimpleNamespace(dialect=SimpleNamespace(name="postgresql")),
            execute=execute,
        )

        component = sh.postgres_component(cast(Session, db))

        assert (component["connections"], component["max_connections"]) == (used, 200)
        assert component["status"] == status
        assert component["detail"].startswith(f"{used} of 200 connections")
        # max_connections is the server's: every database's sessions count against it.
        [counted] = [sql for sql in asked if "pg_stat_activity" in sql]
        assert "WHERE" not in counted


class TestWorkers:
    def test_rows_are_online_stale_or_stopped_and_old_ones_are_not_listed(
        self, factory: Any
    ) -> None:
        with factory() as db:
            db.add_all(
                [
                    _worker("w1", beat_ago=5),
                    _worker("w2", beat_ago=31),  # three beats of 10 s missed
                    _worker("w3", beat_ago=60, stopped=True),
                    _worker("w4", beat_ago=2 * 3600),  # killed long ago
                ]
            )
            db.commit()
            rows = sh.worker_rows(db, NOW)

        assert [(w["worker_id"], w["status"]) for w in rows] == [
            ("w1", "online"),
            ("w2", "stale"),
            ("w3", "stopped"),
        ]

    def test_none_online_is_down(self) -> None:
        component = sh.workers_component([{"status": "stale", "partitions": [0]}], [0])
        assert (component["status"], component["detail"]) == (HealthStatus.DOWN, "no worker online")
        assert component["stale"] == 1

    def test_a_partition_no_online_worker_holds_is_degraded(self) -> None:
        workers = [
            {"status": "online", "partitions": [0, 1], "current_job_id": "j"},
            {"status": "online", "partitions": [2], "current_job_id": None},
            {"status": "stale", "partitions": [3], "current_job_id": None},
        ]

        component = sh.workers_component(workers, [0, 1, 2, 3])

        assert component["status"] == HealthStatus.DEGRADED
        assert component["unassigned_partitions"] == [3]
        assert component["detail"] == (
            "2 online · 1 busy · 1 stale · partition 3 held by no worker"
        )

    def test_every_partition_held_is_ok(self) -> None:
        workers = [{"status": "online", "partitions": [0], "current_job_id": None}]

        component = sh.workers_component(workers, None)

        assert (component["status"], component["detail"]) == (HealthStatus.OK, "1 online · 0 busy")


class TestKafka:
    async def test_lag_per_partition(self, monkeypatch: pytest.MonkeyPatch) -> None:
        import reflowfy.core.kafka_lag as kafka_lag

        async def lags(conn: Any, topic: str, group: str) -> Dict[int, int]:
            assert (conn, topic, group) == ({"bootstrap_servers": "k"}, "reflow.jobs", "g")
            return {1: 5, 0: 1200}

        monkeypatch.setattr(kafka_lag, "partition_lags", lags)

        component = await sh.kafka_component(lambda: {"bootstrap_servers": "k"}, "reflow.jobs", "g")

        assert component["lag"] == 1205
        assert component["partitions"] == [
            {"partition": 0, "lag": 1200},
            {"partition": 1, "lag": 5},
        ]
        assert component["detail"] == "reflow.jobs lag 1,205 over 2 partitions"

    async def test_a_topic_with_no_partitions_is_degraded(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import reflowfy.core.kafka_lag as kafka_lag

        async def lags(*args: Any) -> Dict[int, int]:
            return {}

        monkeypatch.setattr(kafka_lag, "partition_lags", lags)

        component = await sh.kafka_component(dict, "t", "g")

        assert (component["status"], component["detail"]) == (
            HealthStatus.DEGRADED,
            "topic t has no partitions",
        )


def _manager() -> Dict[str, Any]:
    return {"name": "manager", "status": HealthStatus.OK, "detail": "reflow-manager"}


class TestCollect:
    async def test_local_mode_has_no_kafka_and_the_manager_runs_the_jobs(
        self, factory: Any
    ) -> None:
        report = await sh.collect(mode="local", manager=_manager(), session_factory=factory)

        assert report["status"] == HealthStatus.OK
        assert [c["name"] for c in report["components"]] == ["manager", "postgres", "workers"]
        assert report["components"][2]["detail"] == "jobs run in the manager (local mode)"
        assert report["workers"] == []

    async def test_distributed_mode_checks_partitions_against_the_workers(
        self, factory: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import reflowfy.core.kafka_lag as kafka_lag

        async def lags(*args: Any) -> Dict[int, int]:
            return {0: 0, 1: 7}

        monkeypatch.setattr(kafka_lag, "partition_lags", lags)
        monkeypatch.setattr(sh, "host_now", lambda: NOW)
        monkeypatch.setattr(sh, "database_now", lambda db: NOW)
        with factory() as db:
            db.add(_worker("w1", beat_ago=1, partitions=[0], job="j"))
            db.commit()

        report = await sh.collect(
            mode="distributed",
            manager=_manager(),
            session_factory=factory,
            kafka={"connect": dict, "topic": "reflow.jobs", "group_id": "g"},
        )

        by_name = {c["name"]: c for c in report["components"]}
        assert by_name["kafka"]["lag"] == 7
        assert by_name["workers"]["unassigned_partitions"] == [1]
        assert report["status"] == HealthStatus.DEGRADED
        assert [w["worker_id"] for w in report["workers"]] == ["w1"]
        assert report["checked_at"] == NOW.isoformat()

    async def test_the_workers_are_judged_on_the_database_clock(
        self, factory: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A manager whose clock runs far behind or ahead still sees a fresh beat online."""
        from sqlalchemy import select

        from reflowfy.store.db_clock import utc_now

        monkeypatch.setattr(sh, "host_now", lambda: datetime(1999, 1, 1))
        with factory() as db:
            beat = db.execute(select(utc_now())).scalar_one()
            row = _worker("w1", beat_ago=0, partitions=[0])
            row.started_at = row.heartbeat_at = beat
            db.add(row)
            db.commit()

        report = await sh.collect(mode="distributed", manager=_manager(), session_factory=factory)

        assert [(w["worker_id"], w["status"]) for w in report["workers"]] == [("w1", "online")]

    async def test_kafka_down_is_down_and_logged(
        self, factory: Any, monkeypatch: pytest.MonkeyPatch, events: List[Dict[str, Any]]
    ) -> None:
        import reflowfy.core.kafka_lag as kafka_lag

        async def hangs(*args: Any) -> Dict[int, int]:
            await asyncio.sleep(10)
            return {}

        monkeypatch.setattr(kafka_lag, "partition_lags", hangs)
        monkeypatch.setattr(sh, "KAFKA_PROBE_SECONDS", 0.01)

        report = await sh.collect(
            mode="distributed",
            manager=_manager(),
            session_factory=factory,
            kafka={"connect": dict, "topic": "t", "group_id": "g"},
        )

        by_name = {c["name"]: c for c in report["components"]}
        assert by_name["kafka"] == {
            "name": "kafka",
            "status": HealthStatus.DOWN,
            "detail": "probe failed: TimeoutError",
        }
        assert by_name["workers"]["status"] == HealthStatus.DOWN  # none registered
        assert {"event": "system_health_probe_failed", "component": "kafka"} in events

    async def test_postgres_down_makes_the_workers_unknown(
        self, events: List[Dict[str, Any]]
    ) -> None:
        class _Db:
            def execute(self, statement: Any) -> Any:
                raise ConnectionError("refused")

            def close(self) -> None: ...

        report = await sh.collect(
            mode="distributed", manager=_manager(), session_factory=_Db, kafka=None
        )

        by_name = {c["name"]: c for c in report["components"]}
        assert by_name["postgres"]["status"] == HealthStatus.DOWN
        assert by_name["workers"] == {
            "name": "workers",
            "status": HealthStatus.DOWN,
            "detail": "unknown: worker rows unreadable",
        }
        assert report["status"] == HealthStatus.DOWN
        assert {"event": "system_health_probe_failed", "component": "postgres"} in events

    async def test_unreadable_worker_rows(
        self, factory: Any, monkeypatch: pytest.MonkeyPatch, events: List[Dict[str, Any]]
    ) -> None:
        def unreadable(db: Session, now: datetime) -> List[Dict[str, Any]]:
            raise RuntimeError("no such table: worker_processes")

        monkeypatch.setattr(sh, "worker_rows", unreadable)

        report = await sh.collect(mode="distributed", manager=_manager(), session_factory=factory)

        by_name = {c["name"]: c for c in report["components"]}
        assert by_name["postgres"]["status"] == HealthStatus.OK
        assert by_name["workers"]["detail"] == "unknown: worker rows unreadable"
        assert {"event": "system_health_probe_failed", "component": "workers"} in events


class TestTheRoute:
    async def test_the_manager_route_reports_its_mode_and_state(
        self, factory: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from reflowfy.reflow_manager import app as app_mod

        monkeypatch.setattr(app_mod, "SessionLocal", factory)
        monkeypatch.setenv("EXECUTION_MODE", "local")
        monkeypatch.setattr(app_mod, "_db_ready", True)
        monkeypatch.setattr(app_mod, "_failed_components", [])

        report = await app_mod.system_health()

        manager = report["components"][0]
        assert (manager["status"], manager["detail"]) == (
            HealthStatus.OK,
            f"reflow-manager {app_mod.__version__}",
        )
        assert report["mode"] == "local"

        monkeypatch.setattr(app_mod, "_failed_components", ["pipeline_scheduler"])
        manager = (await app_mod.system_health())["components"][0]
        assert (manager["status"], manager["detail"]) == (
            HealthStatus.DEGRADED,
            "not running: pipeline_scheduler",
        )

        monkeypatch.setattr(app_mod, "_db_ready", False)
        manager = (await app_mod.system_health())["components"][0]
        assert (manager["status"], manager["detail"]) == (
            HealthStatus.DOWN,
            "starting: database not initialized yet",
        )

    async def test_distributed_mode_reads_the_kafka_settings(
        self, factory: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from reflowfy.reflow_manager import app as app_mod

        seen: Dict[str, Any] = {}

        async def collect(**kwargs: Any) -> Dict[str, Any]:
            seen.update(kwargs)
            return {}

        monkeypatch.setattr(sh, "collect", collect)
        monkeypatch.setenv("EXECUTION_MODE", "distributed")
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
        monkeypatch.setenv("KAFKA_TOPIC", "jobs-topic")
        monkeypatch.setenv("KAFKA_GROUP_ID", "the-workers")

        await app_mod.system_health()

        assert seen["mode"] == "distributed"
        assert seen["kafka"]["topic"] == "jobs-topic"
        assert seen["kafka"]["group_id"] == "the-workers"
        assert seen["kafka"]["connect"]()["bootstrap_servers"] == "kafka:9092"


async def test_a_misspelt_mode_is_reported_as_set_with_kafka_checked(
    factory: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Jobs go to Kafka then: the report left Kafka out and said they run in the manager."""
    from reflowfy.reflow_manager import app as app_mod

    seen: Dict[str, Any] = {}

    async def collect(**kwargs: Any) -> Dict[str, Any]:
        seen.update(kwargs)
        return {"mode": kwargs["mode"]}

    monkeypatch.setattr(sh, "collect", collect)
    monkeypatch.setenv("EXECUTION_MODE", "Distributed")

    assert (await app_mod.system_health())["mode"] == "Distributed"
    assert seen["mode"] == "distributed" and seen["kafka"] is not None


async def test_half_a_kafka_credential_is_kafkas_fault_not_a_500(
    factory: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from reflowfy.reflow_manager import app as app_mod

    monkeypatch.setattr(app_mod, "SessionLocal", factory)
    monkeypatch.setattr(app_mod, "_db_ready", True)
    monkeypatch.setenv("EXECUTION_MODE", "distributed")
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
    monkeypatch.setenv("KAFKA_SASL_MECHANISM", "PLAIN")
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "u")
    monkeypatch.delenv("KAFKA_SASL_PASSWORD", raising=False)

    report = await app_mod.system_health()

    [kafka] = [c for c in report["components"] if c["name"] == "kafka"]
    assert kafka["status"] == HealthStatus.DOWN and "probe failed" in kafka["detail"]


async def test_partition_lags_per_partition(monkeypatch: pytest.MonkeyPatch) -> None:
    """The shared lag helper (core/kafka_lag.py), as the destination's check sums it."""
    import aiokafka
    import aiokafka.admin
    from aiokafka.structs import TopicPartition

    from reflowfy.core.kafka_lag import partition_lags

    class Consumer:
        def __init__(self, **kwargs: Any) -> None: ...

        async def start(self) -> None: ...

        async def stop(self) -> None: ...

        def partitions_for_topic(self, topic: str) -> set:
            return {0, 1}

        def assign(self, tps: Any) -> None: ...

        async def end_offsets(self, tps: Any) -> Dict[Any, int]:
            return {TopicPartition("t", 0): 10, TopicPartition("t", 1): 4}

    class Admin:
        def __init__(self, **kwargs: Any) -> None: ...

        async def start(self) -> None: ...

        async def close(self) -> None: ...

        async def list_consumer_group_offsets(self, group: str) -> Dict[Any, Any]:
            return {TopicPartition("t", 0): SimpleNamespace(offset=7)}

    monkeypatch.setattr(aiokafka, "AIOKafkaConsumer", Consumer)
    monkeypatch.setattr(aiokafka.admin, "AIOKafkaAdminClient", Admin)

    assert await partition_lags({}, "t", "g") == {0: 3, 1: 4}
