"""``GET /system/health``: is the platform healthy, part by part.

Components, each ``ok`` / ``degraded`` / ``down`` with a one-line ``detail``:

- ``manager``: this process (``degraded`` when a background component failed to start);
- ``postgres``: a round trip, and connections in use of ``max_connections``;
- ``kafka`` (distributed mode): reachable, and how far the workers' group is behind on
  the job topic, per partition;
- ``workers``: in distributed mode the ``worker_processes`` rows (``worker/presence.py``):
  online, stale (missed three beats: killed, or cannot reach Postgres) or stopped; and
  which partitions no online worker holds. In local mode jobs run in the manager.

The overall ``status`` is the worst component's. A probe that raises makes its component
``down`` and is logged (``system_health_probe_failed``, the error type only).
"""

import asyncio
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Dict, List, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

from reflowfy.observability.logging import get_logger
from reflowfy.reflow_manager.redaction import public_row
from reflowfy.store.db_clock import database_now
from reflowfy.store.models import WorkerProcess
from reflowfy.store.states import HealthStatus, WorkerStatus

logger = get_logger("reflow_manager.system_health")

#: A worker that missed this many of its own beats is stale.
MISSED_BEATS = 3
#: Stopped or stale workers are still listed for this long after their last beat.
LISTED_FOR = timedelta(hours=1)
#: Seconds the Kafka probe may take before Kafka counts as down.
KAFKA_PROBE_SECONDS = 5.0


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def worst(statuses: List[str]) -> str:
    """The worst of ``statuses`` (``ok`` for none)."""
    return max(statuses, key=HealthStatus.ALL.index, default=HealthStatus.OK)


def _failed(component: str, exc: BaseException) -> Dict[str, Any]:
    logger.warning(
        "Health probe of %s failed: %s",
        component,
        type(exc).__name__,
        extra={
            "event": "system_health_probe_failed",
            "component": component,
            "error_type": type(exc).__name__,
        },
    )
    return {
        "name": component,
        "status": HealthStatus.DOWN,
        "detail": f"probe failed: {type(exc).__name__}",
    }


def postgres_component(db: Session) -> Dict[str, Any]:
    """A round trip; on PostgreSQL also the connections in use of ``max_connections``."""
    started = time.monotonic()
    db.execute(text("SELECT 1"))
    latency_ms = round((time.monotonic() - started) * 1000, 1)
    component: Dict[str, Any] = {
        "name": "postgres",
        "status": HealthStatus.OK,
        "latency_ms": latency_ms,
    }
    if db.get_bind().dialect.name != "postgresql":
        component["detail"] = f"answering in {latency_ms} ms"
        return component
    used = int(
        db.execute(
            text("SELECT count(*) FROM pg_stat_activity")  # max_connections is the server's
        ).scalar_one()
    )
    limit = int(db.execute(text("SHOW max_connections")).scalar_one())
    component.update(
        connections=used,
        max_connections=limit,
        detail=f"{used} of {limit} connections · {latency_ms} ms",
    )
    if used >= 0.9 * limit:
        component["status"] = HealthStatus.DEGRADED
    return component


def worker_rows(db: Session, now: datetime) -> List[Dict[str, Any]]:
    """Every worker beaten within :data:`LISTED_FOR`, newest first, with its ``status``:
    ``online``, ``stale`` (missed :data:`MISSED_BEATS` beats) or ``stopped``."""
    rows = (
        db.query(WorkerProcess)
        .filter(WorkerProcess.heartbeat_at >= now - LISTED_FOR)
        .order_by(WorkerProcess.started_at.desc(), WorkerProcess.worker_id)
        .all()
    )
    listed: List[Dict[str, Any]] = []
    for row in rows:
        stale_after = row.heartbeat_at + timedelta(seconds=MISSED_BEATS * row.heartbeat_seconds)
        if row.stopped_at is not None:
            state = WorkerStatus.STOPPED
        elif now > stale_after:
            state = WorkerStatus.STALE
        else:
            state = WorkerStatus.ONLINE
        listed.append({**public_row(row), "status": state})
    return listed


def workers_component(
    workers: List[Dict[str, Any]], topic_partitions: Optional[List[int]]
) -> Dict[str, Any]:
    """Online / busy / stale counts; ``down`` with none online, ``degraded`` while a
    partition of the job topic is held by no online worker (its jobs wait)."""
    online = [w for w in workers if w["status"] == WorkerStatus.ONLINE]
    stale = [w for w in workers if w["status"] == WorkerStatus.STALE]
    busy = [w for w in online if w["current_job_id"]]
    held = {p for w in online for p in w["partitions"]}
    unassigned = sorted(set(topic_partitions or []) - held)
    component: Dict[str, Any] = {
        "name": "workers",
        "online": len(online),
        "busy": len(busy),
        "stale": len(stale),
        "unassigned_partitions": unassigned,
    }
    if not online:
        component.update(status=HealthStatus.DOWN, detail="no worker online")
        return component
    detail = f"{len(online)} online · {len(busy)} busy"
    if stale:
        detail += f" · {len(stale)} stale"
    if unassigned:
        component.update(
            status=HealthStatus.DEGRADED,
            detail=f"{detail} · partition {', '.join(map(str, unassigned))} held by no worker",
        )
    else:
        component.update(status=HealthStatus.OK, detail=detail)
    return component


async def kafka_component(
    connect: Callable[[], Dict[str, Any]], topic: str, group_id: str
) -> Dict[str, Any]:
    """How far the workers' group is behind on ``topic``, per partition. ``connect`` gives
    the connection's arguments (it raises for settings that cannot work)."""
    from reflowfy.core.kafka_lag import partition_lags

    lags = await asyncio.wait_for(
        partition_lags(connect(), topic, group_id), timeout=KAFKA_PROBE_SECONDS
    )
    total = sum(lags.values())
    component: Dict[str, Any] = {
        "name": "kafka",
        "status": HealthStatus.OK,
        "topic": topic,
        "group_id": group_id,
        "lag": total,
        "partitions": [{"partition": p, "lag": lag} for p, lag in sorted(lags.items())],
    }
    if not lags:
        component.update(status=HealthStatus.DEGRADED, detail=f"topic {topic} has no partitions")
    else:
        component["detail"] = f"{topic} lag {total:,} over {len(lags)} partitions"
    return component


async def _guarded(name: str, probe: Awaitable[Dict[str, Any]]) -> Dict[str, Any]:
    try:
        return await probe
    except Exception as exc:
        return _failed(name, exc)


def _database_part(session_factory: Any) -> Dict[str, Any]:
    """Postgres and the worker rows, on one session (run in a thread). The rows are
    judged against the database's now: their beats are stamped with its clock."""
    db: Session = session_factory()
    try:
        try:
            postgres = postgres_component(db)
        except Exception as exc:
            return {"postgres": _failed("postgres", exc), "workers": None}
        try:
            workers: Optional[List[Dict[str, Any]]] = worker_rows(db, database_now(db))
        except Exception as exc:
            _failed("workers", exc)
            workers = None
        return {"postgres": postgres, "workers": workers}
    finally:
        db.close()


async def collect(
    *,
    mode: str,
    manager: Dict[str, Any],
    session_factory: Any,
    kafka: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """The whole report. ``kafka`` (``connect``, ``topic``, ``group_id``) only in
    distributed mode; the database part runs in a thread beside the Kafka probe."""
    now = _now()
    database = asyncio.to_thread(_database_part, session_factory)
    if mode == "distributed" and kafka is not None:
        db_part, kafka_part = await asyncio.gather(
            database,
            _guarded("kafka", kafka_component(kafka["connect"], kafka["topic"], kafka["group_id"])),
        )
    else:
        db_part, kafka_part = await database, None

    components: List[Dict[str, Any]] = [manager, db_part["postgres"]]
    if kafka_part is not None:
        components.append(kafka_part)
    workers: List[Dict[str, Any]] = []
    if mode != "distributed":
        components.append(
            {
                "name": "workers",
                "status": HealthStatus.OK,
                "detail": "jobs run in the manager (local mode)",
            }
        )
    elif db_part["workers"] is None:
        components.append(
            {
                "name": "workers",
                "status": HealthStatus.DOWN,
                "detail": "unknown: worker rows unreadable",
            }
        )
    else:
        workers = db_part["workers"]
        topic_partitions = (
            [p["partition"] for p in kafka_part.get("partitions", [])] if kafka_part else None
        )
        components.append(workers_component(workers, topic_partitions))
    return {
        "status": worst([c["status"] for c in components]),
        "checked_at": now.isoformat(),
        "mode": mode,
        "components": components,
        "workers": workers,
    }
