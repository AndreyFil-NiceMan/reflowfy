"""Restart abandoned distributed dispatch loops without restarting the manager."""

import asyncio
import logging
import os
import socket
import threading
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from functools import partial
from typing import AsyncGenerator, Callable, Optional

from sqlalchemy import and_, or_, select, update
from sqlalchemy.orm import Session
from sqlalchemy.sql.elements import ColumnElement

from reflowfy.observability.metrics import dispatch_recoveries
from reflowfy.reflow_manager.drive_loop import DRIVER_LEASE_SECONDS
from reflowfy.reflow_manager.factory import make_manager
from reflowfy.reflow_manager.start import on_thread_of_its_own
from reflowfy.store.models import Execution
from reflowfy.store.states import ExecutionState

logger = logging.getLogger(__name__)
Sessions = Callable[[], Session]


def _abandoned(now: datetime) -> ColumnElement[bool]:
    cutoff = now - timedelta(seconds=DRIVER_LEASE_SECONDS)
    # A new plan, resume or retry has a short gap before its first driver claims it.
    return and_(
        Execution.state == ExecutionState.RUNNING,
        Execution.plan_complete.is_(True),
        Execution.distributed_plan.is_(True),
        or_(
            Execution.driver_heartbeat_at < cutoff,
            and_(Execution.driver_heartbeat_at.is_(None), Execution.updated_at < cutoff),
        ),
    )


def _candidates(sessions: Sessions) -> list[str]:
    with sessions() as db:
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        return list(
            db.scalars(
                select(Execution.execution_id)
                .where(_abandoned(now))
                .order_by(Execution.updated_at, Execution.execution_id)
                .limit(16)
            )
        )


def _take_over(sessions: Sessions, execution_id: str) -> None:
    """Win the lease before doing any work. Another replica may have won the race."""
    driver = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
    try:
        with sessions() as db:
            now = datetime.now(timezone.utc).replace(tzinfo=None)
            row = db.execute(
                update(Execution)
                .where(Execution.execution_id == execution_id, _abandoned(now))
                .values(driver_id=driver, driver_heartbeat_at=now)
                .returning(Execution.pipeline_name, Execution.rate_limit)
                .execution_options(synchronize_session=False)
            ).first()
            db.commit()
            if row is None:
                return
            dispatch_recoveries.labels(result="claimed").inc()
            logger.info(
                "Resuming abandoned dispatch loop",
                extra={"execution_id": execution_id, "event": "dispatch_recovered"},
            )
            # The plan and rates are already durable. No replanning or resetting
            # worker claims. The normal drive loop owns reclamation and release.
            runner = make_manager(db, mode="distributed").pipeline_runner
            runner.drive_claimed(execution_id, row[0], row[1], driver)
    except Exception:
        dispatch_recoveries.labels(result="failed").inc()
        logger.exception(
            "Could not recover dispatch",
            extra={"execution_id": execution_id, "event": "dispatch_recovery_error"},
        )


async def _watch(sessions: Sessions) -> None:
    active: dict[str, threading.Thread] = {}
    while True:
        await asyncio.sleep(30)
        try:
            active = {key: t for key, t in active.items() if t.is_alive()}
            for key in await asyncio.to_thread(_candidates, sessions):
                if key in active:
                    continue
                # A recovered run can live for days. Never occupy the API's shared
                # executor or hold the scan transaction while it is running.
                active[key] = on_thread_of_its_own(key, partial(_take_over, sessions, key))
        except Exception:
            dispatch_recoveries.labels(result="scan_failed").inc()
            logger.exception("Recovery sweep failed", extra={"event": "dispatch_sweep_error"})


@asynccontextmanager
async def supervise(sessions: Sessions) -> AsyncGenerator[None, None]:
    task: Optional[asyncio.Task[None]] = None
    if os.getenv("EXECUTION_MODE", "distributed") == "distributed":
        task = asyncio.create_task(_watch(sessions))
    try:
        yield
    finally:
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
