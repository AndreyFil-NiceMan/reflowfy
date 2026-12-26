"""Runs whose manager stopped working on them, found without restarting the manager.

An abandoned distributed dispatch loop is started again; an execution abandoned while it
was planned, in either mode, is failed (a plan cannot be continued). Startup recovery does
both too, but only when a manager starts.
"""

import logging
import threading
from functools import partial
from typing import Callable

from sqlalchemy import and_, or_, select
from sqlalchemy.orm import Session
from sqlalchemy.sql.elements import ColumnElement

from reflowfy.observability.metrics import RecoveryResult, dispatch_recoveries
from reflowfy.reflow_manager import drive_loop
from reflowfy.reflow_manager.drive_loop import DRIVER_LEASE_SECONDS
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.factory import execution_mode, make_manager
from reflowfy.reflow_manager.lease import heartbeat_stale, new_owner
from reflowfy.reflow_manager.lease_keeper import live_plans
from reflowfy.reflow_manager.periodic import PeriodicTask
from reflowfy.reflow_manager.start import on_thread_of_its_own
from reflowfy.store.db_clock import utc_in
from reflowfy.store.models import Execution
from reflowfy.store.states import ExecutionState

logger = logging.getLogger(__name__)
Sessions = Callable[[], Session]


def _abandoned() -> ColumnElement[bool]:
    cutoff = utc_in(-DRIVER_LEASE_SECONDS)
    # A new plan, resume or retry has a short gap before its first driver claims it.
    return and_(
        Execution.state == ExecutionState.RUNNING,
        Execution.plan_complete.is_(True),
        Execution.distributed_plan.is_(True),
        or_(
            heartbeat_stale(DRIVER_LEASE_SECONDS),
            and_(Execution.driver_heartbeat_at.is_(None), Execution.updated_at < cutoff),
        ),
    )


def _abandoned_plan() -> ColumnElement[bool]:
    """Planning started, never finished, and no planner has renewed its lease.

    A ``pending`` run without a lease is not one: it was only just created, or waits for a
    thread to plan it. If its manager died, the next one to start fails it.
    """
    cutoff = utc_in(-DRIVER_LEASE_SECONDS)
    return and_(
        Execution.state.in_((ExecutionState.PENDING, ExecutionState.RUNNING)),
        Execution.plan_complete.is_(False),
        Execution.created_at < cutoff,
        or_(
            heartbeat_stale(DRIVER_LEASE_SECONDS),
            and_(
                Execution.state == ExecutionState.RUNNING,
                Execution.driver_heartbeat_at.is_(None),
                Execution.updated_at < cutoff,
            ),
        ),
    )


def _candidates(
    sessions: Sessions, abandoned: Callable[[], ColumnElement[bool]] = _abandoned
) -> list[str]:
    with sessions() as db:
        return list(
            db.scalars(
                select(Execution.execution_id)
                .where(abandoned())
                .order_by(Execution.updated_at, Execution.execution_id)
                .limit(16)
            )
        )


def _take_over(sessions: Sessions, execution_id: str) -> None:
    """Win the lease before doing any work. Another replica may have won the race."""
    driver = new_owner("dispatch")
    try:
        with sessions() as db:
            if not ExecutionManager(db).claim_driver(
                execution_id, driver, DRIVER_LEASE_SECONDS, _abandoned()
            ):
                return
            dispatch_recoveries.labels(result=RecoveryResult.CLAIMED).inc()
            logger.info(
                "Resuming abandoned dispatch loop",
                extra={"execution_id": execution_id, "event": "dispatch_recovered"},
            )
            # The plan and rates are already durable. No replanning or resetting
            # worker claims. The normal drive loop owns reclamation and release.
            pipeline_name, rate_limit = db.execute(
                select(Execution.pipeline_name, Execution.rate_limit).where(
                    Execution.execution_id == execution_id
                )
            ).one()
            runner = make_manager(db, mode="distributed").pipeline_runner
            runner.drive_claimed(execution_id, pipeline_name, rate_limit, driver)
    except Exception:
        dispatch_recoveries.labels(result=RecoveryResult.FAILED).inc()
        logger.exception(
            "Could not recover dispatch",
            extra={"execution_id": execution_id, "event": "dispatch_recovery_error"},
        )


def _fail_plans(sessions: Sessions, suspects: set[str]) -> set[str]:
    """Fail the abandoned plans already in ``suspects``; returns the ones seen now.

    Twice in a row, because every planner's lease looks stale just after the database was
    away for longer than the lease: a live one renews it before the next sweep. A plan of
    this process is known to be alive whatever its lease says.
    """
    seen = set(_candidates(sessions, _abandoned_plan)) - live_plans
    for execution_id in sorted(seen & suspects):
        try:
            with sessions() as db:
                if make_manager(db).pipeline_runner.fail_abandoned_plan(execution_id):
                    dispatch_recoveries.labels(result=RecoveryResult.PLAN_FAILED).inc()
        except Exception:
            logger.warning(
                "Could not fail an abandoned plan; the next sweep tries again",
                exc_info=True,
                extra={"execution_id": execution_id, "event": "plan_recovery_error"},
            )
    return seen


class Supervisor(PeriodicTask):
    """The sweep, every 30 s."""

    label = "Dispatch Supervisor"

    def __init__(self, sessions: Sessions) -> None:
        super().__init__()
        self._sessions = sessions
        self._distributed = execution_mode() == "distributed"
        self._active: dict[str, threading.Thread] = {}
        self._suspects: set[str] = set()

    @property
    def interval_seconds(self) -> float:
        return 30.0

    def _run_loop(self) -> None:
        # Startup recovery has only just looked.
        self._wake_event.wait(timeout=self.interval_seconds)
        super()._run_loop()

    def tick(self) -> None:
        try:
            self._suspects = _fail_plans(self._sessions, self._suspects)
            if not self._distributed:
                return  # a local plan's jobs died with the process that ran them
            self._active = {key: t for key, t in self._active.items() if t.is_alive()}
            for key in _candidates(self._sessions):
                # A sweep the database held up past stop() takes nothing over: the runs
                # are being handed to the next manager.
                if key in self._active or drive_loop.STOPPING.is_set():
                    continue
                # A recovered run can live for days: on a thread of its own, and never
                # inside the scan's transaction.
                self._active[key] = on_thread_of_its_own(
                    key, partial(_take_over, self._sessions, key)
                )
        except Exception:
            dispatch_recoveries.labels(result=RecoveryResult.SCAN_FAILED).inc()
            logger.exception("Recovery sweep failed", extra={"event": "dispatch_sweep_error"})
