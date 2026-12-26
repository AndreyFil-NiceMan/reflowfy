"""Start the child runs that jobs asked for (``start_pipeline`` / ``pipeline_destination``).

A worker saves a job's requests as ``pipeline_starts`` rows (status ``pending``) in the
same transaction that marks the job ``completed``. This poller, on every manager, claims
pending rows (``FOR UPDATE SKIP LOCKED``, so two managers never take the same one),
stages each child execution in the poll's own transaction and marks the row
``started`` — one commit, as the DLQ scheduler does — and only then starts the runs. A
row is never started twice: the child's execution id is the row's primary key.

A row whose run can never start (its pipeline is gone from this process, its params no
longer validate) is marked ``failed`` with the reason. The parent's job has already
completed: a child that cannot start does not fail it.
"""

import logging
import os
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

from sqlalchemy.orm import Session

from reflowfy.core.push_pipeline import RECORDS_PARAM
from reflowfy.observability import metrics
from reflowfy.reflow_manager.database import SessionLocal
from reflowfy.reflow_manager.periodic import PeriodicTask
from reflowfy.reflow_manager.start import stage_execution, start_in_background
from reflowfy.store.models import Execution, PipelineStart
from reflowfy.store.states import ExecutionTrigger, PipelineStartStatus

logger = logging.getLogger(__name__)

#: A run staged in the poll's transaction: (execution_id, pipeline_name, runtime_params).
Staged = Tuple[str, str, Dict[str, Any]]

#: Rows claimed per poll.
POLL_BATCH = 100


def poll_seconds() -> float:
    """``PIPELINE_START_POLL_SECONDS`` (default 2)."""
    return float(os.getenv("PIPELINE_START_POLL_SECONDS", "2"))


def child_params(row: PipelineStart) -> Dict[str, Any]:
    """The child run's runtime params: its own params, plus the records it was pushed."""
    params: Dict[str, Any] = dict(row.params or {})
    if row.records is not None:
        params[RECORDS_PARAM] = row.records
    return params


def _parent_pipeline(db: Session, row: PipelineStart) -> str:
    parent = db.get(Execution, row.parent_execution_id)
    return parent.pipeline_name if parent is not None else "unknown"


class PipelineStartPoller(PeriodicTask):
    """Starts pending ``pipeline_starts`` rows every :func:`poll_seconds`."""

    label = "Pipeline Start Poller"

    def __init__(
        self,
        pipeline_runner_factory: Callable[..., Any],
        interval: Optional[float] = None,
    ):
        super().__init__()
        self.pipeline_runner_factory = pipeline_runner_factory
        self._interval = poll_seconds() if interval is None else interval

    @property
    def interval_seconds(self) -> float:
        return self._interval

    def tick(self) -> None:
        self.poll()

    def poll(self) -> List[str]:
        """Start what is pending; the execution ids started."""
        db = SessionLocal()
        try:
            rows = (
                db.query(PipelineStart)
                .filter(PipelineStart.status == PipelineStartStatus.PENDING)
                .order_by(PipelineStart.created_at)
                .limit(POLL_BATCH)
                .with_for_update(skip_locked=True)
                .all()
            )
            if not rows:
                return []
            staged = [run for run in (self._stage(db, row) for row in rows) if run is not None]
            # The child executions and the rows marked started are one commit; the runs
            # start after it (see start.stage_execution).
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()
        for execution_id, pipeline_name, params in staged:
            start_in_background(
                self.pipeline_runner_factory, execution_id, pipeline_name, params, log=logger
            )
        return [run[0] for run in staged]

    def _stage(self, db: Session, row: PipelineStart) -> Optional[Staged]:
        parent_pipeline = _parent_pipeline(db, row)
        params = child_params(row)
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        log_extra: Dict[str, Any] = {
            "execution_id": row.execution_id,
            "parent_execution_id": row.parent_execution_id,
            "parent_job_id": row.parent_job_id,
            "pipeline_name": row.pipeline_name,
            "depth": row.depth,
        }
        if db.get(Execution, row.execution_id) is not None:
            # Staged by an earlier poll whose row update was lost: never start it twice.
            row.status = PipelineStartStatus.STARTED
            row.started_at = row.started_at or now
            return None
        try:
            with db.begin_nested():
                stage_execution(
                    db,
                    row.execution_id,
                    row.pipeline_name,
                    params,
                    triggered_by=ExecutionTrigger.PIPELINE_START,
                    rate_limit=row.rate_limit,
                    parent_execution_id=row.parent_execution_id,
                    depth=row.depth,
                )
        except Exception as exc:
            row.status = PipelineStartStatus.FAILED
            row.error = str(exc)[:2000]
            row.started_at = now
            logger.warning(
                "Child pipeline %s not started: %s",
                row.pipeline_name,
                exc,
                extra={"event": "pipeline_start_failed", **log_extra},
            )
            metrics.pipeline_starts_total.labels(
                pipeline=parent_pipeline,
                target=row.pipeline_name,
                status=metrics.StartOutcome.FAILED,
            ).inc()
            return None
        row.status = PipelineStartStatus.STARTED
        row.started_at = now
        if row.records is not None:
            # The records are cleared once the child's plan is saved (mark_plan_complete):
            # until then this row is the only copy of them in the database.
            row.records_count = len(row.records)
        logger.info(
            "Started child pipeline %s (%d records)",
            row.pipeline_name,
            row.records_count or 0,
            extra={"event": "pipeline_started", **log_extra},
        )
        metrics.pipeline_starts_total.labels(
            pipeline=parent_pipeline, target=row.pipeline_name, status=metrics.StartOutcome.STARTED
        ).inc()
        return row.execution_id, row.pipeline_name, params


_poller: Optional[PipelineStartPoller] = None


def init_start_poller(pipeline_runner_factory: Callable[..., Any]) -> PipelineStartPoller:
    """Create and start the manager's poller."""
    global _poller
    _poller = PipelineStartPoller(pipeline_runner_factory)
    _poller.start()
    return _poller


def stop_start_poller() -> None:
    """Stop the manager's poller, if running."""
    global _poller
    if _poller is not None:
        _poller.stop()
        _poller = None
