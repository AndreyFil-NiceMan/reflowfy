"""The records a run's jobs set aside (``on_error="keep"``): listing them, running them again."""

import logging
import uuid
from itertools import groupby
from typing import Any, Dict, List, NamedTuple, cast

from sqlalchemy import func, insert, select, update
from sqlalchemy.orm import Session, undefer

from reflowfy.core.literal import literal
from reflowfy.core.record_steps import record_name
from reflowfy.core.registry import pipeline_registry
from reflowfy.core.runtime_params import PUSHED_RECORDS
from reflowfy.factories import SourceFactory
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.reflow_manager.redaction import public_row
from reflowfy.sources.static import StaticSource
from reflowfy.store.job_row import queued
from reflowfy.store.models import Execution, FailedRecord, Job

logger = logging.getLogger(__name__)

#: Records one retry takes; a run with more is asked again.
MAX_RETRIED = 1000
_READ_AT_ONCE = 100


class Retried(NamedTuple):
    requeued: int
    left: int
    """Failed records still waiting."""
    reopened: bool
    """The run had ended: it needs a new loop."""


def failed_records(db: Session, execution_id: str, limit: int, offset: int) -> List[Dict[str, Any]]:
    """A page of the run's failed records without their contents: those waiting first."""
    rows = db.scalars(
        select(FailedRecord)
        .where(FailedRecord.execution_id == execution_id)
        .order_by(
            FailedRecord.retry_job_id.isnot(None),
            FailedRecord.created_at,
            FailedRecord.job_id,
            FailedRecord.position,
        )
        .limit(limit)
        .offset(offset)
    )
    return [public_row(row) for row in rows]


def retry_failed_records(db: Session, execution_id: str) -> Retried:
    """Put the run's failed records in new jobs and open the run again, in one commit.

    A new job is a copy of the one that failed on them, with those records for its source: it
    runs every step on them, with that job's params.
    """
    jobs = JobManager(db)
    jobs.lock_execution(execution_id)  # so no two retries take the same records
    waiting = (FailedRecord.execution_id == execution_id, FailedRecord.retry_job_id.is_(None))
    total = db.scalar(select(func.count()).select_from(FailedRecord).where(*waiting)) or 0
    requeued = new_jobs = 0
    while requeued < min(total, MAX_RETRIED):
        rows = db.scalars(
            select(FailedRecord)
            .options(undefer(FailedRecord.record))
            .where(*waiting)
            .order_by(FailedRecord.job_id, FailedRecord.position)
            .limit(_READ_AT_ONCE)
        ).all()
        for job_id, failed in groupby(rows, key=lambda row: row.job_id):
            _new_job(db, job_id, list(failed))
            new_jobs += 1
        requeued += len(rows)
        for row in rows:
            db.expunge(row)  # its record is in the new job
    if requeued:
        db.execute(
            update(Execution)
            .where(Execution.execution_id == execution_id)
            .values(
                total_jobs=Execution.total_jobs + new_jobs,
                records_failed=Execution.records_failed - requeued,
            )
        )
    reopened = requeued > 0 and ExecutionManager(db).reopen_execution(execution_id) is not None
    db.commit()
    if requeued:
        logger.info(
            "Running %d failed record(s) again in %d new job(s)",
            requeued,
            new_jobs,
            extra={
                "event": "failed_records_requeued",
                "execution_id": execution_id,
                "records": requeued,
                "jobs": new_jobs,
            },
        )
    return Retried(requeued, total - requeued, reopened)


def _new_job(db: Session, job_id: str, failed: List[FailedRecord]) -> None:
    payload, batch_number = db.execute(
        select(Job.job_payload, Job.batch_number).where(Job.job_id == job_id)
    ).one()
    original = cast(Dict[str, Any], payload)
    new_id = str(uuid.uuid4())
    source = StaticSource(literal([row.record for row in failed]))
    context = {**original["metadata"]}
    context["runtime_params"] = _pushed_for(failed, original, context.get("runtime_params") or {})
    db.execute(
        insert(Job).values(
            job_id=new_id,
            execution_id=failed[0].execution_id,
            batch_number=batch_number,
            job_payload={
                **original,
                "job_id": new_id,
                "metadata": context,
                "job_params": _pushed_for(failed, original, original.get("job_params") or {}),
                "source": SourceFactory.serialize(source, pipeline_name=original["pipeline_name"]),
            },
            **queued(),
        )
    )
    db.execute(
        update(FailedRecord)
        .where(
            FailedRecord.job_id == job_id,
            FailedRecord.position.in_([row.position for row in failed]),
        )
        .values(retry_job_id=new_id, record=None)
        .execution_options(synchronize_session=False)
    )


def _pushed_for(
    failed: List[FailedRecord], original: Dict[str, Any], params: Dict[str, Any]
) -> Dict[str, Any]:
    """``params`` with the ``pushed_records`` that fetched the ``failed`` ones: a step that looks
    for each pushed ID would else miss those whose records were sent. All of them stay when
    the pipeline's ``record_key`` does not say which."""
    pushed = params.get(PUSHED_RECORDS)
    field = getattr(pipeline_registry.get(original["pipeline_name"]), "record_key", None)
    if not isinstance(pushed, list) or field is None:
        return params
    names = {row.record_key for row in failed}
    found: Dict[Any, List[Any]] = {}
    for record in cast(List[Any], pushed):
        name = record_name(field, record if isinstance(record, dict) else {field: record})
        if name is not None and name in names:
            found.setdefault(name, []).append(record)
    if len(found) < len(names):
        return params
    return {**params, PUSHED_RECORDS: [record for same in found.values() for record in same]}
