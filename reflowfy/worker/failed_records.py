"""Storing the records a job's steps set aside (``on_error="keep"``)."""

import json
from typing import Any, Dict, List, NamedTuple, Optional, Sequence

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from reflowfy.core.exceptions import failure_type
from reflowfy.core.record_steps import MAX_KEPT_PER_JOB
from reflowfy.core.secrets import mask_error_text
from reflowfy.execution.kept_records import KeptRecord
from reflowfy.store.models import Execution, FailedRecord

#: What a job, and all the jobs of a run, may leave in the database to be run again. (The
#: number of records per job is ``core.record_steps.MAX_KEPT_PER_JOB``.)
MAX_JOB_BYTES = 1024 * 1024
MAX_RUN_RECORDS = 10_000
MAX_RUN_BYTES = 100 * 1024 * 1024


class Stored(NamedTuple):
    """Failed records stored already, and their bytes."""

    run: int = 0
    run_bytes: int = 0
    """Of the run: those that wait to be run again."""
    job: int = 0
    job_bytes: int = 0
    """Of the job: what the slices it sent before set aside."""


async def stored_so_far(db: AsyncSession, execution_id: str, job_id: str) -> Stored:
    size = func.coalesce(func.sum(FailedRecord.size_bytes), 0)
    of_run = (FailedRecord.execution_id == execution_id, FailedRecord.retry_job_id.is_(None))
    run = (await db.execute(select(func.count(), size).where(*of_run))).one()
    job = (await db.execute(select(func.count(), size).where(FailedRecord.job_id == job_id))).one()
    return Stored(int(run[0]), int(run[1]), int(job[0]), int(job[1]))


def check_room(kept: Sequence[KeptRecord], stored: Stored, job_records: Optional[int]) -> None:
    """Raise the first record's error, saying why, when ``kept`` may not be stored: the job
    fails as with ``on_error="fail"``. ``job_records``: how many the job has, on its last slice.
    """
    of_job = stored.job + len(kept)
    try:
        size = sum(len(_encoded(record)) for record in kept)
    except (TypeError, ValueError) as exc:
        raise kept[0].refused(f"it is not JSON ({type(exc).__name__})") from exc
    if of_job == job_records:
        why = "every record of the job failed"
    elif of_job > MAX_KEPT_PER_JOB:
        why = f"more than {MAX_KEPT_PER_JOB} of the job's records failed"
    elif stored.job_bytes + size > MAX_JOB_BYTES:
        why = (
            f"the job's failed records take {stored.job_bytes + size:,} bytes, "
            f"more than {MAX_JOB_BYTES:,}"
        )
    elif stored.run + len(kept) > MAX_RUN_RECORDS:
        why = f"the run already keeps {stored.run:,} failed records (at most {MAX_RUN_RECORDS:,})"
    elif stored.run_bytes + size > MAX_RUN_BYTES:
        why = (
            f"the run's failed records already take {stored.run_bytes:,} bytes "
            f"(at most {MAX_RUN_BYTES:,})"
        )
    else:
        return
    raise kept[0].refused(why)


async def insert_failed(
    db: AsyncSession, execution_id: str, job_id: str, kept: Sequence[KeptRecord]
) -> None:
    """Store ``kept`` and count them on the run, in the caller's transaction. One stored
    already (the answer to the commit was lost) is left as it is."""
    rows: List[Dict[str, Any]] = [
        {
            "job_id": job_id,
            "position": record.position,
            "execution_id": execution_id,
            "record_key": record.error.culprit_key,
            "transformation": record.error.transformation_name,
            "error_type": failure_type(record.error),
            "error_message": mask_error_text(str(record.error)),
            "record": record.record,
            "size_bytes": len(_encoded(record)),
        }
        for record in kept
    ]
    stored = await db.execute(
        insert(FailedRecord)
        .values(rows)
        .on_conflict_do_nothing(index_elements=["job_id", "position"])
        .returning(FailedRecord.position)
    )
    new = len(stored.all())
    await db.execute(
        update(Execution)
        .where(Execution.execution_id == execution_id)
        .values(records_failed=func.coalesce(Execution.records_failed, 0) + new)
    )


def _encoded(record: KeptRecord) -> str:
    return json.dumps(record.record, allow_nan=False)
