"""Storing the records a job's steps set aside (``on_error="keep"``)."""

import json
from typing import Any, Dict, List, Sequence, Tuple

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from reflowfy.core.exceptions import failure_type
from reflowfy.core.secrets import mask_error_text
from reflowfy.execution.kept_records import KeptRecord
from reflowfy.store.models import Execution, FailedRecord

#: What a job, and all the jobs of a run, may leave in the database to be run again. (The
#: number of records per job is ``core.record_steps.MAX_KEPT_PER_JOB``.)
MAX_JOB_BYTES = 1024 * 1024
MAX_RUN_RECORDS = 10_000
MAX_RUN_BYTES = 100 * 1024 * 1024


async def kept_so_far(db: AsyncSession, execution_id: str) -> Tuple[int, int]:
    """How many records the run has waiting, and their bytes."""
    row = await db.execute(
        select(func.count(), func.coalesce(func.sum(FailedRecord.size_bytes), 0)).where(
            FailedRecord.execution_id == execution_id, FailedRecord.retry_job_id.is_(None)
        )
    )
    records, size = row.one()
    return int(records), int(size)


def check_room(kept: Sequence[KeptRecord], waiting: int, waiting_bytes: int) -> None:
    """Raise the first record's error, saying why, when ``kept`` may not be stored: the job
    fails as with ``on_error="fail"``."""
    try:
        size = sum(len(_encoded(record)) for record in kept)
    except (TypeError, ValueError) as exc:
        raise kept[0].refused(f"it is not JSON ({type(exc).__name__})") from exc
    if size > MAX_JOB_BYTES:
        why = f"the job's failed records take {size:,} bytes, more than {MAX_JOB_BYTES:,}"
    elif waiting + len(kept) > MAX_RUN_RECORDS:
        why = f"the run already keeps {waiting:,} failed records (at most {MAX_RUN_RECORDS:,})"
    elif waiting_bytes + size > MAX_RUN_BYTES:
        why = (
            f"the run's failed records already take {waiting_bytes:,} bytes "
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
