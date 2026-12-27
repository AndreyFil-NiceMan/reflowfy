"""Storing the records a job's steps set aside (``on_error="keep"``)."""

import json
import math
import os
from typing import Any, Dict, List, NamedTuple, Optional, Sequence

from sqlalchemy import exists, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from reflowfy.core.exceptions import failure_type
from reflowfy.core.record_steps import MAX_KEPT_PER_JOB
from reflowfy.core.secrets import mask_error_text
from reflowfy.execution.kept_records import KeptRecord
from reflowfy.store.failed_rows import EMPTIED, add_waiting
from reflowfy.store.models import FailedRecord, Job
from reflowfy.store.states import JobState

#: What a job, and all the jobs of a run, may leave in the database to be run again. (The
#: number of records per job is ``core.record_steps.MAX_KEPT_PER_JOB``.)
MAX_JOB_BYTES = 1024 * 1024
MAX_RUN_RECORDS = 10_000
MAX_RUN_BYTES = 100 * 1024 * 1024
#: What all runs together may keep, in MiB, without ``FAILED_RECORDS_MAX_MB``.
DEFAULT_MAX_MB = 1024


def max_bytes() -> float:
    """What the contents of the failed records of all runs may take together
    (``FAILED_RECORDS_MAX_MB``; 0: no limit). ``ValueError`` for anything but a number of MiB.

    Jobs that end at the same moment each see the room before the others take it, so the
    table can pass it by what those few store.
    """
    raw = os.getenv("FAILED_RECORDS_MAX_MB", "").strip() or str(DEFAULT_MAX_MB)
    try:
        limit = float(raw)
    except ValueError:
        limit = -1.0
    if not (math.isfinite(limit) and limit >= 0):
        raise ValueError(
            f"FAILED_RECORDS_MAX_MB must be a number of MiB (0: no limit), not {raw!r}"
        )
    return limit * 1024 * 1024 or math.inf


class Stored(NamedTuple):
    """Failed records stored already, and their bytes."""

    run: int = 0
    run_bytes: int = 0
    """Of the run: those that wait to be run again."""
    job: int = 0
    job_bytes: int = 0
    """Of the job: what the slices it sent before set aside."""
    all_bytes: Optional[int] = None
    """Of every run: those whose contents are still needed. None for a job that runs failed
    records again: what it stores had its room before (``insert_failed`` moves it)."""


async def stored_so_far(db: AsyncSession, execution_id: str, job_id: str) -> Stored:
    size = func.coalesce(func.sum(FailedRecord.size_bytes), 0)
    of_run = (FailedRecord.execution_id == execution_id, FailedRecord.retry_job_id.is_(None))
    run = (await db.execute(select(func.count(), size).where(*of_run))).one()
    job = (await db.execute(select(func.count(), size).where(FailedRecord.job_id == job_id))).one()
    total: Optional[int] = None
    retry = (FailedRecord.execution_id == execution_id, FailedRecord.retry_job_id == job_id)
    if not (await db.execute(select(exists().where(*retry)))).scalar_one():
        # Reads the table: 0.5 s for a full 1 GiB of 1 KB records, in a job that has failed ones.
        # Not what a retry sent already: that is deleted as its run ends.
        sent = exists().where(
            Job.job_id == FailedRecord.retry_job_id, Job.state.in_(JobState.WENT_WELL)
        )
        total = int((await db.execute(select(size).where(~sent))).scalar_one())
    return Stored(int(run[0]), int(run[1]), int(job[0]), int(job[1]), total)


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
    elif stored.all_bytes is not None and stored.all_bytes + size > max_bytes():
        why = (
            f"the failed records of all runs already take {stored.all_bytes:,} bytes "
            f"(at most {max_bytes():,.0f}: FAILED_RECORDS_MAX_MB)"
        )
    else:
        return
    raise kept[0].refused(why)


async def insert_failed(
    db: AsyncSession, execution_id: str, job_id: str, kept: Sequence[KeptRecord]
) -> None:
    """Store ``kept`` and count them on the run, in the caller's transaction. One stored
    already (the answer to the commit was lost) is left as it is. The contents of a record that
    failed again move: the row of the time before loses them, so they never count twice."""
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
    new = set(stored.scalars())
    await db.execute(add_waiting(execution_id, len(new)))
    # A retry job has its records in this order (``/retry-failed-records``). One sent in slices
    # does not know what its record_type check left out, and may empty the row of another record:
    # its rows never wait again (it sent some), so only how many are emptied counts.
    before = (
        select(FailedRecord.position)
        .where(FailedRecord.execution_id == execution_id, FailedRecord.retry_job_id == job_id)
        .order_by(FailedRecord.position)
    )
    places = (await db.scalars(before)).all()
    again = {
        record.position if record.fetched_at is None else record.fetched_at
        for record in kept
        if record.position in new
    }
    moved = [position for place, position in enumerate(places) if place in again]
    if moved:
        await db.execute(
            update(FailedRecord)
            .where(
                FailedRecord.execution_id == execution_id,
                FailedRecord.retry_job_id == job_id,
                FailedRecord.position.in_(moved),
            )
            .values(**EMPTIED)
            .execution_options(synchronize_session=False)
        )


def _encoded(record: KeptRecord) -> str:
    return json.dumps(record.record, allow_nan=False)
