"""Store and seek bounded ranges of a parked job's transformed records."""

import json
from typing import Any, Iterator, List, Tuple

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from reflowfy.store.models import JobRecordChunk

FORMAT = "chunks-v1"
#: Records as fetched, to transform as they are sent. A name of its own, so a worker from
#: before it refuses the plan instead of sending them untransformed.
SOURCE_FORMAT = "source-chunks-v1"
FORMATS = (FORMAT, SOURCE_FORMAT)
MAX_RECORDS = 100
MAX_BYTES = 1024 * 1024


class ParkChunkTooLarge(ValueError):
    """A single record exceeds the configured storage format's size limit."""


def record_chunks(records: List[Any]) -> Iterator[Tuple[int, List[Any]]]:
    """Split at record boundaries. Byte accounting matches the JSON column serializer."""
    start = 0
    chunk: List[Any] = []
    size = 2  # []
    for index, record in enumerate(records):
        encoded = json.dumps(record, allow_nan=False)
        if len(encoded) + 2 > MAX_BYTES:
            raise ParkChunkTooLarge(
                f"Record {index} exceeds the {MAX_BYTES}-byte parked chunk limit"
            )
        if chunk and (len(chunk) == MAX_RECORDS or size + 2 + len(encoded) > MAX_BYTES):
            yield start, chunk
            chunk, start, size = [], index, 2
        size += len(encoded) + (2 if chunk else 0)
        chunk.append(record)
    if chunk:
        yield start, chunk


async def load_records(db: AsyncSession, job_id: str, start: int, stop: int) -> List[Any]:
    """Use the composite key to seek to the containing chunk, then read the window."""
    chunk = JobRecordChunk
    containing = (
        select(chunk.first_record)
        .where(chunk.job_id == job_id, chunk.first_record <= start)
        .order_by(chunk.first_record.desc())
        .limit(1)
        .correlate(None)
        .scalar_subquery()
    )
    rows = await db.execute(
        select(chunk.first_record, chunk.records)
        .where(chunk.job_id == job_id, chunk.first_record >= containing, chunk.first_record < stop)
        .order_by(chunk.first_record)
    )
    records: List[Any] = []
    cursor = start
    for first, values in rows:
        if first > cursor or (records and first != cursor):
            raise ValueError("Non-contiguous parked record chunks")
        part = values[cursor - first : stop - first]
        records.extend(part)
        cursor += len(part)
    if cursor != stop:
        raise ValueError("Incomplete parked record chunks")
    return records
