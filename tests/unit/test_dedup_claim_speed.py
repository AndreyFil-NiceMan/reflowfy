"""What claiming a job's records costs the worker (enable_duplicate_records=False).

Every value of every row of the claim's INSERT was compiled, for each job, and the destination and the
job's params were encoded again for every record. Neither may change what is claimed, nor
one bit of a hash: those already stored must still match.
"""

from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, List, Tuple

import pytest
from sqlalchemy import event
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from reflowfy.destinations.base import BaseDestination
from reflowfy.execution import content_dedup
from reflowfy.execution.content_dedup import (
    claim_record_hashes,
    compute_record_hash,
    record_identity,
)
from reflowfy.store.models import Base, ProcessedRecord
from reflowfy.worker.record_claims import RecordClaims


@pytest.fixture
async def engine():
    made = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with made.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield made
    await made.dispose()


@pytest.fixture
def inserts(engine) -> List[Tuple[List[bytes], int]]:
    """The INSERTs sent from here: their hashes, and how many parameters were compiled."""
    sent: List[Tuple[List[bytes], int]] = []

    @event.listens_for(engine.sync_engine, "before_cursor_execute")
    def seen(conn, cursor, statement, parameters, context, executemany) -> None:
        if statement.startswith("INSERT"):
            hashes = [bytes(value) for value in parameters if isinstance(value, memoryview)]
            sent.append((hashes, len(context.compiled.bind_names)))

    return sent


def _hashes(first: int, count: int) -> List[bytes]:
    return [bytes([i]) * 32 for i in range(first, first + count)]


async def test_what_is_compiled_for_a_claim_does_not_grow_with_the_job(engine, inserts):
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    for job, (first, count) in enumerate([(0, 3), (10, 5), (20, 1)]):
        hashes = _hashes(first, count)
        assert await claim_record_hashes(sessions, hashes, f"job-{job}") == set(hashes)
    assert [(len(sent), compiled) for sent, compiled in inserts] == [(3, 3), (5, 3), (1, 3)]


async def test_each_chunk_is_one_insert_in_sorted_order(engine, inserts, monkeypatch):
    """Two jobs inserting the same hashes in different orders deadlock."""
    chunks = content_dedup._chunks
    monkeypatch.setattr(content_dedup, "_chunks", lambda items: chunks(items, 4))
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    hashes = _hashes(0, 10)
    assert await claim_record_hashes(sessions, hashes[::-1], "j") == set(hashes)
    assert [sent for sent, _ in inserts] == [hashes[:4], hashes[4:8], hashes[8:]]
    async with sessions() as db:
        rows = [await db.get(ProcessedRecord, h) for h in hashes]
    assert {row.job_id for row in rows} == {"j"}
    assert len({row.created_at for row in rows}) == 1 and rows[0].created_at is not None


class _Counted:
    """A value of a destination's identity that counts how often it is encoded."""

    encoded = 0

    def __str__(self) -> str:
        self.encoded += 1
        return "orders"


class _Dest(BaseDestination):
    def __init__(self, place: bool = False) -> None:
        super().__init__({})
        self.dedup_identity = _Counted()
        self._place = place

    def record_place(self, record: Any) -> Any:
        return f"queue-{record['id'] % 2}" if self._place else None

    async def send(self, records: List[Any], metadata: Any = None) -> None: ...

    async def health_check(self) -> bool:
        return True


async def _claim(engine: Any, destination: Any, records: List[Any]) -> RecordClaims:
    async def once(call: Any, what: str) -> Any:
        return await call()

    claims = RecordClaims(async_sessionmaker(engine, expire_on_commit=False), once, "j", None)
    claimed = await claims.claim(object(), "p", records, {"tenant": "a"}, destination, {})
    assert claimed.kept == records
    return claims


async def test_the_destination_is_encoded_once_for_all_records(engine):
    destination = _Dest()
    records = [{"id": i} for i in range(5)]
    claims = await _claim(engine, destination, records)
    assert destination.dedup_identity.encoded == 1
    where = {"type": "_Dest", "identity": "orders"}
    assert set(claims.hashes) == {
        compute_record_hash("p", record, where, {"tenant": "a"}) for record in records
    }


async def test_a_place_the_record_decides_is_still_in_its_hash(engine):
    records = [{"id": i} for i in range(4)]
    claims = await _claim(engine, _Dest(place=True), records)
    assert set(claims.hashes) == {
        compute_record_hash(
            "p",
            record,
            {"type": "_Dest", "identity": "orders", "place": f"queue-{record['id'] % 2}"},
            {"tenant": "a"},
        )
        for record in records
    }


RECORD = {
    "id": 7,
    "name": 'café ✓ "q"',
    "at": datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc),
    "price": Decimal("1.50"),
    "raw": b"\x00\xff",
    "tags": {"b", "a"},
    "n": None,
    "f": 0.1,
    "nested": {"z": [1, {"y": True}], "a": {}},
}


@pytest.mark.parametrize(
    "pipeline, key, destination, job_params, digest",
    [
        ("p", None, None, None, "0f047a6cb416766eb1fb609d8e7254ec77597d008ce053bc7fdf09b17535ab37"),
        (
            "p",
            None,
            {"type": "D", "identity": "o"},
            {"tenant": "é", "day": datetime(2026, 1, 2), "records": [1], "pushed_records": [2]},
            "548483244a710e1d06f54e318c044c9aa165687f74c1fbdef1fb014218e11ec3",
        ),
        (
            'pipe "é"',
            "id",
            {"type": "D", "config": {"topic": "t", "n": [1, None]}, "place": "x"},
            None,
            "3f759eeda3652177e3886b006a6f6c668b21b703a57c0bada07ea7918bb36500",
        ),
        (
            "p",
            lambda record, params: ((1, "}"), params),
            {},
            {"tenant": 1},
            "9a4dd377907ebf516b2c3906c88fd90eb2437b3b908e32037d42b936548194dd",
        ),
    ],
)
def test_the_digests_are_those_stored_before(pipeline, key, destination, job_params, digest):
    """Taken from the code before :func:`record_hasher`: another digest sends every record again."""
    identity = record_identity(RECORD, key, {"t": 1})
    assert compute_record_hash(pipeline, identity, destination, job_params).hex() == digest
