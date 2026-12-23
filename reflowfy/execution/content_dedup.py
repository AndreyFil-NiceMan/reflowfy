"""Worker-side content deduplication primitives.

Dedup is per record: `compute_record_hash` identifies one record's write (pipeline +
the record or its `dedup_key` + destination + the job's own params), and the worker
claims those hashes in `processed_records` before sending, dropping the records
another job already sent. A claim held by a job still running proves nothing yet (that
job may fail), so it makes this one wait (`RecordsInFlight`). The async claim/release helpers run against
PostgreSQL using whatever AsyncSession factory the worker provides.
"""

import hashlib
import json
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Union, cast

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy import delete, select, update

from reflowfy.core.serialization import to_json_safe
from reflowfy.store.leases import JobLeases
from reflowfy.store.models import Execution, Job, ProcessedRecord
from reflowfy.store.states import ExecutionState, JobState

# Config keys left out of a destination's identity: rotating a credential must not
# make already-written content look new. Matched as substrings of the key lowercased
# with "-" and "_" removed, so api_key, apiKey and an X-API-Key header all match.
_SECRET_MARKERS = ("password", "secret", "token", "credential", "auth", "apikey")


def _is_secret_key(key: Any) -> bool:
    normalized = str(key).lower().replace("-", "").replace("_", "")
    return any(m in normalized for m in _SECRET_MARKERS)


def _strip_secrets(value: Any, is_secret: Callable[[Any], bool] = _is_secret_key) -> Any:
    if isinstance(value, dict):
        mapping = cast(Dict[Any, Any], value)
        return {k: _strip_secrets(v, is_secret) for k, v in mapping.items() if not is_secret(k)}
    if isinstance(value, list):
        return [_strip_secrets(v, is_secret) for v in cast(List[Any], value)]
    return value


def without_secrets(value: Any) -> Any:
    """``value`` with every credential-looking key removed, at any depth.

    The same rule the dedup hash uses, for callers that write a config somewhere a
    person will read it (``reflowfy.testing`` fixtures).
    """
    return _strip_secrets(value)


def destination_identity(destination: Any) -> Dict[str, Any]:
    """Where a job writes: the destination's class plus its config, minus credentials.

    Part of every record's hash so the same records sent somewhere else (another
    topic, another URL) are new work, not a duplicate of the first write.

    The whole config counts, including an ``api_destination``'s request body. That errs
    on the safe side — a body that differs only by a timestamp or request id is treated
    as new work (a duplicate write, never a lost one) — but it also means dedup never
    matches such a destination. Declare what actually identifies the destination with
    ``api_destination(..., dedup_identity=...)`` to opt in.
    """
    explicit = getattr(destination, "dedup_identity", None)
    if explicit is not None:
        return {
            "type": type(destination).__name__,
            "identity": _strip_secrets(explicit),
        }
    identity_config = getattr(destination, "identity_config", None)
    config = (
        identity_config() if callable(identity_config) else getattr(destination, "config", None)
    )
    return {
        "type": type(destination).__name__,
        "config": _strip_secrets(config) if isinstance(config, dict) else {},
    }


# Plan keys that only say which slice a job is. Two jobs can carry the same record
# under different pushed_records (overlapping slices), and that must still dedup.
_SLICE_PARAMS = ("pushed_records", "pushed_keys", "records")

# Rows per INSERT/DELETE statement when claiming or releasing record hashes.
CLAIM_CHUNK_SIZE = 1000

# ``processed_records.job_id`` of a record that a parked job already sent. The job itself is
# not over and may still fail, but this record needs nobody else. No job has this id, and a
# claim whose job has no row counts as sent.
SENT = "sent"


class RecordsInFlight(Exception):
    """Records of this job are claimed by jobs that are still running.

    Raised with nothing claimed: whether those records arrive is known only when their
    jobs end. Dropping them here lost them when that job then failed.
    """

    def __init__(self, records: int, job_ids: Sequence[str]):
        self.records = records
        self.job_ids = list(job_ids)
        super().__init__(
            f"At least {records} record(s) are being sent by {len(self.job_ids)} other job(s)"
        )


DedupKey = Union[str, Callable[[Any, Any], Any]]


class DedupKeyMissing(KeyError):
    """A record has no ``dedup_key`` field. A ``KeyError`` (never retried) whose text is
    the message itself: ``str(KeyError(msg))`` quotes it, and the job's error read
    ``"dedup_key 'id': ..."`` in double quotes."""

    def __str__(self) -> str:
        return str(self.args[0]) if self.args else ""


def record_identity(record: Any, dedup_key: Optional[DedupKey], runtime_params: Any) -> Any:
    """What identifies one record for dedup: the whole record, one field, or a key function.

    A ``str`` key is looked up in the record (``KeyError`` if missing — the job fails
    rather than sending unchecked); a callable gets ``(record, runtime_params)``.
    """
    if dedup_key is None:
        return to_json_safe(record)
    if isinstance(dedup_key, str):
        try:
            return to_json_safe(record[dedup_key])
        except KeyError:
            # The bare KeyError said only "'order_id'".
            raise DedupKeyMissing(
                f"dedup_key {dedup_key!r}: a record has no field {dedup_key!r}"
            ) from None
    try:
        return to_json_safe(dedup_key(record, runtime_params))
    except KeyError as e:
        # The bare KeyError said only "'id'": name the key function and the missing key.
        name = getattr(dedup_key, "__name__", type(dedup_key).__name__)
        raise DedupKeyMissing(
            f"dedup_key {name}: KeyError {e} (a record or the params lack that key)"
        ) from e


def compute_record_hash(
    pipeline_name: str,
    identity: Any,
    destination: Optional[Dict[str, Any]] = None,
    job_params: Optional[Dict[str, Any]] = None,
) -> bytes:
    """SHA256 digest identifying one record's write.

    Covers the pipeline, the record's identity (see :func:`record_identity`), the
    destination (:func:`destination_identity`) and the params the plan attached to
    the job with :func:`reflowfy.job` — the same rows for another tenant are new
    work. Slice keys (``pushed_records``, ``records``) are left out so overlapping slices
    still match. Transformation names are left out: the hash is over what is sent.
    """
    stable: Dict[str, Any] = {"pipeline_name": pipeline_name, "record": identity}
    if destination:
        stable["destination"] = destination
    own = {k: v for k, v in (job_params or {}).items() if k not in _SLICE_PARAMS}
    if own:
        stable["job_params"] = own
    content = json.dumps(stable, sort_keys=True, default=str)
    return hashlib.sha256(content.encode()).digest()


def _chunks(items: List[bytes], size: int = CLAIM_CHUNK_SIZE) -> List[List[bytes]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


def _still_sending(state: str, updated_at: datetime, execution_state: Optional[str]) -> bool:
    """Whether the job holding a claim may still send its records.

    Only a running job does. One whose worker died is put back in the queue by its
    execution's lease sweep. Only a running execution has one: in any other (paused, ended)
    the job stays running for good, and its heartbeat tells.
    """
    if state != JobState.RUNNING:
        return False
    if execution_state == ExecutionState.RUNNING:
        return True
    lease = timedelta(seconds=JobLeases.from_env().running_lease_seconds)
    return updated_at > datetime.now(timezone.utc).replace(tzinfo=None) - lease


async def claim_record_hashes(
    session_factory: Any, hashes: Sequence[bytes], job_id: str
) -> Set[bytes]:
    """Atomically claim record hashes. Returns the ones this job holds.

    A hash counts as held when this call inserted it or when this same job_id
    already holds it: a job re-run after its worker died (lease re-dispatch, or a
    SIGKILL that skipped the release) must not be a duplicate of itself. For one that
    another job holds, that job's state decides:

    - completed, deduplicated, or no row any more: the record was sent, so it is not won;
    - running: unknown until it ends, so :class:`RecordsInFlight` is raised and *nothing* is
      claimed. A job that waits therefore holds nothing another job could wait for;
    - anything else (failed, cancelled, back in the queue): its worker went without sending
      or giving the claim back. This job takes it over.
    """
    # Sorted: two jobs inserting the same hashes in different orders deadlock.
    unique = sorted(set(hashes))
    won: Set[bytes] = set()
    if not unique:
        return won
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    async with session_factory() as db:
        for part in _chunks(unique):
            stmt = (
                pg_insert(ProcessedRecord)
                .values([{"record_hash": h, "job_id": job_id, "created_at": now} for h in part])
                .on_conflict_do_nothing(index_elements=["record_hash"])
                .returning(ProcessedRecord.record_hash)
            )
            inserted = set((await db.execute(stmt)).scalars())
            won |= inserted
            taken = [h for h in part if h not in inserted]
            if not taken:
                continue
            held = await db.execute(
                select(
                    ProcessedRecord.record_hash,
                    ProcessedRecord.job_id,
                    Job.state,
                    Job.updated_at,
                    Execution.state,
                )
                .outerjoin(Job, Job.job_id == ProcessedRecord.job_id)
                .outerjoin(Execution, Execution.execution_id == Job.execution_id)
                .where(ProcessedRecord.record_hash.in_(taken))
            )
            settled = 0
            holders: Set[str] = set()
            abandoned: Dict[bytes, str] = {}
            for record_hash, holder, state, updated_at, execution_state in held:
                if holder == job_id:
                    won.add(record_hash)
                    settled += 1
                elif state in (None, JobState.COMPLETED, JobState.DEDUPLICATED):
                    settled += 1
                elif _still_sending(state, updated_at, execution_state):
                    holders.add(holder)
                else:
                    abandoned[record_hash] = holder
            if abandoned:
                # Matched by the job read above: another job may take it over first.
                taken_over = await db.execute(
                    update(ProcessedRecord)
                    .where(
                        ProcessedRecord.record_hash.in_(list(abandoned)),
                        ProcessedRecord.job_id.in_(set(abandoned.values())),
                    )
                    .values(job_id=job_id, created_at=now)
                    .returning(ProcessedRecord.record_hash)
                    .execution_options(synchronize_session=False)
                )
                mine = set(taken_over.scalars())
                won |= mine
                settled += len(mine)
            # The rest: held by a running job, or let go since the insert above met it.
            # Left without a commit, so nothing claimed above stays.
            if settled < len(taken):
                raise RecordsInFlight(len(taken) - settled, sorted(holders))
        await db.commit()
    return won


async def mark_record_hashes_sent(db: Any, hashes: Sequence[bytes], holder: str = SENT) -> None:
    """Settle the claims of records that were sent although their job is not over: a slice
    a parked job sent, in the transaction that parks it."""
    for part in _chunks(sorted(set(hashes))):
        await db.execute(
            update(ProcessedRecord)
            .where(ProcessedRecord.record_hash.in_(part))
            .values(job_id=holder)
            .execution_options(synchronize_session=False)
        )


async def release_record_hashes(session_factory: Any, hashes: Sequence[bytes], job_id: str) -> None:
    """Release this job's own record claims so a retry can send them."""
    async with session_factory() as db:
        for part in _chunks(list(dict.fromkeys(hashes))):
            await db.execute(
                delete(ProcessedRecord).where(
                    ProcessedRecord.record_hash.in_(part), ProcessedRecord.job_id == job_id
                )
            )
        await db.commit()


def sent_holder(job_id: str) -> str:
    """Who holds the claims of the records a job sent before it failed: not the job
    itself (a claim of its own counts as won), so its retry drops them."""
    return "sent-" + hashlib.sha256(job_id.encode()).hexdigest()[:31]  # job_id is String(36)


async def keep_sent_hashes(session_factory: Any, hashes: Sequence[bytes], job_id: str) -> None:
    """Hand this job's claims of records already sent to :func:`sent_holder`."""
    async with session_factory() as db:
        await mark_record_hashes_sent(db, hashes, sent_holder(job_id))
        await db.commit()


async def any_sent_by_job(session_factory: Any, hashes: Sequence[bytes], job_id: str) -> bool:
    """Whether an earlier run of this job sent any of these records."""
    async with session_factory() as db:
        for part in _chunks(list(dict.fromkeys(hashes))):
            found = await db.execute(
                select(ProcessedRecord.record_hash)
                .where(
                    ProcessedRecord.record_hash.in_(part),
                    ProcessedRecord.job_id == sent_holder(job_id),
                )
                .limit(1)
            )
            if found.first() is not None:
                return True
    return False
