"""Worker-side content deduplication primitives.

Dedup is per record: `compute_record_hash` identifies one record's write (pipeline +
the record or its `dedup_key` + destination + the job's own params), and the worker
claims those hashes in `processed_records` before sending, dropping the records
another job already sent. A claim held by a job still running proves nothing yet (that
job may fail), so it makes this one wait (`RecordsInFlight`). The async claim/release helpers run against
PostgreSQL using whatever AsyncSession factory the worker provides.
"""

import contextlib
import hashlib
import json
import re
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple, Union, cast

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy import Table, delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from reflowfy.core.record_templates import values_at
from reflowfy.core.runtime_params import PUSHED_RECORDS, RECORDS_PARAM
from reflowfy.core.secrets import SecretRef, names_credential, without_secrets
from reflowfy.core.serialization import to_json_safe
from reflowfy.observability.logging import get_logger
from reflowfy.store.db_clock import host_now, utc_in
from reflowfy.store.leases import JobLeases
from reflowfy.store.models import Execution, Job, ProcessedRecord
from reflowfy.store.states import ExecutionState, JobState

logger = get_logger(__name__)

_LITERAL = "literal"

# Settings that name the account; the password beside one says nothing more.
_ACCOUNT_KEYS = ("sasl_username", "username", "user")


def _accounts(value: Any) -> List[Any]:
    """What tells the accounts in a config apart: its credentials, but for a password
    beside a user name (the name is in the config already)."""
    if isinstance(value, list):
        return [a for item in cast(List[Any], value) for a in _accounts(item)]
    if not isinstance(value, dict):
        return []
    mapping = cast(Dict[Any, Any], value)
    named = any(mapping.get(k) for k in _ACCOUNT_KEYS)
    found: List[Any] = []
    for key in sorted(mapping, key=str):
        item = mapping[key]
        if not names_credential(key):
            found += _accounts(item)
        elif item and not (named and "password" in str(key).lower()):
            found.append([str(key), *_account(item, mapping)])
    return found


def _account(credential: Any, beside: Dict[Any, Any]) -> Tuple[str, Any]:
    if isinstance(credential, SecretRef):
        return "variable", credential.env_name  # the same whatever it holds today
    if str(beside.get("auth_type")).lower() == "basic" and isinstance(credential, str):
        return "user", credential.partition(":")[0]  # "user:password"
    return _LITERAL, credential


# An object without a text of its own shows its address, another one in every process.
_ADDRESS = re.compile(r" at 0x[0-9a-fA-F]+")

# Destination classes whose credential was already remarked on, one line each per process.
_REMARKED: Set[Tuple[str, str]] = set()


def _remark(destination: str, event: str, message: str) -> None:
    if (destination, event) not in _REMARKED:
        _REMARKED.add((destination, event))
        logger.info(message, destination, extra={"event": event, "destination": destination})


def _account_fingerprint(destination: str, config: Dict[str, Any]) -> Dict[str, str]:
    accounts = _accounts(config)
    if not accounts:
        return {}

    def as_text(value: Any) -> str:
        text = str(value)
        if _ADDRESS.search(text) is None:
            return text
        _remark(
            destination,
            "dedup_account_unknown",
            "%s holds a credential that is an object, which cannot be compared: duplicate "
            "protection takes every account behind it for the same one. Set dedup_identity= "
            "to tell them apart",
        )
        return type(value).__qualname__

    text = json.dumps(accounts, sort_keys=True, default=as_text)
    # ``auth_type`` tells accounts apart like the rest, but it is no credential.
    if any(kind == _LITERAL and key != "auth_type" for key, kind, _value in accounts):
        _remark(
            destination,
            "dedup_literal_credential",
            "%s holds its credential as a literal value, and duplicate protection tells "
            "accounts apart by it: when it changes, records already sent are sent again. "
            "Use secret() or dedup_identity= to keep it stable",
        )
    return {"credential": hashlib.sha256(text.encode()).hexdigest()}


_NO_RECORD = object()  # None can be a record


def destination_identity(destination: Any, record: Any = _NO_RECORD) -> Dict[str, Any]:
    """Where a job writes: the destination's class plus its config, credentials hashed.

    Part of every record's hash so the same records sent somewhere else (another
    topic, another URL) are new work, not a duplicate of the first write.

    Another account on the same URL is somewhere else too. The credential tells: a user
    name where there is one (so a changed password is the same account), the variable's
    name for a ``secret()``, else a hash of the credential itself. A literal token that
    was rotated therefore looks like a new account: a duplicate write, never a lost one.

    The whole config counts, including an ``api_destination``'s request body. That errs
    on the safe side — a body that differs only by a timestamp or request id is treated
    as new work (a duplicate write, never a lost one) — but it also means dedup never
    matches such a destination. Declare what actually identifies the destination with
    ``api_destination(..., dedup_identity=...)`` to opt in.

    ``record``: one of those sent there, when the destination holds a part of its config for each.
    """
    name = type(destination).__name__
    explicit = getattr(destination, "dedup_identity", None)
    if explicit is not None:
        return {"type": name, "identity": explicit}  # the author's word
    identity_config = getattr(destination, "identity_config", None)
    config = (
        identity_config() if callable(identity_config) else getattr(destination, "config", None)
    )
    settings = cast(Dict[str, Any], config) if isinstance(config, dict) else {}
    if record is not _NO_RECORD:
        settings = {**settings, **destination.own_config[id(record)]}
    return {
        "type": name,
        "config": without_secrets(settings),
        **_account_fingerprint(name, settings),
    }


def with_place(identity: Dict[str, Any], destination: Any, record: Any) -> Dict[str, Any]:
    """``identity``, with where ``record`` goes inside ``destination`` when the record decides it."""
    if getattr(destination, "own_config", None) is not None:
        identity = destination_identity(destination, record)  # credentials in its body too
    place_of = getattr(destination, "record_place", None)
    place = place_of(record) if callable(place_of) else None
    return identity if place is None else {**identity, "place": place}


# Plan keys that only say which slice a job is. Two jobs can carry the same record
# under different pushed_records (overlapping slices), and that must still dedup.
_SLICE_PARAMS = (PUSHED_RECORDS, RECORDS_PARAM)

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

    A ``str`` key is the record's own field, as stored hashes have it, or else the one under
    ``data`` or at a dotted path. There a null is no identity: all records with one would
    share it, and only the first be sent. ``KeyError`` when there is none — the job fails
    rather than sending unchecked. A callable gets ``(record, runtime_params)``.
    """
    if dedup_key is None:
        return to_json_safe(record)
    if isinstance(dedup_key, str):
        own = isinstance(record, dict) and dedup_key in record
        found = [] if own else values_at(record, dedup_key)
        value = next((v for v in found if v is not None), None)
        if value is not None:
            return to_json_safe(value)
        if not found:  # its own, or a mapping that answers by its own rules (a defaultdict)
            with contextlib.suppress(KeyError):
                return to_json_safe(record[dedup_key])
        # The bare KeyError said only "'order_id'".
        problem = (
            f"a record's field {dedup_key!r} is null"
            if found
            else f"a record has no field {dedup_key!r}"
        )
        raise DedupKeyMissing(f"dedup_key {dedup_key!r}: {problem}")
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
    return record_hasher(pipeline_name, destination, job_params)(identity)


# As ``json.dumps(..., sort_keys=True, default=str)`` writes it. Stored hashes are of this text:
# another one sends every record of the retention window again.
_encode = json.JSONEncoder(sort_keys=True, default=str).encode


def record_hasher(
    pipeline_name: str,
    destination: Optional[Dict[str, Any]] = None,
    job_params: Optional[Dict[str, Any]] = None,
) -> Callable[[Any], bytes]:
    """:func:`compute_record_hash` of one identity after another: what the records of a job
    share is encoded once, not with each."""
    stable: Dict[str, Any] = {"pipeline_name": pipeline_name}
    if destination:
        stable["destination"] = destination
    own = {k: v for k, v in (job_params or {}).items() if k not in _SLICE_PARAMS}
    if own:
        stable["job_params"] = own
    # The keys are sorted, and "record" comes after all of them.
    start = hashlib.sha256(f'{_encode(stable)[:-1]}, "record": '.encode())

    def hash_of(identity: Any) -> bytes:
        digest = start.copy()
        digest.update(f"{_encode(identity)}}}".encode())
        return digest.digest()

    return hash_of


def _chunks(items: List[bytes], size: int = CLAIM_CHUNK_SIZE) -> List[List[bytes]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


def _still_sending(state: str, beating: bool, execution_state: Optional[str]) -> bool:
    """Whether the job holding a claim may still send its records.

    Only a running job does. One whose worker died is put back in the queue by its
    execution's lease sweep. Only a running execution has one: in any other (paused, ended)
    the job stays running for good, and its heartbeat (``beating``) tells.
    """
    if state != JobState.RUNNING:
        return False
    return beating or execution_state == ExecutionState.RUNNING


_CLAIMS = cast(Table, ProcessedRecord.__table__)

# One row's worth of SQL, whatever the job's size: the rows go beside it, and SQLAlchemy sends
# them as one ``VALUES`` list in the order given. In ``.values([...])`` every value of every row
# was compiled, for each job. The table, not the class: the ORM would look at each row.
_CLAIM = (
    pg_insert(_CLAIMS)
    .on_conflict_do_nothing(index_elements=["record_hash"])
    .returning(_CLAIMS.c.record_hash)
)


async def claim_record_hashes(
    session_factory: async_sessionmaker[AsyncSession], hashes: Sequence[bytes], job_id: str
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
    now = host_now()
    async with session_factory() as db:
        for part in _chunks(unique):
            rows = [{"record_hash": h, "job_id": job_id, "created_at": now} for h in part]
            inserted = set((await db.execute(_CLAIM, rows)).scalars())
            won |= inserted
            taken = [h for h in part if h not in inserted]
            if not taken:
                continue
            held = await db.execute(
                select(
                    ProcessedRecord.record_hash,
                    ProcessedRecord.job_id,
                    Job.state,
                    Job.updated_at > utc_in(-JobLeases.from_env().running_lease_seconds),
                    Execution.state,
                )
                .outerjoin(Job, Job.job_id == ProcessedRecord.job_id)
                .outerjoin(Execution, Execution.execution_id == Job.execution_id)
                .where(ProcessedRecord.record_hash.in_(taken))
            )
            settled = 0
            holders: Set[str] = set()
            abandoned: Dict[bytes, str] = {}
            for record_hash, holder, state, beating, execution_state in held:
                if holder == job_id:
                    won.add(record_hash)
                    settled += 1
                elif state in (None, JobState.COMPLETED, JobState.DEDUPLICATED):
                    settled += 1
                elif _still_sending(state, bool(beating), execution_state):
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


async def mark_record_hashes_sent(
    db: AsyncSession, hashes: Sequence[bytes], holder: str = SENT
) -> None:
    """Settle the claims of records that were sent although their job is not over: a slice
    a parked job sent, in the transaction that parks it."""
    for part in _chunks(sorted(set(hashes))):
        await db.execute(
            update(ProcessedRecord)
            .where(ProcessedRecord.record_hash.in_(part))
            .values(job_id=holder)
            .execution_options(synchronize_session=False)
        )


async def release_record_hashes(
    session_factory: async_sessionmaker[AsyncSession],
    hashes: Sequence[bytes],
    job_id: str,
    claim_token: Optional[str],
) -> bool:
    """Release this job's own record claims so a retry can send them.

    False, and nothing is released, when another delivery has claimed the job since the one
    holding ``claim_token`` (None: it could not claim the job; not checked).
    """
    async with session_factory() as db:
        if claim_token is not None:
            # Locked: the job cannot be claimed again between this look and the commit.
            row = select(Job.claimed_by).where(Job.job_id == job_id).with_for_update()
            if (await db.execute(row)).scalar_one_or_none() not in (None, claim_token):
                return False
        for part in _chunks(list(dict.fromkeys(hashes))):
            await db.execute(
                delete(ProcessedRecord).where(
                    ProcessedRecord.record_hash.in_(part), ProcessedRecord.job_id == job_id
                )
            )
        await db.commit()
    return True


def sent_holder(job_id: str) -> str:
    """Who holds the claims of the records a job sent before it failed: not the job
    itself (a claim of its own counts as won), so its retry drops them."""
    return "sent-" + hashlib.sha256(job_id.encode()).hexdigest()[:31]  # job_id is String(36)


async def keep_sent_hashes(
    session_factory: async_sessionmaker[AsyncSession], hashes: Sequence[bytes], job_id: str
) -> None:
    """Hand this job's claims of records already sent to :func:`sent_holder`."""
    async with session_factory() as db:
        await mark_record_hashes_sent(db, hashes, sent_holder(job_id))
        await db.commit()


async def any_sent_by_job(
    session_factory: async_sessionmaker[AsyncSession], hashes: Sequence[bytes], job_id: str
) -> bool:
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
