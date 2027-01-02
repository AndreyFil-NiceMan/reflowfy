"""One job's content-dedup claims: what it holds, for which destination, and what of it is
sent (``enable_duplicate_records = False``; the table is ``execution.content_dedup``'s)."""

from typing import (
    Any,
    Awaitable,
    Callable,
    Collection,
    Dict,
    List,
    NamedTuple,
    Optional,
    Sequence,
    Set,
    Tuple,
)

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from reflowfy.core.async_utils import run_in_thread
from reflowfy.destinations.record import RecordDestination, targets_of
from reflowfy.execution.content_dedup import (
    any_sent_by_job,
    claim_record_hashes,
    compute_record_hash,
    destination_identity,
    keep_sent_hashes,
    mark_record_hashes_sent,
    record_hasher,
    record_identity,
    release_record_hashes,
    with_place,
)
from reflowfy.observability.logging import get_logger

logger = get_logger("worker.executor")


class Claimed(NamedTuple):
    """The records to send, and whether an earlier run of this very job sent some of what
    is left out."""

    kept: List[Any]
    sent_before: bool


class RecordClaims:
    """The claims of one delivery of a job. Without dedup it holds none, and giving them back
    does nothing."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        retry: Callable[[Callable[[], Awaitable[Any]], str], Awaitable[Any]],
        job_id: str,
        claim_token: Optional[str],
    ) -> None:
        self._sessions = sessions
        self._retry = retry
        self._job_id = job_id
        self._token = claim_token
        self.hashes: List[bytes] = []
        #: Those of the records a destination acknowledged.
        self.sent: Set[bytes] = set()
        # The hashes won per destination (``id()`` of what ``destinations_for`` returned) and
        # record, so the claims of one that then fails can be given back alone.
        self._by_target: Dict[int, Dict[int, bytes]] = {}
        #: They are a sent slice's, of a job that is not over: settled with the job's row.
        self.settle_with_row = False

    async def claim(
        self,
        pipeline: Any,
        pipeline_name: str,
        transformed_records: List[Any],
        job_params: Optional[Dict[str, Any]],
        destination: Any,
        runtime_params: Any,
    ) -> Claimed:
        """Claim a hash per (record, destination) about to be sent.

        A pair whose hash another job holds was already written there and is dropped, as is
        a second record with the same identity within this job. A record destination
        (``@destination(per_record=True)``, ``fan_out``) writes each record somewhere of its
        own, maybe several places: each is hashed, so the same record sent to two topics is
        two writes, and a record already in one is still sent to the other (``keep_only``).
        A record left with nowhere to go is dropped.
        """
        dedup_key = getattr(pipeline, "dedup_key", None)
        # Per target: its identity, and the hash of a record that goes to it.
        targets: Dict[int, Tuple[Dict[str, Any], Callable[[Any], bytes]]] = {}

        def hash_at(target: Any, record: Any, identity: Any) -> bytes:
            if id(target) not in targets:
                where = destination_identity(target)
                targets[id(target)] = where, record_hasher(pipeline_name, where, job_params)
            where, hashed_there = targets[id(target)]
            placed = with_place(where, target, record)
            if placed is where:
                return hashed_there(identity)
            return compute_record_hash(pipeline_name, identity, placed, job_params)

        def hash_of(record: Any) -> List[Tuple[Any, bytes]]:
            identity = record_identity(record, dedup_key, runtime_params)
            return [
                (target, hash_at(target, record, identity))
                for target in targets_of(destination, record)
            ]

        # Off the loop: large records take seconds, and the Kafka heartbeat runs on it.
        hashed = await run_in_thread(lambda: [(r, hash_of(r)) for r in transformed_records])
        hashes = [h for _, pairs in hashed for _, h in pairs]
        # PostgreSQL away: waited out, as at the job's own claim. Asked again, a claim this job
        # already holds counts as won.
        won = await self._retry(
            lambda: claim_record_hashes(self._sessions, hashes, self._job_id), "claim_records"
        )
        for record, pairs in hashed:
            for target, h in pairs:
                if h in won:
                    self._by_target.setdefault(id(target), {})[id(record)] = h
        # Which of the job's equal records is sent: the first, but one that must arrive goes
        # before one sent to an optional destination, whose failure nobody would hear of.
        sender: Dict[bytes, int] = {}
        if isinstance(destination, RecordDestination):
            for position, (_, pairs) in enumerate(hashed):
                for target, h in pairs:
                    if destination.requires(target):
                        sender.setdefault(h, position)
        for position, (_, pairs) in enumerate(hashed):
            for _, h in pairs:
                sender.setdefault(h, position)
        kept: List[Any] = []
        for position, (record, pairs) in enumerate(hashed):
            new_targets = [target for target, h in pairs if h in won and sender[h] == position]
            if not new_targets:
                continue
            if isinstance(destination, RecordDestination) and len(new_targets) < len(pairs):
                destination.keep_only(record, new_targets)
            kept.append(record)
        dropped = len(won) < len(sender)
        sent_before = dropped and await self._retry(
            lambda: any_sent_by_job(self._sessions, hashes, self._job_id), "read_sent_records"
        )
        self.hashes = list(won)
        return Claimed(kept, sent_before)

    def acknowledged(self, target: Any, records: List[Any]) -> None:
        """``target`` confirmed that it wrote ``records``."""
        held = self._by_target.get(id(target), {})
        self.sent.update(held[id(r)] for r in records if id(r) in held)

    def move(self, old: Any, new: Any) -> None:
        """The records go to ``new``, chosen instead of ``old``."""
        self._by_target[id(new)] = self._by_target.pop(id(old), {})

    async def settle(self, db: AsyncSession) -> None:
        """In the transaction that writes the job's row: a slice's records are sent for good,
        whatever becomes of the rest of the job."""
        if self.settle_with_row and self.hashes:
            await mark_record_hashes_sent(db, self.hashes)

    async def release(self) -> None:
        """Give back the claims, but for those of what was sent (:meth:`_give_back`)."""
        if self.hashes:
            await self._give_back(self.hashes, self.sent)

    async def keep_sent(self) -> None:
        """The job is not stored as done: when it runs again it leaves out what it sent. (The
        rest, a child run's records, went nowhere: the job's own claims win them back.)"""
        if self.sent and not self.settle_with_row:
            await self._give_back(list(self.sent), self.sent)

    async def release_failed_optional(self, destination: Any) -> None:
        """Give back the claims of the optional destinations that failed (or were not
        sent to as unhealthy): held, they made the next run drop those records as
        already written there, so a destination that recovered never got them. Not the
        claims in :attr:`sent`: those records it did write before it failed."""
        released: List[bytes] = []
        for failed in getattr(destination, "failed_optional_destinations", []):
            held = self._by_target.pop(id(failed), {}).values()
            released.extend(h for h in held if h not in self.sent)
        if not released:
            return
        await self._let_go(released)
        logger.info(
            "Gave back %d content-dedup claims of failed optional destinations",
            len(released),
            extra={"event": "dedup_optional_released", "claims": len(released)},
        )

    async def release_records(self, target: Any, records: List[Any]) -> None:
        """Give back the claims of ``records``, which are not sent to ``target`` after all."""
        held = self._by_target.get(id(target), {})
        released = [held.pop(id(r)) for r in records if id(r) in held]
        if released:
            await self._let_go(released)

    async def _let_go(self, released: List[bytes]) -> None:
        gone = set(released)
        self.hashes = [h for h in self.hashes if h not in gone]
        await self._give_back(released)

    async def _give_back(
        self, record_hashes: Sequence[bytes], sent: Collection[bytes] = ()
    ) -> None:
        """Give back this job's content-dedup claims; a failure is logged, not raised.

        Those in ``sent`` (records a destination acknowledged before the job failed) stay
        held, under :func:`~reflowfy.execution.content_dedup.sent_holder`: a retry of the
        job, or another job, does not send them again.

        When another delivery has the job since (this one stalled past its lease), the rest
        are that one's: the claims name the job, and given back, the next run sent again what
        it had sent.

        Left held, the claims make a re-run of this job drop its records as already
        written until CONTENT_DEDUP_RETENTION_HOURS purges them.
        """
        try:
            if sent:
                await keep_sent_hashes(self._sessions, list(sent), self._job_id)
                logger.info(
                    "%d records were sent before the job stopped; a retry leaves them out",
                    len(sent),
                    extra={"event": "dedup_sent_kept", "claims": len(sent)},
                )
            unsent = [h for h in record_hashes if h not in sent]
            if not await release_record_hashes(self._sessions, unsent, self._job_id, self._token):
                logger.info(
                    "Kept %d content-dedup claims: another delivery has the job now",
                    len(unsent),
                    extra={"event": "dedup_claims_not_ours", "claims": len(unsent)},
                )
        except Exception:
            logger.warning(
                "Could not release %d content-dedup claims",
                len(record_hashes),
                exc_info=True,
                extra={"event": "dedup_release_failed"},
            )
