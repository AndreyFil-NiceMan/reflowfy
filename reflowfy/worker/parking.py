"""Parking a job that its record rate limit holds back, and resuming it.

A job whose records take longer than ``RECORD_RATE_PARK_SECONDS`` (30) to send at its
run's record rate limit does not keep its worker for all that time. The first delivery
fetches and transforms as usual, then **saves the plan** on the job row
(``jobs.parked_records``: the transformed records, the runtime params the steps left and
the start requests the job made; ``parked_sent = 0``), sends the first slice (about
``RECORD_RATE_PARK_SECONDS`` of the rate) and hands the job back: ``pending``, with
``parked_sent`` the records sent so far and ``next_attempt_at`` about when the bucket has
the next token. The drive loop sends it again then, behind the jobs other runs queued
meanwhile, and whichever worker claims it reads the plan (the claim returns
``parked_sent``), skips the fetch and the transformations, resolves the destination for
the records left and sends the next slice. The last slice completes the job and clears
the plan.

**Transformed per slice.** When every transformation works on one record at a time (or the
pipeline sets ``transform_per_slice``), the first delivery transforms only the slice it
sends (``execution/job_runner.JobSlices``) and the plan holds the records **as fetched**
(``source_records``), with the params they started from; each delivery transforms its own
slice. An id that a transformation turns into 5 MB is then never 5 MB in PostgreSQL. The
start requests the slices make are added to the plan as the job parks. A worker from
before this finds no ``records`` in such a plan and fails the job rather than sending
records that were not transformed.

Saved before the first send, the plan bounds what a crash re-sends: a worker that dies
mid-slice leaves the row ``running`` at the last saved position, and once the lease
expires the next delivery sends that slice again (at most ``RECORD_RATE_PARK_SECONDS``
of records), never the whole job. Each park is a small update (state, position, stats):
the records are written once.

Not parked (the job sends everything in one delivery, as before): parking turned off
(``RECORD_RATE_PARK_SECONDS=0``), a destination that is not paced per record (a batch
``api_destination``, refused under a limit anyway) or sends to a pipeline (its start
requests are made by the send, so they would be spread over deliveries), and a plan
that cannot be saved (not JSON, or a database error), each logged as
``record_rate_park_unavailable``.
"""

import asyncio
import json
import logging
import math
import os
from dataclasses import asdict, dataclass
from typing import Any, Dict, List, Optional, Sequence, cast

from sqlalchemy import insert, select, update

from reflowfy.core.moments import without_objects
from reflowfy.core.start_buffer import StartRequest
from reflowfy.destinations.record import RecordDestination, all_targets
from reflowfy.execution.kept_records import KeptRecord
from reflowfy.execution.record_rate import SINGLE_SLOT_RPM, tokens_for
from reflowfy.observability.logging import get_logger
from reflowfy.store.job_row import drop_chunks
from reflowfy.store.models import Job, JobRecordChunk
from reflowfy.worker import record_chunks
from reflowfy.worker.failed_records import insert_failed
from reflowfy.worker.job_store import EncodedJson, JobStore, decode_json, encode_json

logger = get_logger("worker.parking")

DEFAULT_PARK_SECONDS = 30.0
# A saved plan of transformed records above this is worth a warning: each resume reads it.
LARGE_PLAN_BYTES = 16 * 1024 * 1024
# A slice's fetched records below this are never worth transforming to save space.
SHRINK_BYTES = 64 * 1024
# A parked job comes back this much before its next token is due, so the time it takes
# to be sent again and claimed is not lost from the rate (the pacer waits the rest).
RESUME_EARLY_SECONDS = 2.0


def park_seconds() -> float:
    """How long one delivery of a rate-limited job sends before it parks (0: never).
    ``ValueError`` for anything but a number of seconds."""
    raw = os.getenv("RECORD_RATE_PARK_SECONDS", "").strip() or str(DEFAULT_PARK_SECONDS)
    try:
        seconds = float(raw)
    except ValueError:
        seconds = math.nan
    if not math.isfinite(seconds):
        raise ValueError(
            f"RECORD_RATE_PARK_SECONDS must be a number of seconds (0: never), not {raw!r}"
        )
    return max(0.0, seconds)


def why_not_parked(destination: Any) -> Optional[str]:
    """Why a job sending to ``destination`` cannot be parked (None: it can)."""
    return next((why for d in all_targets(destination) if (why := d.why_not_parked())), None)


def window_size(rate: float, seconds: float) -> int:
    """Bound work on a slow run to a single delivery slot."""
    return 1 if rate <= SINGLE_SLOT_RPM else max(1, int(rate / 60.0 * seconds))


def slice_size(destination: Any, records: List[Any], rate_per_minute: float, seconds: float) -> int:
    """How many of ``records`` (from the front) to send before parking: about ``seconds``
    of tokens at ``rate_per_minute``, at least one record (``len(records)``: all)."""
    if seconds <= 0 or rate_per_minute <= 0:
        return len(records)
    budget = window_size(rate_per_minute, seconds)
    if not isinstance(destination, RecordDestination):
        return min(len(records), budget) if tokens_for(destination, records[:1]) else len(records)
    spent = 0
    for index, record in enumerate(records):
        spent += tokens_for(destination, [record])
        if spent > budget:
            return max(1, index)
    return len(records)


def resume_delay(rate_per_minute: float) -> float:
    """Seconds until a parked job is sent again: about when the bucket has its next
    token (a minute at 1 record/min), a little early."""
    if rate_per_minute <= 0:
        return 0.0
    return max(0.0, 60.0 / rate_per_minute - RESUME_EARLY_SECONDS)


@dataclass
class ParkPlan:
    """What a parked job's next delivery resumes from (``jobs.parked_records``)."""

    records: List[Any]
    runtime_params: Dict[str, Any]
    starts: List[StartRequest]

    offset: int = 0
    plan_size: Optional[int] = None
    records_input: Optional[int] = None
    #: The records are as fetched: each delivery transforms the ones it sends.
    untransformed: bool = False
    #: The steps every slice of such a plan runs (None: not checked).
    steps: Optional[List[str]] = None
    #: What the job row holds (without the records of a chunked plan).
    saved: Optional[Dict[str, Any]] = None
    saved_bytes: int = 0

    @property
    def total(self) -> int:
        return self.plan_size if self.plan_size is not None else len(self.records)

    def to_json(self, *, chunked: bool = False) -> Dict[str, Any]:
        """The column's value; raises TypeError/ValueError for what JSON cannot hold."""
        self.encode(chunked=chunked)
        assert self.saved is not None
        return self.saved

    def encode(self, *, chunked: bool = False) -> EncodedJson:
        """:meth:`to_json` as the text to write (large: call it in a thread)."""
        value: Dict[str, Any] = {
            ("source_records" if self.untransformed else "records"): (
                [] if chunked else self.records
            ),
            "records_input": self.records_input,
            "runtime_params": self.runtime_params,
            "starts": [_start_json(s) for s in self.starts],
        }
        if self.untransformed:
            value["steps"] = self.steps
        if chunked:
            value.update(
                format=record_chunks.SOURCE_FORMAT if self.untransformed else record_chunks.FORMAT,
                record_count=len(self.records),
            )
        # Exactly what the column will hold (a tuple comes back a list): the delivery
        # that resumes must see what this one would have sent.
        serialized, saved = encode_json(value)
        if chunked and len(serialized) > record_chunks.MAX_BYTES:
            raise record_chunks.ParkChunkTooLarge("Parked metadata exceeds the 1 MiB limit")
        self.saved_bytes = len(serialized)
        self.saved = saved
        return serialized

    def with_starts(self, starts: List[StartRequest]) -> Optional[Dict[str, Any]]:
        """The column's value with the start requests made so far (None: as it is)."""
        value = [_start_json(s) for s in starts]
        if self.saved is None or value == self.saved["starts"]:
            return None
        return {**self.saved, "starts": value}

    @classmethod
    def from_json(cls, value: Any) -> Optional["ParkPlan"]:
        """The plan in a row's column (None if it holds none)."""
        if not isinstance(value, dict):
            return None
        raw = cast(Dict[str, Any], value)
        untransformed = "source_records" in raw
        records: Any = raw.get("source_records" if untransformed else "records")
        params: Any = raw.get("runtime_params")
        starts: Any = raw.get("starts") or []
        if not isinstance(records, list) or not isinstance(params, dict):
            return None
        return cls(
            records=cast(List[Any], records),
            runtime_params=cast(Dict[str, Any], params),
            records_input=raw.get("records_input"),
            untransformed=untransformed,
            steps=raw.get("steps"),
            saved=raw,
            starts=[StartRequest(**cast(Dict[str, Any], s)) for s in cast(List[Any], starts)],
        )


def _start_json(request: StartRequest) -> Dict[str, Any]:
    """A start request as the plan keeps it. Not which record asked for it: the steps are
    done with it, and a worker from before that field could not read the plan."""
    saved = asdict(request)
    del saved["record"]
    return saved


def park_chunks() -> bool:
    """Whether this worker saves plans in chunks (``REFLOWFY_PARK_CHUNKS``)."""
    return os.getenv("REFLOWFY_PARK_CHUNKS", "").lower() in {"1", "true"}


def can_save_untransformed(records: List[Any], runtime_params: Dict[str, Any]) -> bool:
    """Whether the job row can hold a job's records as fetched: JSON, and small enough for
    its chunks (one may be large, and its transformations make it small)."""
    try:
        # The later slices start from what JSON gives back: it must be the same (an int
        # key comes back a string, a tuple a list).
        # An item at a time, so the event loop gets its turns (see encode_json).
        for original in (runtime_params, *records):
            if json.loads(json.dumps(original, allow_nan=False)) != original:
                return False
        plan = ParkPlan(records, runtime_params, [], untransformed=True)
        plan.to_json(chunked=park_chunks())
        if park_chunks():
            for _ in record_chunks.record_chunks(records):
                pass
    except (TypeError, ValueError):
        return False
    return True


def shrinks(window: List[Any], transformed: List[Any]) -> bool:
    """Whether transformations made ``window`` much smaller, and it was large: such a job
    is better saved transformed. (Not when they dropped it all: nothing to compare.)"""
    if not transformed:
        return False
    before = sum(len(json.dumps(record)) for record in window)
    return before > SHRINK_BYTES and before > 2 * sum(
        len(json.dumps(record, default=str)) for record in transformed
    )


class JobParking(JobStore):
    """The job row writes and reads of parking, on the worker's ``JobStore``."""

    async def _save_park_plan(
        self,
        job_id: str,
        claim_token: Optional[str],
        plan: ParkPlan,
        *,
        pipeline: Any = None,
        execution_id: str = "",
        kept: Sequence[KeptRecord] = (),
    ) -> bool:
        """Save ``plan`` on the job (position 0) while this delivery owns it, with the records
        its steps set aside. False, and logged, when it cannot be saved: the job is then sent
        in one delivery."""
        chunked = park_chunks()
        params_saved = False
        try:
            plan.runtime_params = without_objects(pipeline, plan.runtime_params)
            await asyncio.to_thread(json.dumps, plan.runtime_params)
            params_saved = True
            value = await asyncio.to_thread(lambda: plan.encode(chunked=chunked))
        except (TypeError, ValueError) as exc:
            # Records that chunks cannot hold are an error; a value a step put in the params is
            # ordinary, and the job can be sent whole.
            if chunked and params_saved:
                raise
            logger.warning(
                "Not parking the job: its records or runtime params are not JSON (%s)",
                type(exc).__name__,
                extra={"event": "record_rate_park_unavailable", "reason": "not_json"},
            )
            return False

        async def write() -> bool:
            async with self._async_session() as db:
                result = await db.execute(
                    update(Job)
                    .where(*self._owned(job_id, claim_token))
                    .values(parked_records=value, parked_sent=0)
                )
                if getattr(result, "rowcount", 0) != 1:
                    return False
                if chunked:
                    # The fenced parent update locks the job until the chunks and
                    # marker commit together. Repeating an ambiguous commit is safe.
                    await db.execute(drop_chunks(job_id))
                    for first, records in record_chunks.record_chunks(plan.records):
                        await db.execute(
                            insert(JobRecordChunk).values(
                                job_id=job_id, first_record=first, records=records
                            )
                        )
                if kept:
                    await insert_failed(db, execution_id, job_id, kept)
                await db.commit()
                return True

        try:
            saved = await self._retry_db_operation(write, "save_park_plan")
        except Exception:
            if chunked:
                raise
            logger.warning(
                "Not parking the job: its records could not be saved",
                exc_info=True,
                extra={"event": "record_rate_park_unavailable", "reason": "database_error"},
            )
            return False
        if not saved and claim_token:
            raise RuntimeError("Job ownership changed before the parking plan was saved")
        large = plan.saved_bytes > LARGE_PLAN_BYTES and not plan.untransformed
        logger.log(
            logging.WARNING if large else logging.INFO,
            "Saved the %d %s records of a job its record rate limit holds back (%d bytes)%s",
            len(plan.records),
            "untransformed" if plan.untransformed else "transformed",
            plan.saved_bytes,
            (
                ": every slice reads them all. Make the transformations per_record, or set "
                "transform_per_slice = True on the pipeline, to save them untransformed"
                if large
                else ""
            ),
            extra={
                "event": "record_rate_plan_saved",
                "plan_records": len(plan.records),
                "plan_bytes": plan.saved_bytes,
                "transformed_per_slice": plan.untransformed,
            },
        )
        return saved

    async def _load_park_plan(
        self, job_id: str, offset: int = 0, limit: Optional[int] = None
    ) -> Optional[ParkPlan]:
        """The plan a parked job resumes from."""
        return await self._retry_db_operation(
            lambda: self._read_park_plan(job_id, offset, limit), "load_park_plan"
        )

    async def _read_park_plan(
        self, job_id: str, offset: int, limit: Optional[int]
    ) -> Optional[ParkPlan]:
        async with self._async_session() as db:
            # The whole column, sliced here. Projecting the window in SQL took PostgreSQL
            # about 24 times the plan's size per resume (json_array_elements copies every
            # record, and each -> de-TOASTs the column again); reading it takes 3 times.
            value: Any = (
                await db.execute(select(Job.parked_records).where(Job.job_id == job_id))
            ).scalar_one_or_none()
            if isinstance(value, EncodedJson):
                value = await asyncio.to_thread(decode_json, value)
            total = None
            header = cast(Dict[str, Any], value) if isinstance(value, dict) else {}
            if header.get("format") in record_chunks.FORMATS:
                total = int(header["record_count"])
                if not 0 <= offset < total:
                    return None
                stop = min(offset + limit, total) if limit is not None else total
                records = await record_chunks.load_records(db, job_id, offset, stop)
                key = "source_records" if "source_records" in header else "records"
                value = {**header, key: records}
            plan = ParkPlan.from_json(value)
            if plan is not None and total is not None:
                plan.offset, plan.plan_size, plan.saved = offset, total, header
            return plan
