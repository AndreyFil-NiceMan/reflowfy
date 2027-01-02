"""A destination chosen per record: ``@destination(per_record=True)``.

``define_destination`` builds one destination per job. ``@destination(per_record=True)``
calls a function once per record and sends each record to the destination it returned, so
one job can write to many topics, clusters or URLs::

    @destination(per_record=True, on_error="skip")
    def by_region(record, runtime_params):
        return kafka_destination(bootstrap_servers=..., topic=f"orders-{record['region']}")

    def define_destination(self, records, runtime_params):
        return by_region  # or by_region(option=...) with options

How a job runs (``execution/job_runner.py`` calls :meth:`RecordDestination.route`
right after ``define_destination``):

1. The function is called for every record before anything is sent. Building a
   destination is cheap: none connects before its first send.
2. Records whose destinations are the same class and hold the same things share one
   destination: its config, and what is kept out of it (a Kafka ``headers`` function and
   what it closes over, an ``ssl_context``, a custom destination's own attributes).
3. Connections are shared wider than groups, through one :class:`ConnectionPool` per
   job: one Kafka producer per cluster and credentials (a producer writes to any
   topic), one HTTP client per host. Health checks run once per cluster or host.
   Inside a worker that pool takes its connections from the worker's own pool
   (``destinations/pool.py``), so they outlive the job and serve the next ones.
4. ``send_with_retry`` sends the groups concurrently, each with its own retries, so a
   failed group does not re-send the groups already written. Order is kept within a
   group, not across groups. The first group that fails cancels the rest.
   ``concurrency`` (default ``TRANSFORM_CONCURRENCY``, 16, as for
   ``@transformation(per_record=True)``) is the job's one limit: groups sent at once, and
   per-record requests in flight across *all* groups together. A Kafka group is one
   batch, which needs no limit.

``raise SkipRecord("why")`` drops one record with a reason; ``on_error="skip"`` does the
same for any exception, with its type name as the reason. ``SkipJob`` drops the job.
Skips are reported like a per-record transformation's, under the destination's name.

The function may also return a list of destinations (the record goes to each: a
multicast), or ``fan_out(d1, d2, optional=[d2])`` to mark some optional. A record then
joins several groups; each group is sent and retried on its own. A group that only
optional records chose may fail without failing the job: the failure is logged and
counted (``failed_optional``, ``destinations_failed_optional`` in the job's stats).
"""

import copy
import inspect
import json
import threading
from types import CellType, CodeType, FunctionType, ModuleType
from typing import (
    Any,
    Awaitable,
    Callable,
    ClassVar,
    Dict,
    List,
    NamedTuple,
    Optional,
    Sequence,
    Set,
    Tuple,
    Union,
    cast,
)

from typing_extensions import Concatenate

from reflowfy.core.record_rate import RecordRateNotSupported
from reflowfy.core.async_utils import (
    await_user_code,
    for_each_concurrently,
    run_in_thread,
)
from reflowfy.core.options import option_binder
from reflowfy.core.exceptions import PipelineError, error_name
from reflowfy.destinations.base import (
    BaseDestination,
    ConnectionPool,
    RequestBudget,
    check_concurrency,
)
from reflowfy.core.exceptions import DestinationError, RecordRateStopped
from reflowfy.observability.logging import get_logger
from reflowfy.core.spans import open_step
from reflowfy.core.record_steps import (
    OnError,
    Skipped,
    await_within,
    call_each_record,
    count_skip_reason,
    default_record_concurrency,
)

logger = get_logger("destinations.record")

ADVICE_MIN_RECORDS = 10
"""A job routing at least this many records, each to its own destination, gets advice."""

# Record destinations already advised: once per process, not once per job.
_advised: Set[str] = set()

DestinationOrList = Union[BaseDestination, Sequence[BaseDestination]]
"""What a record destination's function returns for one record."""

RecordDestinationFn = Callable[
    Concatenate[Any, Any, ...], Union[DestinationOrList, Awaitable[DestinationOrList]]
]
"""``(record, runtime_params, **options) -> BaseDestination`` (sync or ``async def``).

Also a list of destinations, or ``fan_out(...)`` (itself a ``BaseDestination``). `Any`
in the two leading positions, as for ``@transformation``: the arity is checked without
rejecting an author's own params TypedDict. ``Sequence`` so ``-> List[KafkaDestination]``
is accepted (``List`` is invariant)."""


class RecordDestinationError(PipelineError):
    """The function of a ``@destination(per_record=True)`` failed on a record, or returned no destination.

    Names the destination, the record's position and the exception type — never the
    record's contents. ``original_error`` holds the exception the function raised.
    """

    #: A wrapper: a failed job is counted under ``original_error`` (:func:`failure_type`).
    counted_as_cause: ClassVar[bool] = True


class RouteResult(NamedTuple):
    """What :meth:`RecordDestination.route` did with a job's records."""

    records: List[Any]
    """The records that got a destination, in input order."""
    skip_reasons: Dict[str, int]
    """Skip reason -> records skipped for it (bounded like a transformation's)."""


RouteTargets = List[Tuple[BaseDestination, bool]]
"""What one record goes to: (destination, optional) pairs."""


class RecordDestination(BaseDestination):
    """Sends each record to the destination :meth:`destination_for_record` returns for it.

    Usually built with ``@destination(per_record=True)``. Subclass it and override
    :meth:`destination_for_record` (sync or ``async def``) for anything the decorator
    does not cover. One instance serves one job: ``define_destination`` builds a new one
    each time.
    """

    name: ClassVar[str] = "record_destination"
    on_error: ClassVar[OnError] = "fail"
    concurrency: ClassVar[Optional[int]] = None
    """The job's one limit: requests in flight across all destinations together (a
    per-record ``api_destination``; a Kafka group is one batch), destinations sent to,
    health-checked and closed at once, and records routed at once when the function is
    ``async def``. Default ``TRANSFORM_CONCURRENCY`` (16), as for
    ``@transformation(per_record=True)``. A sync function routes its records one after another,
    in a thread."""
    timeout: ClassVar[Optional[float]] = None
    """Seconds allowed per record for an ``async def`` function; ``None`` means no
    limit. A timeout is an error like any other: it fails the job, or with
    ``on_error="skip"`` skips the record with the reason ``TimeoutError``."""

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        if isinstance(cls.concurrency, (int, float)):
            check_concurrency(f"{cls.__name__}.concurrency", cls.concurrency)

    def __init__(self, **options: Any):
        # The routed destinations are what records are written to; this one's config
        # only names it.
        super().__init__({"record_destination": self.name})
        bind_options = getattr(type(self), "_bind_options", None)
        if bind_options is not None:
            # A typo fails here, in define_destination — not on every record at route
            # time, where on_error="skip" would quietly skip them all.
            bind_options(options)
        self.options = options
        self._start_job()

    def _start_job(self) -> None:
        """Forget the last job's routing: one instance returned by every
        ``define_destination`` (built once, in ``__init__``) used to carry its groups,
        its routed records and its ``failed_optional`` into the next job."""
        self._groups: List[BaseDestination] = []
        self._index_of: Dict[int, int] = {}  # a group's id() -> its place in _groups
        # The number: destinations of one record that differ only in what is its own.
        self._group_by_key: Dict[Tuple[str, int], int] = {}
        self._named_in_keys: List[List[Any]] = []
        # A fan-out returns the same destinations for every record: each is looked into once.
        # The destination is kept with its key, or its address could be another one's.
        self._key_of: Dict[Tuple[int, bool], Tuple[BaseDestination, str]] = {}
        # A group is required as soon as one record chose it without optional=.
        self._group_required: List[bool] = []
        self._groups_of_record: Dict[int, List[int]] = {}
        self.failed_optional: List[str] = []
        """Optional destinations that failed this job (type names), in failure order."""
        self.failed_optional_destinations: List[BaseDestination] = []
        """The same, as the group destinations themselves (what ``destinations_for``
        returns): the worker gives back their content-dedup claims."""
        # Optional groups whose health check failed: not sent to (see health_check).
        self._unhealthy_optional: Set[int] = set()
        # Keeps routed records alive, so their id() is not reused within the job.
        self._routed: List[Any] = []
        # Shared by every routed destination.
        self._pool = ConnectionPool()
        self._budget = RequestBudget(self.effective_concurrency())

    def fixed_targets(self) -> Optional[List[Tuple[BaseDestination, bool]]]:
        """``(destination, optional)`` pairs when every record goes to the same
        destinations (``fan_out``), so a record destination may return this one;
        None when the targets depend on the record (the default)."""
        return None

    def destination_for_record(self, record: Any, runtime_params: Any) -> Any:
        """The destination ``record`` goes to. May be ``async def`` in a subclass."""
        raise NotImplementedError(f"{type(self).__name__} must implement destination_for_record")

    def effective_concurrency(self) -> int:
        """The cap this destination runs with."""

        if self.concurrency is None:
            return default_record_concurrency()
        # A value set on the instance is never seen by __init_subclass__, and 0 made the
        # job's request budget a semaphore no request could ever acquire.
        return check_concurrency(f"{type(self).__name__}.concurrency", self.concurrency)

    def reported_concurrency(self) -> Optional[int]:
        """Records routed at once, for an ``async def`` function; None: one at a time."""
        if not inspect.iscoroutinefunction(self.destination_for_record):
            return None
        return self.effective_concurrency()

    # ------------------------------------------------------------------ routing

    @property
    def destinations(self) -> List[BaseDestination]:
        """The distinct destinations the routed records go to, in first-seen order."""
        return list(self._groups)

    def destinations_for(self, record: Any) -> List[BaseDestination]:
        """Every destination a routed ``record`` (the same object) goes to."""
        try:
            return [self._groups[index] for index in self._groups_of_record[id(record)]]
        except KeyError:
            raise KeyError(f"record_destination {self.name!r}: record was not routed") from None

    def requires(self, destination: BaseDestination) -> bool:
        """Whether the job fails when this one of :attr:`destinations` does."""
        return self._group_required[self._index_of[id(destination)]]

    def keep_only(self, record: Any, destinations: Sequence[BaseDestination]) -> None:
        """Send ``record`` only to these of its destinations (content dedup: the others
        already have it)."""
        keep = {id(d) for d in destinations}
        self._groups_of_record[id(record)] = [
            index for index in self._groups_of_record[id(record)] if id(self._groups[index]) in keep
        ]

    async def route(self, records: List[Any], runtime_params: Any) -> RouteResult:
        """Choose a destination for every record of a job. Nothing is sent.

        Every record is routed before the caller sends any, so a record that fails
        the job (``on_error="fail"``) fails it with nothing written. Starts the job:
        what an earlier job routed through this instance is forgotten.
        """
        self._start_job()
        return await self._route(records, runtime_params)

    async def _route(self, records: List[Any], runtime_params: Any) -> RouteResult:
        results = await self._targets_of(records, runtime_params)
        kept: List[Any] = []
        skip_reasons: Dict[str, int] = {}
        for record, result in zip(records, results):
            if isinstance(result, Skipped):
                count_skip_reason(skip_reasons, result.reason)
                continue
            groups: List[int] = []
            # What the record requires first: an optional request equal to it is the same one.
            for destination, optional in sorted(result, key=lambda target: target[1]):
                index = self._group_index(record, destination, optional)
                if index not in groups:
                    groups.append(index)
            self._groups_of_record[id(record)] = groups
            self._routed.append(record)
            kept.append(record)

        if kept:
            self._advise(len(kept))
            logger.info(
                "%s routed %d records to %d destinations",
                self.name,
                len(kept),
                len(self._groups),
                extra={
                    "event": "records_routed",
                    "record_destination": self.name,
                    "records_routed": len(kept),
                    "destinations": len(self._groups),
                },
            )
        elif records:
            # Every record skipped looks like an empty job otherwise; a broken config
            # (every lookup raising) should stand out.
            logger.warning(
                "All %d records skipped by %s — nothing to send",
                len(records),
                self.name,
                extra={"event": "records_all_skipped", "record_destination": self.name},
            )
        return RouteResult(kept, skip_reasons)

    async def _targets_of(
        self,
        records: List[Any],
        runtime_params: Any,
        positions: Optional[Sequence[int]] = None,
        total: Optional[int] = None,
    ) -> List[Union[RouteTargets, Skipped]]:
        """Each record's ``(destination, optional)`` targets, or why it was skipped.

        Calls the function for every record; records nothing and sends nothing.
        ``positions``/``total``: where ``records`` sit in the job, for messages, when
        they are a part of it (a fan-out passes only the records not yet skipped).
        """
        at = list(positions) if positions is not None else list(range(len(records)))
        of = total if total is not None else len(records)

        def fail(index: int, exc: Exception) -> Exception:
            return RecordDestinationError(
                f"record_destination {self.name!r} failed on record {at[index] + 1} of {of}: "
                f"{error_name(exc)}",
                original_error=exc,
            )

        def call(record: Any) -> Any:
            if concurrency is None:
                return self.destination_for_record(record, runtime_params)
            return await_within(self.timeout, self.destination_for_record, record, runtime_params)

        concurrency = self.reported_concurrency()
        return await call_each_record(
            records,
            call,
            concurrency=concurrency,
            accept=lambda index, produced: self._checked(produced, at[index], of),
            fail=fail,
            on_error=self.on_error,
            step=self.name,
            log=logger,
            positions=at,
        )

    def _advise(self, routed: int) -> None:
        """Say once when every record got a destination of its own.

        Shared connections keep that fast, but it usually means a per-record value
        (an id in an f-string URL) went into the destination's config, where it is not
        URL-encoded. A ``body`` of each record's own makes no destination of its own.
        """
        if routed < ADVICE_MIN_RECORDS or len(self._groups) < routed:
            return
        if self.name in _advised:
            return
        if len({self._key(d, shared=True) for d in self._groups}) < routed:
            return  # optional ones apart only by their body
        _advised.add(self.name)
        logger.warning(
            "%s built a destination per record (%d/%d): put per-record values in "
            "templates — api_destination(url='.../{id}'), "
            "headers={'X': '{field}'}, kafka_destination(key='{field}') — so records "
            "share a destination and values are encoded",
            self.name,
            len(self._groups),
            routed,
            extra={"event": "destination_per_record", "record_destination": self.name},
        )

    def _checked(self, produced: Any, index: int, total: int) -> RouteTargets:
        # A wrong return is a bug in the function, not bad data: it fails the job
        # whatever on_error says.
        kind = type(produced).__name__
        if isinstance(produced, RecordDestination):
            fixed = produced.fixed_targets()
            if fixed is not None:  # fan_out(...): the same targets for this record
                return [(d.for_each_record(), optional) for d, optional in fixed]
            raise RecordDestinationError(
                f"record_destination {self.name!r} returned {kind} for record "
                f"{index + 1} of {total}, which chooses destinations per record itself; "
                "return the destinations it would choose, or put both in "
                "define_destination's list"
            )
        if isinstance(produced, (list, tuple)) and produced:
            items = cast(Sequence[Any], produced)
            if all(is_routable(d) for d in items):
                return [(cast(BaseDestination, d).for_each_record(), False) for d in items]
        elif is_routable(produced):
            return [(cast(BaseDestination, produced).for_each_record(), False)]
        raise RecordDestinationError(
            f"record_destination {self.name!r} returned {kind} for "
            f"record {index + 1} of {total}; expected a destination such as "
            "kafka_destination(...), a non-empty list of them, or fan_out(...). "
            "Filter records in a transformation, not here."
        )

    def _group_index(self, record: Any, destination: BaseDestination, optional: bool) -> int:
        """The group ``record`` joins for ``destination``: an equal one's, or a new one."""
        own = {name: destination.config[name] for name in destination.of_each_record}
        nth = 0
        while (
            own
            and (index := self._group_by_key.get((self._key(destination, True), nth))) is not None
        ):
            held = cast(Dict[int, Dict[str, Any]], self._groups[index].own_config)
            # One that may fail alone only joins what this record requires already: with the
            # others' requests, its failure would be the job's, or stop theirs.
            if _same(held.get(id(record), own if not optional else None), own):
                held[id(record)] = own
                return index
            nth += 1  # this record goes there already, with something else of its own
        shared = bool(own) and not optional
        key = self._key(destination, shared), nth if shared else 0
        index = self._group_by_key.get(key)
        if index is not None:
            if not optional:
                self._group_required[index] = True
            return index
        if shared:
            # Not the author's object: another job may be sending with it right now.
            destination = copy.copy(destination)
            destination.own_config = {id(record): own}
        destination.connection_pool = self._pool
        destination.request_budget = self._budget
        self._index_of[id(destination)] = len(self._groups)
        self._groups.append(destination)
        self._group_required.append(not optional)
        self._group_by_key[key] = len(self._groups) - 1
        return len(self._groups) - 1

    def _key(self, destination: BaseDestination, shared: bool) -> str:
        """Its group's key; ``shared``: without what is one record's own."""
        known = self._key_of.get((id(destination), shared))
        if known is None:
            named: List[Any] = []
            known = destination, _group_key(destination, named, shared)
            self._key_of[id(destination), shared] = known
            self._named_in_keys.append(named)
        return known[1]

    def _buckets(self, records: List[Any]) -> List[Tuple[int, List[Any]]]:
        by_group: Dict[int, List[int]] = {}
        for position, record in enumerate(records):
            for index in self._groups_of_record[id(record)]:
                by_group.setdefault(index, []).append(position)
        for index, positions in by_group.items():
            self._groups[index].records_at = (positions, len(records))
        return [(index, [records[p] for p in at]) for index, at in sorted(by_group.items())]

    async def _send_groups(
        self, records: List[Any], metadata: Optional[Dict[str, Any]], retry: bool
    ) -> None:
        """Send each group its records, ``concurrency`` groups at a time.

        A required group's failure fails the job and cancels the sends in flight; an
        optional group's is logged and recorded in :attr:`failed_optional`. A required
        group that refuses its records does so before any group is sent to.
        """
        await run_in_thread(self.check_records, records)

        async def send_one(_: int, bucket: Tuple[int, List[Any]]) -> None:
            index, batch = bucket
            destination = self._groups[index]
            if index in self._unhealthy_optional and not self._group_required[index]:
                unhealthy = DestinationError(
                    type(destination).__name__, "its health check failed, so it was not sent to"
                )
                self._optional_failed(destination, unhealthy, len(batch))
                return
            try:
                if retry:
                    with open_step(
                        f"send {type(destination).__name__}",
                        records=len(batch),
                        optional=not self._group_required[index],
                    ):
                        await destination.send_with_retry(batch, metadata)
                else:
                    await destination.send(batch, metadata)
            except (RecordRateStopped, RecordRateNotSupported):
                raise  # about the run's record rate limit, not this destination
            except Exception as exc:
                if not self.failed_alone(destination, exc, len(batch)):
                    raise

        await for_each_concurrently(self._buckets(records), self.effective_concurrency(), send_one)

    def failed_alone(self, destination: BaseDestination, exc: Exception, records: int) -> bool:
        """Record the failure of a group if it is optional; False if it fails the job."""
        if self.requires(destination):
            return False
        self._optional_failed(destination, exc, records)
        return True

    def _optional_failed(self, destination: BaseDestination, exc: Exception, records: int) -> None:
        kind = type(destination).__name__
        self.failed_optional.append(kind)
        self.failed_optional_destinations.append(destination)
        # A destination error names a position, never a record; anything else: its type.
        detail = str(exc) if isinstance(exc, DestinationError) else type(exc).__name__
        logger.warning(
            "%s: optional destination %s failed, %d records not written there: %s",
            self.name,
            kind,
            records,
            detail,
            extra={
                "event": "destination_optional_failed",
                "record_destination": self.name,
                "destination_type": kind,
                "error_type": type(exc).__name__,
                "records": records,
            },
        )

    async def _ensure_routed(self, records: List[Any], metadata: Any) -> List[Any]:
        """``records`` minus any skipped, routing those no caller routed yet.

        The job runner routes before the send; this covers a direct ``send`` call.
        """
        unrouted = [r for r in records if id(r) not in self._groups_of_record]
        if not unrouted:
            return records
        result = await self._route(unrouted, metadata if metadata is not None else {})
        skipped = len(unrouted) - len(result.records)
        if skipped:
            logger.warning(
                "%s skipped %d records at send time",
                self.name,
                skipped,
                extra={"event": "records_skipped", "record_destination": self.name},
            )
        return [r for r in records if id(r) in self._groups_of_record]

    # ------------------------------------------------------------------ destination API

    def check_messages(self, records: List[Any]) -> None:
        """Each group's messages for the records routed to it (routed by the job runner). An
        optional one that refuses fails alone, as in the send."""
        routed = [r for r in records if id(r) in self._groups_of_record]
        for index, batch in self._buckets(routed):
            destination = self._groups[index]
            try:
                destination.check_messages(batch)
            except Exception as exc:
                if not self.failed_alone(destination, exc, len(batch)):
                    raise

    def check_record_rate(self) -> None:
        """Each group's that records were routed to, optional or not: it is about the run's
        limit, not that destination (as in ``_send_groups``)."""
        for index in sorted({i for groups in self._groups_of_record.values() for i in groups}):
            self._groups[index].check_record_rate()

    def check_records(self, records: List[Any]) -> None:
        """Each required group's; an optional one that refuses fails alone, in its send. So
        does the only one: nothing else is written before it."""
        buckets = self._buckets(records)
        for index, batch in buckets:
            if len(buckets) > 1 and self._group_required[index]:
                self._groups[index].check_records(batch)

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        """Send each record to its destination, ``concurrency`` destinations at a time."""
        records = await self._ensure_routed(records, metadata)
        await self._send_groups(records, metadata, retry=False)

    async def send_with_retry(
        self, records: List[Any], metadata: Optional[Dict[str, Any]] = None
    ) -> None:
        """Like :meth:`send`, each destination with its own retries.

        A destination that fails after its retries fails the job and cancels the sends
        still in flight; destinations already written are not written again by this call.
        """
        records = await self._ensure_routed(records, metadata)
        await self._send_groups(records, metadata, retry=True)

    async def health_check(self) -> bool:
        """Every routed destination is healthy (none routed: healthy).

        One check per :meth:`BaseDestination.health_key` — per cluster or host, not
        per routed destination — run concurrently. An unhealthy optional destination
        does not fail the job: it is logged, and not sent to (counted in
        :attr:`failed_optional` when the send would have reached it).
        """
        self._unhealthy_optional = set()  # this check's answer replaces the last one's
        checks: Dict[str, BaseDestination] = {}
        required: Dict[str, bool] = {}
        groups_of_key: Dict[str, List[int]] = {}
        for index, destination in enumerate(self._groups):
            key = destination.health_key()
            key = key if key is not None else f"#{index}"
            checks.setdefault(key, destination)
            required[key] = required.get(key, False) or self._group_required[index]
            groups_of_key.setdefault(key, []).append(index)
        keys = list(checks)
        healthy: List[bool] = [True] * len(keys)

        async def check(index: int, key: str) -> None:
            healthy[index] = await await_user_code(checks[key].health_check())

        await for_each_concurrently(keys, self.effective_concurrency(), check)
        for key, ok in zip(keys, healthy):
            if not ok and not required[key]:
                # Sending to it anyway cost every job its retries (seconds each) to
                # reach the same failure.
                self._unhealthy_optional.update(groups_of_key[key])
                logger.warning(
                    "%s: optional destination %s is unhealthy; not sending to it, "
                    "sending to the others",
                    self.name,
                    type(checks[key]).__name__,
                    extra={
                        "event": "destination_optional_unhealthy",
                        "record_destination": self.name,
                    },
                )
        return all(ok or not required[key] for key, ok in zip(keys, healthy))

    async def close(self) -> None:
        """Close every routed destination; the first error is raised after all were tried."""
        errors: List[Optional[BaseException]] = [None] * len(self._groups)

        async def close_one(index: int, destination: BaseDestination) -> None:
            try:
                await await_user_code(destination.close())
            except Exception as exc:
                errors[index] = exc

        await for_each_concurrently(self._groups, self.effective_concurrency(), close_one)
        try:
            await self._pool.close()  # the shared producers and clients
        except Exception as exc:
            errors.append(exc)
        first_error = next((e for e in errors if e is not None), None)
        if first_error is not None:
            raise first_error

    def __repr__(self) -> str:
        # Not the routed destinations' configs: those hold credentials.
        types = sorted({type(d).__name__ for d in self._groups})
        routed = f", {len(self._groups)} destinations ({', '.join(types)})" if types else ""
        return f"{type(self).__name__}({self.name!r}{routed})"


def is_routable(destination: Any) -> bool:
    """A destination records can be routed to: not another record destination."""
    return isinstance(destination, BaseDestination) and not isinstance(
        destination, RecordDestination
    )


def _group_key(
    destination: BaseDestination, named: Optional[List[Any]] = None, shared: bool = False
) -> str:
    """Destinations with equal keys are the same place, reached the same way.

    Everything the instance holds counts, not only ``config``: a ``headers=`` function, an
    ``ssl_context`` or a custom destination's own attribute is where a record goes, or with
    whose credentials. Merging by ``config`` sent a tenant's records with another's token.
    ``named`` collects the objects the key names by their address, to be kept with it.
    ``shared``: without what is one record's own (``of_each_record``).
    """
    state = {k: v for k, v in vars(destination).items() if k not in _SET_BY_THE_GROUP}
    if shared:
        own = destination.of_each_record
        state["config"] = {k: v for k, v in destination.config.items() if k not in own}
    state["retry_config"] = repr(destination.retry_config)
    return json.dumps(_Parts([] if named is None else named).of([type(destination), state]))


def _same(one: Any, other: Any) -> bool:
    """Equal as what is sent: ``True`` is not ``1``."""
    if one is other:
        return True
    return json.dumps(_Parts([]).of(one)) == json.dumps(_Parts([]).of(other))


# What joining a group sets on the destination: not part of what it is.
_SET_BY_THE_GROUP = frozenset(
    {"connection_pool", "request_budget", "records_at", "own_config", "_used_pool", "_own_pool"}
)


# A shared table a function reads is compared as an object, not by content, from this size:
# it is the same one for every record.
_LARGE_TABLE = 100
# Objects looked into for one destination; from here on they are compared as objects.
_MOST_OBJECTS = 200
_LOCKS = (type(threading.Lock()), type(threading.RLock()))


class _Parts:
    """The parts of one group's key: what each value of a destination is, not which object
    holds it, since a destination built per record holds new objects every time.

    Plain data counts by content, a function by its code and what it closes over, any other
    object by the state it would be copied with. One that keeps its state to itself (an
    ``ssl.SSLContext``, a client holding one) is only equal to itself: sending with another
    record's could be sending with another tenant's credentials.
    """

    def __init__(self, named: List[Any]) -> None:
        self._named = named
        self._open: List[int] = []  # what is being looked into, for a value holding itself
        self._objects = 0

    def of(self, value: Any) -> Any:
        if value is None or isinstance(value, (str, int, float)):
            return value
        if isinstance(value, bytes):
            return ["bytes", value.hex()]
        if isinstance(value, _LOCKS):
            return ["lock"]
        if isinstance(value, (type, CodeType, ModuleType)):
            return self._itself(value)
        if id(value) in self._open:
            return ["itself", self._open.index(id(value))]
        self._open.append(id(value))
        try:
            return self._inside(value)
        finally:
            self._open.pop()

    def _itself(self, value: Any) -> Any:
        self._named.append(value)  # freed, its address could be another object's
        return ["object", id(value)]

    def _inside(self, value: Any) -> Any:
        if isinstance(value, dict):
            mapping = cast(Dict[Any, Any], value)
            pairs = [[self.of(k), self.of(v)] for k, v in mapping.items()]
            return {"dict": sorted(pairs, key=repr)}
        if isinstance(value, (list, tuple)):
            return [self.of(item) for item in cast(Sequence[Any], value)]
        if isinstance(value, (set, frozenset)):
            return {"set": sorted((self.of(i) for i in cast(Set[Any], value)), key=repr)}
        if isinstance(value, FunctionType):
            held = [*(value.__defaults__ or ()), *(value.__kwdefaults__ or {}).values()]
            held += [c.cell_contents for c in value.__closure__ or () if c != CellType()]
            return ["function", id(value.__code__), [self._held(v) for v in held]]
        return self._state(value)

    def _held(self, value: Any) -> Any:
        if isinstance(value, (dict, list, tuple, set, frozenset)):
            if len(cast(Sequence[Any], value)) > _LARGE_TABLE:
                return self._itself(cast(object, value))
        return self.of(value)

    def _state(self, value: Any) -> Any:
        self._objects += 1
        if self._objects <= _MOST_OBJECTS:
            try:
                # What copy() and pickle rebuild the object from: refused by the ones that
                # hold something Python cannot see. A text is the name of a global.
                made_of: Any = value.__reduce_ex__(2)
            except Exception:
                made_of = None
            if isinstance(made_of, tuple):
                parts = cast(Tuple[Any, ...], made_of)
                # The fourth and fifth part are iterators over a container's items.
                items = [list(part) for part in parts[3:5] if part is not None]
                return ["state", self.of([*parts[:3], *items])]
        return self._itself(value)


def targets_of(destination: Any, record: Any) -> List[Any]:
    """Every destination a routed ``record`` goes to: a plain ``destination`` is the only one."""
    if isinstance(destination, RecordDestination):
        return destination.destinations_for(record)
    return [destination]


def all_targets(destination: Any) -> List[Any]:
    """The distinct destinations a job sends to: a plain ``destination`` is the only one."""
    if isinstance(destination, RecordDestination):
        return destination.destinations
    return [destination]


def make_record_destination(
    func: RecordDestinationFn,
    name: str,
    on_error: OnError,
    concurrency: Optional[int],
    timeout: Optional[float] = None,
) -> "type[RecordDestination]":
    """The :class:`RecordDestination` subclass ``@destination(per_record=True)`` builds for ``func``.

    Instances take keyword options, passed on to every call:
    ``by_region(env="prod")`` calls ``func(record, runtime_params, env="prod")``.
    """
    if inspect.iscoroutinefunction(func):

        async def destination_for_record_async(
            self: RecordDestination, record: Any, runtime_params: Any
        ) -> Any:
            return await func(record, runtime_params, **self.options)

        method: Callable[..., Any] = destination_for_record_async
    else:

        def destination_for_record(
            self: RecordDestination, record: Any, runtime_params: Any
        ) -> Any:
            return func(record, runtime_params, **self.options)

        method = destination_for_record

    cls = type(
        func.__name__,
        (RecordDestination,),
        {
            "name": name,
            "on_error": on_error,
            "concurrency": concurrency,
            "timeout": timeout,
            "destination_for_record": method,
            "_bind_options": staticmethod(option_binder(func, f"destination {name!r}")),
            "__doc__": func.__doc__ or f"Record destination: {name}",
            "__module__": func.__module__,
        },
    )
    return cls
