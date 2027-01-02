"""Base destination interface with retry logic."""

import asyncio
import contextlib
from abc import ABC, abstractmethod
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncContextManager,
    Dict,
    List,
    Literal,
    Optional,
    Sequence,
    Tuple,
    Type,
    Union,
    cast,
)

from reflowfy.core.async_utils import await_user_code
from reflowfy.core.delivery import report_sent
from reflowfy.core.record_rate import (
    RecordRateNotSupported,
    current_pacer,
    first_attempts,
)
from reflowfy.core.record_steps import check_concurrency, default_record_concurrency
from reflowfy.core.spans import annotate
from reflowfy.core.retry import RetryConfig, destination_defaults, retry_async
from reflowfy.core.secrets import redact_config
from reflowfy.destinations.delivered import mark_written, one_send
from reflowfy.destinations.pool import ConnectionPool

# Re-exported: pipelines written before these moved to core.exceptions import them from here.
from reflowfy.core.exceptions import DestinationError as DestinationError
from reflowfy.core.exceptions import PermanentDestinationError as PermanentDestinationError

if TYPE_CHECKING:
    from reflowfy.core.push_pipeline import PushPipeline

__all__ = [
    "BaseDestination",
    "ConnectionPool",
    "RetryConfig",
    "check_concurrency",
]

# How a destination follows a pipeline's record rate limit (see send_with_retry):
# "batch" takes a token per record, then sends them all; "slices" sends about a second's
# worth of records per token request; "per_request" takes one per request itself (in
# send, through core.record_rate.pay_once); "none" takes none; "refuse" cannot follow one.
RecordPacing = Literal["batch", "slices", "per_request", "none", "refuse"]


class RequestBudget:
    """At most ``limit`` requests in flight over all the destinations of one job."""

    def __init__(self, limit: int) -> None:
        self.limit = limit
        self.slots = asyncio.Semaphore(limit)


class BaseDestination(ABC):
    """
    Base class for all destinations.

    Destinations are responsible for:
    1. Sending transformed data
    2. Health checks
    3. Retry logic with exponential backoff
    """

    record_pacing: RecordPacing = "batch"

    of_each_record: Tuple[str, ...] = ()
    """Config keys whose value belongs to the one record a ``@destination(per_record=True)``
    built this for. Destinations that differ only there are one destination: its requests share
    their limits, and one that fails lets those on the wire end. Not optional ones: each of
    those may fail alone."""

    def __init__(self, config: Dict[str, Any], retry_config: Optional[RetryConfig] = None):
        """
        Initialize destination with configuration.

        Args:
            config: Destination-specific configuration
            retry_config: Optional retry configuration
        """
        if retry_config is not None and not isinstance(cast(object, retry_config), RetryConfig):
            # It used to be taken and fail the first send with an AttributeError.
            raise TypeError(
                f"{type(self).__name__}: retry_config must be a RetryConfig (e.g. "
                f"RetryConfig(max_attempts=3)) or None, got {type(retry_config).__name__}"
            )
        self.config = config
        self.retry_config = retry_config or RetryConfig()
        # What identifies this destination for content dedup; None = the whole config.
        self.dedup_identity: Optional[Any] = None
        # Set by a @destination(per_record=True): connections shared with the job's other
        # destinations (used by ConnectedDestination).
        self.connection_pool: Optional[ConnectionPool] = None
        # Set by a @destination(per_record=True): requests in flight at once over all the
        # job's destinations. None: the default, for this destination alone.
        self.request_budget: Optional[RequestBudget] = None
        # Set by a @destination(per_record=True): where the records it is about to send sit
        # in the job's, and how many those are, for errors that name one.
        self.records_at: Optional[Tuple[List[int], int]] = None
        # Set by a @destination(per_record=True) that sends many records here: what
        # ``of_each_record`` names, for each of them, by the record's id().
        self.own_config: Optional[Dict[int, Dict[str, Any]]] = None

    def _place_of(self, index: int, total: int) -> Tuple[int, int]:
        """The position to name for the ``index``-th of the ``total`` records of a send, and
        of how many: a destination of one record would say "record 1 of 1" for each."""
        if self.records_at is None or len(self.records_at[0]) != total:
            return index, total
        return self.records_at[0][index], self.records_at[1]

    def _concurrency(self) -> int:
        """How many records' requests to work on at once, for a destination that sends one
        per record. Each request also takes a :meth:`_request_slot`."""
        if self.request_budget is None:
            return default_record_concurrency()
        return self.request_budget.limit

    def _request_slot(self) -> AsyncContextManager[None]:
        """Held while one request is on the wire: the job's destinations share the slots."""
        if self.request_budget is None:
            return contextlib.nullcontext()
        return self.request_budget.slots

    def why_not_parked(self) -> Optional[str]:
        """Why a job sending here must not stop between slices to wait for a record rate
        limit (None: it may). Logged as the ``reason`` of ``record_rate_park_unavailable``."""
        if self.record_pacing == "refuse":
            return "its destination cannot be paced per record"
        return None

    @abstractmethod
    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        """
        Send records to destination.

        Args:
            records: List of records to send
            metadata: Optional metadata (execution_id, batch_id, etc.)

        Raises:
            DestinationError: If send fails after retries
        """
        pass

    @abstractmethod
    async def health_check(self) -> bool:
        """
        Check if destination is healthy and accessible.

        Returns:
            True if healthy, False otherwise
        """
        pass

    def check_messages(self, records: List[Any]) -> None:
        """Build what ``send`` would write for ``records``, sending nothing.

        Raises the send's own errors (a ``{field}`` template with no field, a value
        that is not JSON), so ``reflowfy test --dry-run`` fails where the real send
        would. Nothing to build by default.
        """
        return None

    def for_each_record(self) -> "BaseDestination":
        """What to send with when a ``@destination(per_record=True)`` function returned this
        destination for a record: itself, unless it sends a job's records as one request."""
        return self

    def check_for_the_job(self) -> None:
        """Raise ``ValueError`` if a setting needs a single record. Asked of a destination that
        ``define_destination`` returned for the whole job."""
        return None

    def check_record_rate(self) -> None:
        """Raise ``RecordRateNotSupported`` if this destination cannot follow a record rate
        limit. ``send_with_retry`` asks, and ``reflowfy test --dry-run``, which sends nothing."""
        if self.record_pacing == "refuse":
            raise RecordRateNotSupported(
                f"{type(self).__name__} sends a job's records in one request, so it cannot "
                "follow a record rate limit (record_rate_limit): return it from a "
                "@destination(per_record=True) function, or use rate_limit (jobs per minute)"
            )

    def check_records(self, records: List[Any]) -> None:
        """Refuse ``records`` this destination can never take, before any is sent.

        Asked where a job has several destinations, with exactly the records about to go to
        this one: failing in ``send`` instead would leave them written to the others.
        Nothing to refuse by default.
        """
        return None

    def health_key(self) -> Optional[str]:
        """Destinations with the same key share one health check per job; None: its own.

        A ``@destination(per_record=True)`` checks each distinct key once — one probe per host or
        cluster, not one per routed destination.
        """
        return None

    def identity_config(self) -> Dict[str, Any]:
        """The part of ``config`` that says where records are written, for content dedup.

        The whole config by default. A destination drops tuning knobs here (how
        fast, not where): they would make every record look like new work after a
        change, and adding one would change the hash of every existing destination.
        """
        return self.config

    def record_place(self, record: Any) -> Optional[str]:
        """Where inside this destination ``record`` goes, for content dedup.

        For a destination that a function of the record steers: ``identity_config`` cannot
        tell two such functions apart, and taking one place for another loses the record.
        None (the default) when ``identity_config`` says it all.
        """
        return None

    def span_target(self) -> Dict[str, Any]:
        """Where this destination writes, for its span: a topic, a host, a pipeline.

        Never a credential or a full URL (it can hold one, or a record's value).
        """
        return {}

    async def close(self) -> None:
        """
        Release any resources held by the destination (connections, clients).

        Default is a no-op for stateless destinations. Connection-backed
        destinations (e.g. Kafka) override this to close their producer.
        Always safe and idempotent to call.
        """
        return None

    async def send_with_retry(
        self, records: List[Any], metadata: Optional[Dict[str, Any]] = None
    ) -> None:
        """
        Send records with automatic retry and exponential backoff.

        A :class:`DestinationError` is retried, except a
        :class:`PermanentDestinationError` (retrying cannot fix it); ``retry_on`` /
        ``never_retry`` on the :class:`RetryConfig` replace those defaults. A
        ``retry_after`` on the error replaces the backoff, capped at
        ``max_wait_seconds``. Each retry is logged (``step_retry``) and counted on the
        job as ``destination:<class name>``.

        Args:
            records: Records to send
            metadata: Optional metadata

        Under a pipeline's record rate limit (the worker's
        :func:`~reflowfy.core.record_rate.record_rate_scope`), each record takes a token
        the first time it is sent, as :attr:`record_pacing` says.
        """
        annotate(self.span_target)
        pacer = current_pacer()
        if pacer is None or self.record_pacing == "none" or not records:
            await self._send_retrying(records, metadata)
            return
        self.check_record_rate()
        # Only a record's first attempt costs a token: retries below take none.
        if self.record_pacing == "per_request":
            with first_attempts():
                await self._send_retrying(records, metadata)
            return
        # Each slice has its own retries, so a failed slice does not re-send the earlier ones.
        # Its size is read per slice: the rate (and so the lease) may change mid-run.
        start = 0
        while start < len(records):
            size = pacer.slice_size if self.record_pacing == "slices" else len(records)
            size = min(size, len(records) - start)
            if self.record_pacing == "slices":
                size = await pacer.acquire_slice(size)
            else:
                await pacer.acquire(size)
            part = records[start : start + size]
            await self._send_retrying(part, metadata)
            start += len(part)

    async def _send_retrying(self, records: List[Any], metadata: Optional[Dict[str, Any]]) -> None:
        # A destination that writes record by record skips, on a retry, the records the
        # failed attempt already wrote (reflowfy.destinations.delivered).
        with one_send(self) as written:
            await retry_async(
                lambda: await_user_code(self.send(records, metadata)),
                self.retry_config,
                step=f"destination:{type(self).__name__}",
                defaults=destination_defaults,
                # A per-record API send retries each request itself.
                final=lambda e: isinstance(e, DestinationError) and e.retried_by is self,
            )
        # A destination that acknowledges nothing itself took them all, now that it returned.
        if records and not written and self.record_pacing != "none":
            await report_sent(self, records, metadata)

    async def _acknowledged(
        self, records: List[Any], positions: Sequence[int], metadata: Optional[Dict[str, Any]]
    ) -> None:
        """The records at ``positions`` are written: say so as soon as it is known.

        A retry of this send leaves them out, and whoever follows the job's sends (content
        dedup, the pacer's progress, ``on_record_sent``) is told, even if the send then fails.
        A destination that never calls this is taken to have written everything it was given
        when its ``send`` returns.
        """
        for position in positions:
            mark_written(self, position)
        if positions:
            await report_sent(self, [records[i] for i in positions], metadata)

    def __repr__(self) -> str:
        # Shown in logs and tracebacks: credentials (sasl_password, auth_token,
        # Authorization headers, URL passwords) are hidden.
        return f"{self.__class__.__name__}(config={redact_config(self.config)})"


Destinations = Union[
    BaseDestination,
    Type[BaseDestination],
    Type["PushPipeline[Any]"],
    Sequence[Union[BaseDestination, Type[BaseDestination], Type["PushPipeline[Any]"]]],
]
"""What ``define_destination`` returns: one destination, or a list sent every record.

A ``@destination(per_record=True)`` that takes no options may be the class itself
(``by_region``); a list may mix it with others: ``[by_region, pipeline_destination("x")]``.
A bare ``PushPipeline`` class stands for ``pipeline_destination`` of its name.
"""
