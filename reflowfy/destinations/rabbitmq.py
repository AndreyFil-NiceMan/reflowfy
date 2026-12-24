"""RabbitMQ destination connector using aio-pika (the ``rabbitmq`` extra)."""

import asyncio
import contextlib
import json
import re
import ssl
from typing import (
    Any,
    Awaitable,
    Callable,
    Dict,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Tuple,
    TypeVar,
    Union,
    cast,
)

import aio_pika
from aio_pika.abc import AbstractConnection, AbstractExchange
from aio_pika.exceptions import (
    AMQPException,
    ChannelClosed,
    ChannelNotFoundEntity,
    ChannelPreconditionFailed,
    DeliveryError,
    PublishError,
)
from aiormq.exceptions import ChannelAccessRefused, InvalidFrameError
from pamqp.constants import DOMAIN_REGEX
from pamqp.exceptions import AMQPInternalError
from yarl import URL

from reflowfy.core.exceptions import DestinationError, PermanentDestinationError
from reflowfy.core.health import log_unhealthy
from reflowfy.core.record_rate import observing_sends, report_sent
from reflowfy.core.record_templates import fill, has_placeholders
from reflowfy.core.secrets import mask_error_text
from reflowfy.destinations.base import BaseDestination, RetryConfig
from reflowfy.destinations.delivered import mark_written, still_to_send
from reflowfy.destinations.message_fields import (
    build_headers,
    check_headers,
    computed,
    json_value,
)
from reflowfy.observability.logging import get_logger

logger = get_logger(__name__)

RabbitMQHeaderValue = Union[str, int, float, bool, None]
"""A message header value. RabbitMQ keeps the type: ``x-delay`` must be an int."""

RabbitMQHeadersFn = Callable[[Any], Optional[Mapping[str, RabbitMQHeaderValue]]]
"""Per-record headers: called with each record, returns that message's headers."""

RabbitMQHeaders = Union[Mapping[str, str], RabbitMQHeadersFn]
"""What ``rabbitmq_destination(headers=...)`` takes: a static mapping or a function."""

RoutingKeyFn = Callable[[Any], str]
"""Per-record routing key: called with each record, returns that message's key."""

RoutingKey = Union[str, RoutingKeyFn]
"""What ``rabbitmq_destination(routing_key=...)`` takes: a ``{field}`` template or a function."""

_OWNER = "rabbitmq_destination"

T = TypeVar("T")

# Messages handed over before their confirms are awaited. Bounds what a failure leaves
# unconfirmed (and so sent twice by the retry); a round trip per 1000 messages costs nothing.
CONFIRM_WINDOW = 1000

# How long closing a channel or connection may take: a broker that blocks its publishers
# (out of memory or disk) does not answer the goodbye either.
CLOSE_TIMEOUT_SECONDS = 5.0

# AMQP's own limits: names and routing keys are short strings, integers 64-bit.
_MAX_SHORT_STRING = 255
_MAX_HEADER_NAME = 128
_MAX_EXCHANGE_NAME = 127
_INT64 = 2**63

# Refusals that sending the same message again cannot fix: the exchange does not exist,
# the user may not write to it, the message is over the broker's max_message_size.
_PERMANENT = (ChannelNotFoundEntity, ChannelAccessRefused, ChannelPreconditionFailed)


class _Outgoing(NamedTuple):
    message: aio_pika.Message
    routing_key: str


class RabbitMQDestination(BaseDestination):
    """
    RabbitMQ destination connector using aio-pika.

    Every record is one message, sent with publisher confirms: a job completes only
    once the broker has taken each of its messages.
    """

    # A record rate limit sends the job in slices of about a second's worth of records.
    record_pacing = "slices"
    reports_acks = True

    def __init__(
        self,
        url: str,
        queue: Optional[str] = None,
        exchange: Optional[str] = None,
        routing_key: Optional[RoutingKey] = None,
        username: Optional[str] = None,
        password: Optional[str] = None,
        value_field: Optional[str] = None,
        headers: Optional[RabbitMQHeaders] = None,
        persistent: bool = True,
        mandatory: bool = True,
        timeout: float = 30.0,
        ssl_context: Optional[ssl.SSLContext] = None,
        retry_config: Optional[RetryConfig] = None,
    ):
        """
        Initialize RabbitMQ destination.

        Args:
            url: Broker address, ``amqp://host:5672/vhost`` or ``amqps://`` for TLS.
                No path is the virtual host ``/``. It may hold the login.
            queue: Send to this queue, through the default exchange. May be a
                ``{field}`` template. Instead of ``exchange``.
            exchange: Send to this exchange, which must exist. ``""`` is the default
                exchange, where the routing key names the queue.
            routing_key: The routing key, per record: a ``{field}`` template
                (``"orders.{data.region}"``) or a function called with each record
                returning a str. Default: empty (what a fanout exchange needs).
            username: Login, over the one in ``url``. With ``password``.
            password: Password, over the one in ``url``. With ``username``.
            value_field: Name of a field on each record. When set and present on a
                record, only that field's value is the message body. Records missing
                the field, or non-dict records, are sent unchanged.
            headers: Headers of every message. Either a mapping of name to string
                value, where ``{field}`` placeholders are filled from each record, or a
                function called with each record that returns that message's headers
                (or None for none). They replace a metadata header of the same name.
            persistent: Ask the broker to write messages to disk, so that they
                survive its restart in a durable queue.
            mandatory: Fail the job when a message reaches no queue. False lets the
                broker drop it, for an exchange that may have no queue bound.
            timeout: Seconds to wait for a connection, and for the broker to confirm
                any message, before the attempt fails.
            ssl_context: TLS settings for ``amqps://``. Default: the system CAs.
            retry_config: Optional retry configuration
        """
        self._url = _checked_url(url, username, password)
        target, template, routing_fn = _check_target(queue, exchange, routing_key)
        headers_fn, static_headers = check_headers(headers, owner=_OWNER)
        _check_header_table(static_headers or {}, "headers=")
        if isinstance(cast(object, timeout), bool) or not timeout > 0:
            raise ValueError(f"{_OWNER}: timeout must be a number of seconds over 0")
        config: Dict[str, Any] = {
            "url": url,
            "username": username,
            "password": password,
            "queue": queue,
            "exchange": target,
            "value_field": value_field,
            "persistent": persistent,
            "mandatory": mandatory,
            "timeout": timeout,
        }
        # As in kafka_destination: only when set, and never a function (its repr is an
        # address). record_place says where a routing function sends a record.
        if static_headers is not None:
            config["headers"] = static_headers
        if routing_fn is None:
            config["routing_key"] = template
        super().__init__(config, retry_config)
        self._headers_fn = headers_fn
        self._routing_fn = routing_fn
        self._ssl_context = ssl_context
        self._connection: Optional[AbstractConnection] = None

    # ------------------------------------------------------------- the connection

    def _connection_key(self) -> str:
        """Same key, same connection: the broker, virtual host, login and TLS settings."""
        tls = id(self._ssl_context) if self._ssl_context is not None else None
        return "rabbitmq:" + json.dumps([str(self._url), tls])

    async def _connect(self) -> AbstractConnection:
        # Not connect_robust: it reconnects behind the pool's back, and a send that waits
        # for it cannot tell which of its messages were confirmed.
        # ``name`` is what the broker's management page lists the connection as.
        named = self._url if "name" in self._url.query else self._url.update_query(name="reflowfy")
        connection = aio_pika.Connection(named, ssl_context=self._ssl_context)
        timeout = float(self.config["timeout"])
        try:
            await _settled(connection.connect(timeout=timeout))
        except BaseException as e:
            await _close_connection(connection)
            if isinstance(e, asyncio.TimeoutError):
                problem = f"no answer in {timeout:g}s"
            elif isinstance(e, (InvalidFrameError, AMQPInternalError)):
                # How the client reports a virtual host the broker refuses, without the reason.
                problem = (
                    "it refused the connection: check that the virtual host in url exists and "
                    "that this user may use it"
                )
            elif isinstance(e, (AMQPException, OSError)):
                problem = f"{type(e).__name__}: {mask_error_text(str(e))}"
            else:
                raise
            raise DestinationError(
                "rabbitmq", f"Could not connect to {self._place()}: {problem}", e
            ) from e
        return connection

    async def _get_connection(self) -> AbstractConnection:
        """The connection: the pool's one for this broker and login, else this destination's."""
        pool = self._active_pool()
        if pool is None:
            if self._connection is None or not _is_open(self._connection):
                self._connection = await self._connect()
            return self._connection
        key = self._connection_key()
        connection = await self._pooled(pool, key, self._connect, _close_connection)
        if not _is_open(connection):  # the broker restarted while it was idle
            await pool.evict(key, connection)
            connection = await self._pooled(pool, key, self._connect, _close_connection)
        return connection

    async def _drop(self, connection: AbstractConnection) -> None:
        """A connection that stopped answering is replaced: the retry gets a fresh one."""
        if self._used_pool is not None:
            await self._used_pool.evict(self._connection_key(), connection)
        else:
            self._connection = None
            await _close_connection(connection)

    # ------------------------------------------------------------------- the send

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        """
        Send records to RabbitMQ, one message per record, in the records' order.

        Args:
            records: List of records to send
            metadata: Optional metadata; its string values become message headers

        Raises:
            DestinationError: If a message is not confirmed
            PermanentDestinationError: If the broker will never take it (no such
                exchange, no queue for its routing key, too large)
            ValueError: If a record cannot get its body, routing key or headers
                (nothing is sent)
        """
        total = len(records)
        if not total:
            return
        base = {k: v for k, v in (metadata or {}).items() if isinstance(v, str)}
        # In a thread: a large job takes seconds, and the loop must keep heartbeating.
        messages = await asyncio.to_thread(self._build_messages, records, base)
        connection = await self._get_connection()
        # On a retry, only the messages the failed attempt did not get confirmed.
        pending = still_to_send(self, total, _OWNER)
        timeout = float(self.config["timeout"])
        # A channel of its own: the broker closes the whole channel over one bad message.
        channel = connection.channel(on_return_raises=True)
        answering = True
        try:
            await _settled(asyncio.wait_for(channel.initialize(), timeout))
            exchange = (
                await channel.get_exchange(self.config["exchange"], ensure=False)
                if self.config["exchange"]
                else channel.default_exchange
            )
            for start in range(0, len(pending), CONFIRM_WINDOW):
                window = pending[start : start + CONFIRM_WINDOW]
                failed, stalled = await self._publish(exchange, messages, window, timeout)
                confirmed = [i for i in window if i not in failed]
                for index in confirmed:
                    mark_written(self, index)
                if confirmed and observing_sends():
                    await report_sent(self, [records[i] for i in confirmed], metadata)
                if stalled:
                    raise asyncio.TimeoutError()
                if failed:
                    # An OSError: its connection is gone.
                    if any(isinstance(e, OSError) for e in failed.values()):
                        answering = False
                        await self._drop(connection)
                    unsent = len(pending) - start - len(window)
                    raise self._failure(failed, len(failed) + unsent, total)
            logger.debug(
                "Sent %d messages to %s",
                len(pending),
                self._target(),
                extra={"event": "rabbitmq_batch_sent", "messages": len(pending)},
            )
        except asyncio.TimeoutError as e:
            answering = False  # not even a goodbye: the channel goes with the connection
            await self._drop(connection)
            raise DestinationError(
                "rabbitmq",
                f"{self._place()} confirmed no message in {timeout:g}s (it stops taking "
                "messages while it is short of memory or disk)",
                e,
            ) from e
        except DestinationError:
            raise
        except Exception as e:
            if isinstance(e, OSError):
                answering = False
                await self._drop(connection)
            raise DestinationError(
                "rabbitmq", f"Unexpected error: {type(e).__name__}: {mask_error_text(str(e))}", e
            ) from e
        finally:
            if answering:
                with contextlib.suppress(Exception):
                    await _settled(asyncio.wait_for(channel.close(), CLOSE_TIMEOUT_SECONDS))

    async def _publish(
        self,
        exchange: AbstractExchange,
        messages: List[_Outgoing],
        window: List[int],
        timeout: float,
    ) -> Tuple[Dict[int, BaseException], bool]:
        """Publish the messages of ``window``.

        Returns the error of each one not confirmed, and whether the broker stopped
        answering: ``timeout`` seconds passed with nothing confirmed.
        """
        mandatory = bool(self.config["mandatory"])
        # Tasks start in the order they are made and the channel writes one message at a
        # time, so the broker gets them in the records' order.
        tasks = [
            asyncio.ensure_future(
                exchange.publish(messages[i].message, messages[i].routing_key, mandatory=mandatory)
            )
            for i in window
        ]
        try:
            waiting = set(tasks)
            while waiting:
                done, waiting = await asyncio.wait(waiting, timeout=timeout)
                if not done:
                    break
        finally:
            for task in tasks:
                task.cancel()
            results = await asyncio.gather(*tasks, return_exceptions=True)
        failed = {
            i: _lost(r) if isinstance(r, asyncio.CancelledError) else r
            for i, r in zip(window, results)
            if isinstance(r, BaseException)
        }
        return failed, bool(waiting)

    def _failure(
        self, failed: Dict[int, BaseException], unconfirmed: int, total: int
    ) -> DestinationError:
        """The error to report for a window: the one a retry cannot fix, if there is one."""
        for index, error in failed.items():
            if isinstance(error, PublishError):
                return PermanentDestinationError(
                    "rabbitmq",
                    f"record {index + 1} of {total} reached no queue: {self._no_queue()}. "
                    "Create it, or pass mandatory=False to let the broker drop such messages",
                    error,
                )
        for error in failed.values():
            # The broker closed the channel over a message and does not say which one.
            if isinstance(error, _PERMANENT):
                return PermanentDestinationError(
                    "rabbitmq",
                    f"{self._place()} refused a message for {self._target()}: {error}",
                    error,
                )
        for index, error in failed.items():
            if isinstance(error, DeliveryError):
                return DestinationError(
                    "rabbitmq",
                    f"record {index + 1} of {total} was refused for {self._target()} "
                    "(a full queue, or the broker could not store it)",
                    error,
                )
        # The channel's own error says more than "channel closed" or a cancelled wait.
        cause = next(
            (e for e in failed.values() if isinstance(e, (AMQPException, OSError, ChannelClosed))),
            next(iter(failed.values())),
        )
        return DestinationError(
            "rabbitmq",
            f"{self._place()} did not confirm {unconfirmed} of {total} records: "
            f"{type(cause).__name__}: {mask_error_text(str(cause))}",
            cause if isinstance(cause, Exception) else None,
        )

    def _place(self) -> str:
        """The broker, for an error message: never the login."""
        return f"RabbitMQ at {self._url.host}:{self._url.port or _PORTS[self._url.scheme]}"

    def _target(self) -> str:
        exchange = self.config["exchange"]
        if exchange:
            return f"exchange '{exchange}'"
        queue = self.config.get("routing_key")
        return f"queue '{queue}'" if queue else "the default exchange"

    def _no_queue(self) -> str:
        if self.config["exchange"]:
            return f"none is bound to exchange '{self.config['exchange']}' for its routing key"
        queue = self.config.get("routing_key")
        if queue and not has_placeholders(queue):
            return f"queue '{queue}' does not exist"
        return "no queue has the name its routing key gives"

    # --------------------------------------------------------------- the messages

    def check_messages(self, records: List[Any]) -> None:
        self._build_messages(records, {})

    def _build_messages(self, records: List[Any], base: Dict[str, str]) -> List[_Outgoing]:
        """Every record's message and routing key, or the error the send fails with."""
        total = len(records)
        built = build_headers(
            records,
            self._headers_fn,
            self.config.get("headers"),
            owner=_OWNER,
            allowed=(str, int, float, bool),
        )
        mode = (
            aio_pika.DeliveryMode.PERSISTENT
            if self.config["persistent"]
            else aio_pika.DeliveryMode.NOT_PERSISTENT
        )
        messages: List[_Outgoing] = []
        for index, record in enumerate(records):
            own = built[index] if built is not None else {}
            headers = {**base, **own}
            _check_header_table(headers, f"record {index + 1} of {total}")
            body = json_value(
                record, self.config["value_field"], owner=_OWNER, index=index, total=total
            )
            message = aio_pika.Message(
                body,
                headers=headers,
                content_type="application/json",
                delivery_mode=mode,
            )
            messages.append(_Outgoing(message, self._routing_key(record, index, total)))
        return messages

    def _routing_key(self, record: Any, index: int, total: int) -> str:
        if self._routing_fn is not None:
            made = cast(
                object,
                computed(
                    self._routing_fn,
                    record,
                    owner=_OWNER,
                    what="routing_key",
                    index=index,
                    total=total,
                ),
            )
            if not isinstance(made, str):
                raise ValueError(
                    f"{_OWNER}: routing_key for record {index + 1} of {total} is "
                    f"{type(made).__name__}; it must be a str"
                )
            key = made
        else:
            key = fill(
                self.config["routing_key"],
                record,
                owner=_OWNER,
                what="routing_key",
                index=index,
                total=total,
                encode=_key_part,
            )
        _check_text(key, _MAX_SHORT_STRING, f"routing_key for record {index + 1} of {total}")
        return key

    # ------------------------------------------------------- what the worker asks

    def identity_config(self) -> Dict[str, Any]:
        """Where a record goes: the broker, virtual host and user, and the routing.

        The password and the URL's connection settings (``?heartbeat=``) are left out, so
        changing them does not turn records already written into new work.
        """
        place = {k: self.config[k] for k in ("exchange", "value_field")}
        place["routing_key"] = (
            self.config["routing_key"] if self._routing_fn is None else "(per record)"
        )
        place["url"] = str(self._url.with_password(None).with_query(None))
        return place

    def record_place(self, record: Any) -> Optional[str]:
        if self._routing_fn is None:
            return None
        try:
            return str(self._routing_fn(record))
        except Exception:  # the send says it, with the record's position
            return None

    def span_target(self) -> Dict[str, Any]:
        if self.config["exchange"]:
            return {"exchange": self.config["exchange"]}
        return {"queue": self.config.get("routing_key") or "(per record)"}

    def health_key(self) -> Optional[str]:
        """One check per broker and login per job."""
        return self._connection_key()

    async def health_check(self) -> bool:
        """
        Check that the broker takes this login.

        Pooled (a worker), a healthy result is reused for 30 s per :meth:`health_key`.
        """
        return await self._cached_health(self._probe)

    async def _probe(self) -> bool:
        try:
            await self._get_connection()
        except Exception as exc:
            return log_unhealthy(logger, "RabbitMQ destination", exc)
        return True

    async def close(self) -> None:
        """Close this destination's own connection; a pooled one is only released."""
        await self._release_pooled()
        connection, self._connection = self._connection, None
        if connection is not None:
            await _close_connection(connection)


_PORTS = {"amqp": 5672, "amqps": 5671}


def _is_open(connection: AbstractConnection) -> bool:
    # Not is_closed: that is only set by our own close(), not when the broker goes away.
    return connection.connected.is_set() and not connection.is_closed


async def _close_connection(connection: AbstractConnection) -> None:
    with contextlib.suppress(asyncio.TimeoutError, OSError):
        await _settled(asyncio.wait_for(connection.close(), CLOSE_TIMEOUT_SECONDS))


def _lost(cancelled: asyncio.CancelledError) -> ConnectionResetError:
    error = ConnectionResetError("the broker stopped answering")
    error.__cause__ = cancelled
    return error


async def _settled(work: Awaitable[T]) -> T:
    """The result of ``work``, where only a cancel of this task is a ``CancelledError``.

    The client cancels its own futures once the broker has missed its heartbeats: passed
    on as it is, that reads as this job being stopped, and nothing retries it.
    """
    [result] = await asyncio.gather(work, return_exceptions=True)
    if isinstance(result, asyncio.CancelledError):
        raise _lost(result)
    if isinstance(result, BaseException):
        raise result
    return result


def _checked_url(url: object, username: Optional[str], password: Optional[str]) -> URL:
    """``url`` with the login given beside it. No message quotes it: it can hold a password."""
    if not isinstance(url, str):
        raise TypeError(f"{_OWNER}: url must be a str, got {type(url).__name__}")
    try:
        parsed = URL(str(url))
        port_ok = parsed.port is None or parsed.port > 0
    except ValueError:
        parsed, port_ok = URL(), False
    # An unescaped '/' in a password ends the host there: "amqp://user:12/3@mq" is host "user".
    cut_login = re.search("//[^/?#]*[/?#].*@", url, re.DOTALL) is not None
    if parsed.scheme not in _PORTS or not parsed.host or not port_ok or cut_login:
        raise ValueError(
            f"{_OWNER}: url must look like amqp://host:5672/vhost, or amqps:// for TLS "
            "(a '/', '#', '?' or '@' in its password, vhost or query must be percent-encoded; "
            "username= and password= take them as they are)"
        )
    if (username is None) != (password is None):
        raise ValueError(f"{_OWNER}: username and password go together")
    if username is not None and password is not None:
        parsed = parsed.with_user(str(username)).with_password(str(password))
    return parsed


def _check_target(
    queue: object, exchange: object, routing_key: object
) -> Tuple[str, str, Optional[RoutingKeyFn]]:
    """(exchange, routing key template, routing key function) from what was given."""
    if queue is not None:
        if exchange is not None or routing_key is not None:
            raise ValueError(
                f"{_OWNER}: queue= sends straight to a queue; leave out exchange= and "
                "routing_key=, or use them without queue="
            )
        if not isinstance(queue, str) or not queue:
            raise ValueError(f"{_OWNER}: queue must be a non-empty str")
        exchange, routing_key = "", queue
    if not isinstance(exchange, str):
        raise ValueError(f"{_OWNER}: say where to send with queue= or exchange=")
    # The client's own rule, applied on every publish.
    if len(exchange) > _MAX_EXCHANGE_NAME or not DOMAIN_REGEX["exchange-name"].fullmatch(exchange):
        raise ValueError(
            f"{_OWNER}: exchange must be at most {_MAX_EXCHANGE_NAME} characters, of letters, "
            "digits, spaces and -_.:@#,/"
        )
    if exchange == "" and not routing_key:
        raise ValueError(
            f"{_OWNER}: the default exchange needs a routing_key, the name of the queue"
        )
    if callable(routing_key):
        return exchange, "", cast(RoutingKeyFn, routing_key)
    if routing_key is not None and not isinstance(routing_key, str):
        raise TypeError(
            f"{_OWNER}: routing_key must be a {{field}} template string or a function of "
            f"the record; got {type(routing_key).__name__}"
        )
    return exchange, routing_key or "", None


def _key_part(value: Any) -> str:
    if value is None:  # "orders.None" would go to a queue nobody reads, or to none
        raise ValueError("is null")
    return str(value)


def _check_text(text: str, most: Optional[int], what: str) -> None:
    """Refuse a text that AMQP cannot carry: the client would find out halfway the send."""
    try:
        size = len(text.encode("utf-8"))
    except UnicodeEncodeError:
        raise ValueError(f"{_OWNER}: {what} is not valid Unicode text") from None
    if most is not None and size > most:
        raise ValueError(f"{_OWNER}: {what} is over {most} bytes")


def _check_header_table(headers: Mapping[str, Any], where: str) -> None:
    for name, value in headers.items():
        _check_text(name, _MAX_HEADER_NAME, f"a header name on {where}")
        if isinstance(value, str):
            _check_text(value, None, f"header {name!r} on {where}")
        elif isinstance(value, int) and not -_INT64 <= value < _INT64:
            raise ValueError(f"{_OWNER}: header {name!r} on {where} does not fit in 64 bits")


def rabbitmq_destination(
    url: str,
    queue: Optional[str] = None,
    exchange: Optional[str] = None,
    routing_key: Optional[RoutingKey] = None,
    username: Optional[str] = None,
    password: Optional[str] = None,
    value_field: Optional[str] = None,
    headers: Optional[RabbitMQHeaders] = None,
    persistent: bool = True,
    mandatory: bool = True,
    timeout: float = 30.0,
    ssl_context: Optional[ssl.SSLContext] = None,
    retry_config: Optional[RetryConfig] = None,
) -> RabbitMQDestination:
    """
    Factory function for RabbitMQ destination.

    Needs ``aio-pika``: ``pip install 'reflowfy[rabbitmq]'`` (the base image has it).

    Example:
        >>> destination = rabbitmq_destination(
        ...     url="amqp://rabbitmq:5672/shop",
        ...     username="reflowfy",
        ...     password=secret("RABBITMQ_PASSWORD"),
        ...     queue="orders",
        ... )

        Through an exchange, routed per record:
        >>> destination = rabbitmq_destination(
        ...     url=secret("RABBITMQ_URL"),
        ...     exchange="orders",
        ...     routing_key="orders.{data.region}",
        ...     value_field="data",  # send record["data"] as the message body
        ...     headers={"tenant": "{tenant_id}"},
        ... )
    """
    return RabbitMQDestination(
        url=url,
        queue=queue,
        exchange=exchange,
        routing_key=routing_key,
        username=username,
        password=password,
        value_field=value_field,
        headers=headers,
        persistent=persistent,
        mandatory=mandatory,
        timeout=timeout,
        ssl_context=ssl_context,
        retry_config=retry_config,
    )
