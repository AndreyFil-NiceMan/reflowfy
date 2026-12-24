"""IBM MQ destination connector (the MQ client library through ``ibmmq``).

``ibmmq`` is IBM's Python package over its C client, which is a separate download
(IBM MQ redistributable client) and is not part of reflowfy. Both load on the first
connection, not on import: a pipeline can be validated, unit-tested and dry-run on a
machine without them.
"""

import asyncio
import concurrent.futures
import contextlib
import importlib
import json
import os
import queue
import re
import tempfile
import threading
from typing import (
    Any,
    Callable,
    Dict,
    Generator,
    Iterator,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Sequence,
    TypeVar,
    Union,
    cast,
)

from opentelemetry import trace

from reflowfy.core.async_utils import run_in_thread
from reflowfy.core.exceptions import DestinationError, PermanentDestinationError
from reflowfy.core.health import log_unhealthy
from reflowfy.core.record_rate import observing_sends, report_sent
from reflowfy.core.record_templates import fill
from reflowfy.destinations.base import BaseDestination, RetryConfig
from reflowfy.destinations.delivered import mark_written, still_to_send
from reflowfy.destinations.message_fields import computed, json_value
from reflowfy.observability.logging import get_logger

logger = get_logger(__name__)

T = TypeVar("T")

PropertiesFn = Callable[[Any], Optional[Mapping[str, Optional[str]]]]
"""Per-record properties: called with each record, returns that message's properties."""

MQProperties = Union[Mapping[str, str], PropertiesFn]
"""What ``ibm_mq_destination(properties=...)`` takes: a static mapping or a function."""

UNIT_MESSAGES = 500
"""Messages committed together. A queue manager refuses more than its MAXUMSGS (10 000)."""

UNIT_BYTES = 16 * 1024 * 1024
"""A unit of work ends here too: it is held in the queue manager's log until it commits."""

CONNECT_TIMEOUT_SECONDS = 30.0
"""How long a connection may take per server, for one that accepts it and never answers."""

CLOSE_TIMEOUT_SECONDS = 3.0
"""How long closing waits for a connection that is still busy; it is closed later then."""

_TCP_TIMEOUT_SECONDS = "10"
_MAX_MESSAGE_LENGTH = 100 * 1024 * 1024  # MQ's own maximum; the queue and channel set theirs

# MQRC reason codes that sending again cannot fix.
_PERMANENT_REASONS = frozenset(
    {
        2010,  # DATA_LENGTH_ERROR: over the channel's MAXMSGL
        2030,  # MSG_TOO_BIG_FOR_Q
        2031,  # MSG_TOO_BIG_FOR_Q_MGR
        2035,  # NOT_AUTHORIZED
        2058,  # Q_MGR_NAME_ERROR
        2082,  # UNKNOWN_ALIAS_BASE_Q
        2085,  # UNKNOWN_OBJECT_NAME
        2087,  # UNKNOWN_REMOTE_Q_MGR
        2218,  # MSG_TOO_BIG_FOR_CHANNEL
        2381,  # KEY_REPOSITORY_ERROR
        2400,  # UNSUPPORTED_CIPHER_SUITE
        2442,  # PROPERTY_NAME_ERROR
        2540,  # UNKNOWN_CHANNEL_NAME
    }
)
_TOO_BIG = frozenset({2010, 2030, 2031, 2218})

_QUEUE_NAME = re.compile(r"[A-Za-z0-9._/%]{1,48}")
_CHANNEL_NAME = re.compile(r"[A-Za-z0-9._/%]{1,20}")
# The longest each may be: the client cuts what is over it and says nothing.
_LONGEST = {
    "queue_manager": 48,
    "conn_name": 264,
    "cipher_spec": 32,
    "key_repository": 256,
    "certificate_label": 64,
}
_CONN_NAME = re.compile(r"[^\s(),]+(?:\(\d{1,5}\))?")


class _Message(NamedTuple):
    body: bytes
    properties: Dict[str, str]


def _load_client() -> Any:
    """The ``ibmmq`` module, with the environment its C client needs."""
    # How long a TCP connect may take: the operating system's two minutes otherwise.
    os.environ.setdefault("MQTCPTIMEOUT", _TCP_TIMEOUT_SECONDS)
    # How long it waits for an answer while connecting: for ever otherwise. Once connected,
    # the channel's heartbeat interval decides.
    os.environ.setdefault("MQRCVBLKTO", _TCP_TIMEOUT_SECONDS)
    # The client keeps its error log under $HOME/IBM/MQ and refuses to connect
    # (CONNECTION_BROKEN) where it cannot write, as under OpenShift's random user.
    if "MQ_OVERRIDE_DATA_PATH" not in os.environ and not os.access(
        os.path.expanduser("~"), os.W_OK
    ):
        os.environ["MQ_OVERRIDE_DATA_PATH"] = tempfile.mkdtemp(prefix="reflowfy-mq-")
    try:
        return importlib.import_module("ibmmq")
    except ImportError as e:
        raise PermanentDestinationError(
            "ibm_mq",
            f"the IBM MQ client cannot be loaded ({e}). It needs the Python package "
            "(pip install 'reflowfy[ibmmq]') and IBM's MQ redistributable client, with its "
            "lib64 folder in LD_LIBRARY_PATH",
            e,
        ) from e


class _Stopped(Exception):
    """The send was cancelled before its unit of work was committed."""


class _Connection:
    """One connection to a queue manager, and the thread that makes its calls.

    A unit of work belongs to the connection, so its calls run one after another. They run
    on a thread of its own, not in asyncio's shared pool: a queue manager that stops
    answering holds a call for minutes, and a few of those would leave no thread for the
    other jobs. A daemon, so such a call does not hold the process's exit either.
    """

    def __init__(self) -> None:
        self.reused = False  # a call has succeeded on it: what fails now may be its age
        self._mq: Any = None
        self._manager: Any = None
        self._calls: "queue.SimpleQueue[Optional[Callable[[], None]]]" = queue.SimpleQueue()
        threading.Thread(target=self._work, name="reflowfy-ibm-mq", daemon=True).start()

    def _work(self) -> None:
        while (call := self._calls.get()) is not None:
            call()
            del call  # and the messages it wrote: the next one may be minutes away

    def _submit(self, fn: Callable[..., T], *args: Any) -> "concurrent.futures.Future[T]":
        future: "concurrent.futures.Future[T]" = concurrent.futures.Future()

        def call() -> None:
            if not future.set_running_or_notify_cancel():
                return  # its job stopped while it waited for its turn
            try:
                future.set_result(fn(*args))
            except BaseException as e:
                future.set_exception(e)

        self._calls.put(call)
        return future

    async def run(self, fn: Callable[..., T], *args: Any) -> T:
        """``fn(*args)`` on the connection's thread, after the calls before it."""
        result = await asyncio.wrap_future(self._submit(fn, *args))
        self.reused = True
        return result

    async def close(self) -> None:
        """Disconnect once the calls before it are done, waiting for it only so long."""
        await asyncio.wait([asyncio.wrap_future(self.abandon())], timeout=CLOSE_TIMEOUT_SECONDS)

    def abandon(self) -> "concurrent.futures.Future[None]":
        """Disconnect and end the thread once the calls before that are done."""
        done = self._submit(self._disconnect)
        self._calls.put(None)
        return done

    # What follows runs on the connection's thread.

    def connect(self, settings: Mapping[str, Any]) -> None:
        self._mq = mq = _load_client()
        c, cx = mq.CMQC, mq.CMQXC
        channel = mq.CD()
        channel.ChannelType = cx.MQCHT_CLNTCONN
        channel.TransportType = cx.MQXPT_TCP
        channel.ChannelName = settings["channel"].encode()
        channel.ConnectionName = settings["conn_name"].encode()
        channel.MaxMsgLength = _MAX_MESSAGE_LENGTH
        options = mq.CNO()
        # No reconnecting inside the client: a send that fails is retried here, on a new
        # connection, with the records that were not committed.
        options.Options = (
            c.MQCNO_CLIENT_BINDING | c.MQCNO_HANDLE_SHARE_BLOCK | c.MQCNO_RECONNECT_DISABLED
        )
        arguments: Dict[str, Any] = {"cd": channel, "cno": options}
        if settings["username"]:
            arguments["user"] = str(settings["username"])
            arguments["password"] = str(settings["password"])
        if settings["cipher_spec"]:
            channel.SSLCipherSpec = settings["cipher_spec"].encode()
            tls = mq.SCO()
            tls.KeyRepository = settings["key_repository"].encode()
            if settings["key_repository_password"]:
                tls.KeyRepoPassword = str(settings["key_repository_password"])
            if settings["certificate_label"]:
                tls.CertificateLabel = settings["certificate_label"].encode()
            arguments["sco"] = tls
        manager = mq.QueueManager(None)
        manager.connect_with_options(settings["queue_manager"], **arguments)
        self._manager = manager

    def _disconnect(self) -> None:
        if self._manager is not None:
            with contextlib.suppress(self._mq.Error):  # already broken: nothing to close
                self._manager.disconnect()

    @contextlib.contextmanager
    def _opened(self, name: str) -> Generator[Any, None, None]:
        """The queue, open for output. Not kept open: a connection may hold only so many."""
        c = self._mq.CMQC
        handle = self._mq.Queue(self._manager, name, c.MQOO_OUTPUT | c.MQOO_FAIL_IF_QUIESCING)
        try:
            yield handle
        finally:
            with contextlib.suppress(self._mq.Error):
                handle.close()

    def check(self, queue_name: str) -> None:
        """Open the queue for output now: the connection lives, the queue exists, the user may."""
        with self._opened(queue_name):
            pass

    def put(
        self,
        queue_name: str,
        messages: Sequence[_Message],
        persistent: bool,
        stopped: threading.Event,
    ) -> None:
        """Write ``messages`` as one unit of work: all of them, or none (as once ``stopped``)."""
        c = self._mq.CMQC
        # ibmmq adds the current span to every message as a property of its own, which older
        # applications read as an RFH2 header in the message: it gets no span to add.
        with trace.use_span(trace.INVALID_SPAN), self._opened(queue_name) as handle:
            try:
                for message in messages:
                    self._put_one(handle, message, persistent)
                # Puts are answered asynchronously (a round trip each otherwise): this
                # asks how they went.
                outcome = self._manager.stat(c.MQSTAT_TYPE_ASYNC_ERROR)
                if outcome.CompCode == c.MQCC_FAILED:
                    raise self._mq.MQMIError(outcome.CompCode, outcome.Reason)
                if stopped.is_set():
                    raise _Stopped  # nobody would know these were written: sent again later
                self._manager.commit()
            except BaseException:
                # Whatever happened: disconnecting would commit what was put so far.
                with contextlib.suppress(self._mq.Error):
                    self._manager.backout()
                raise

    def _put_one(self, handle: Any, message: _Message, persistent: bool) -> None:
        mq, c = self._mq, self._mq.CMQC
        descriptor = mq.MD()
        descriptor.Format = c.MQFMT_STRING
        descriptor.CodedCharSetId = 1208  # UTF-8
        descriptor.Persistence = c.MQPER_PERSISTENT if persistent else c.MQPER_NOT_PERSISTENT
        options = mq.PMO()
        options.Options = (
            c.MQPMO_SYNCPOINT
            | c.MQPMO_NEW_MSG_ID
            | c.MQPMO_ASYNC_RESPONSE
            | c.MQPMO_FAIL_IF_QUIESCING
        )
        if not message.properties:
            handle.put(message.body, descriptor, options)
            return
        properties = mq.MessageHandle(self._manager)
        text = mq.SMPO()
        text.ValueCCSID = 1208  # else read as the process's locale: "é" arrived as "Ã©"
        try:
            for name, value in message.properties.items():
                properties.properties.set(name, value, smpo=text)
            options.Version = c.MQPMO_VERSION_3
            options.OriginalMsgHandle = properties.msg_handle
            handle.put(message.body, descriptor, options)
        finally:
            with contextlib.suppress(mq.Error):
                properties.dlt()


def _failure(doing: str, error: Exception) -> DestinationError:
    """``error`` of the MQ client as a destination error: permanent when a retry cannot help."""
    if isinstance(error, DestinationError):
        return error
    reason = getattr(error, "reason", None)
    if not isinstance(reason, int):  # not the client's own error
        return DestinationError("ibm_mq", f"{doing}: {type(error).__name__}: {error}", error)
    name = str(cast(Any, error).error_as_string()).rpartition(" ")[2]
    kind = PermanentDestinationError if reason in _PERMANENT_REASONS else DestinationError
    return kind("ibm_mq", f"{doing}: {name} ({reason})", error)


class IBMMQDestination(BaseDestination):
    """
    IBM MQ destination connector: one message per record, on one queue.

    Supports:
    - User and password, TLS
    - Units of work: a group of messages is written whole or not at all
    - Persistent messages (the default)
    - Message properties, per record
    """

    # A record rate limit sends the job in slices of about a second's worth of records.
    record_pacing = "slices"
    reports_acks = True

    def __init__(
        self,
        queue_manager: str,
        conn_name: Union[str, List[str]],
        channel: str,
        queue: str,
        username: Optional[str] = None,
        password: Optional[str] = None,
        cipher_spec: Optional[str] = None,
        key_repository: Optional[str] = None,
        key_repository_password: Optional[str] = None,
        certificate_label: Optional[str] = None,
        value_field: Optional[str] = None,
        properties: Optional[MQProperties] = None,
        persistent: bool = True,
        retry_config: Optional[RetryConfig] = None,
    ):
        """
        Initialize IBM MQ destination.

        Args:
            queue_manager: Queue manager name (``"*GROUP"`` and ``""`` as MQ reads them)
            conn_name: ``"host(port)"``, or several (a list, or comma-separated): the
                first that answers is used
            channel: Server-connection channel (SVRCONN)
            queue: Target queue
            username: User ID, with ``password``
            password: Its password
            cipher_spec: TLS CipherSpec of the channel (e.g. ``"ANY_TLS12_OR_HIGHER"``);
                needs ``key_repository``
            key_repository: Path of the key repository (``.p12`` or ``.kdb``) that trusts
                the queue manager's certificate
            key_repository_password: Its password
            certificate_label: Label of the client certificate to present (mutual TLS)
            value_field: Name of a field on each record. When set and present on a
                record, only that field's value is sent as the message (instead of the
                whole record). Records missing the field, or non-dict records, are sent
                unchanged.
            properties: Message properties. Either a mapping of name to string, where
                ``{field}`` placeholders are filled from each record
                (``{"tenant": "{tenant_id}"}``), or a function called with each record
                that returns that message's properties as a mapping of name to str (a None
                value leaves that one out; None: no properties). A record missing a
                placeholder field, or a function that raises, fails the job before
                anything is sent.
            persistent: Messages survive a restart of the queue manager
            retry_config: Optional retry configuration
        """
        settings: Dict[str, object] = {
            "queue_manager": queue_manager,
            "conn_name": _conn_names(conn_name),
            "channel": channel,
            "queue": queue,
            "username": username,
            "password": password,
            "cipher_spec": cipher_spec,
            "key_repository": key_repository,
            "key_repository_password": key_repository_password,
            "certificate_label": certificate_label,
        }
        for name, value in settings.items():
            required = name in ("queue_manager", "channel", "queue")
            if not isinstance(value, str) and (required or value is not None):
                raise ValueError(
                    f"ibm_mq_destination: {name} must be str, got {type(value).__name__}"
                )
            if not isinstance(value, str):
                continue
            if not value.isascii() or "\x00" in value:  # the client takes no other text
                raise ValueError(
                    f"ibm_mq_destination: {name} has a character that is not ASCII, or a NUL"
                )
            if len(value) > _LONGEST.get(name, len(value)):
                raise ValueError(
                    f"ibm_mq_destination: {name} has {len(value)} characters; "
                    f"MQ takes at most {_LONGEST[name]}"
                )
        for what, given, valid in (
            ("queue", queue, _QUEUE_NAME),
            ("channel", channel, _CHANNEL_NAME),
        ):
            if not valid.fullmatch(given):
                raise ValueError(
                    f"ibm_mq_destination: {what} {given!r} is not a valid {what} name "
                    f"({valid.pattern})"
                )
        if bool(username) != bool(password):
            raise ValueError("ibm_mq_destination: give username and password together")
        if bool(cipher_spec) != bool(key_repository):
            raise ValueError("ibm_mq_destination: give cipher_spec and key_repository together")
        properties_fn: Optional[PropertiesFn] = None
        config: Dict[str, Any] = {
            **settings,
            "value_field": value_field,
            "persistent": persistent,
        }
        if callable(properties):
            # Not config: its repr is an address.
            properties_fn = properties
        elif properties is not None:
            config["properties"] = _checked_properties(properties, "")
        super().__init__(config, retry_config)
        self._properties_fn = properties_fn
        self._connection: Optional[_Connection] = None

    # ------------------------------------------------------------ connection

    def _connection_key(self) -> str:
        """Same key, same connection: everything but the queue and what a message holds."""
        settings = {
            k: v
            for k, v in self.config.items()
            if k not in ("queue", "value_field", "properties", "persistent")
        }
        return "ibm_mq:" + json.dumps(settings, sort_keys=True)

    async def _connect(self) -> _Connection:
        doing = f"Could not connect to queue manager '{self.config['queue_manager']}'"
        # The client tries its servers one after another.
        limit = CONNECT_TIMEOUT_SECONDS * len(self.config["conn_name"].split(","))
        connection = _Connection()
        try:
            await asyncio.wait_for(connection.run(connection.connect, self.config), limit)
        except BaseException as e:
            connection.abandon()
            if isinstance(e, asyncio.TimeoutError):
                raise DestinationError("ibm_mq", f"{doing}: no answer within {limit:g}s", e) from e
            if not isinstance(e, Exception):
                raise
            raise _failure(doing, e) from e
        connection.reused = False
        return connection

    async def _get_connection(self) -> _Connection:
        """The pool's connection for these settings, else this destination's own."""
        pool = self._active_pool()
        if pool is not None:
            return await self._pooled(
                pool, self._connection_key(), self._connect, _Connection.close
            )
        if self._connection is None:
            self._connection = await self._connect()
        return self._connection

    async def _drop(self, connection: _Connection) -> None:
        """A connection that failed is replaced: the next use gets a fresh one."""
        if self._used_pool is not None:
            self._used_pool.forget_health(self.health_key())
            await self._used_pool.evict(self._connection_key(), connection)
        else:
            self._connection = None
            await connection.close()

    # ------------------------------------------------------------ messages

    def check_messages(self, records: List[Any]) -> None:
        self._build_messages(records)

    def _build_messages(self, records: List[Any]) -> List[_Message]:
        """Every record's message, or the error the send fails with."""
        total = len(records)
        value_field = self.config["value_field"]
        messages: List[_Message] = []
        for index, record in enumerate(records):
            body = json_value(
                record, value_field, owner="ibm_mq_destination", index=index, total=total
            )
            message = _Message(body, self._properties_of(record, index, total))
            for name, text in message.properties.items():
                try:
                    text.encode("utf-8")
                except UnicodeEncodeError as e:
                    raise ValueError(
                        f"ibm_mq_destination: property {name!r} on record {index + 1} of "
                        f"{total} is not valid Unicode text"
                    ) from e
                if "\x00" in text:
                    raise ValueError(
                        f"ibm_mq_destination: property {name!r} on record {index + 1} of "
                        f"{total} has a NUL character, where MQ would cut it off"
                    )
            messages.append(message)
        return messages

    def _properties_of(self, record: Any, index: int, total: int) -> Dict[str, str]:
        if self._properties_fn is None:
            static: Dict[str, str] = self.config.get("properties") or {}
            return {
                name: fill(
                    template,
                    record,
                    owner="ibm_mq_destination",
                    what=f"property {name!r}",
                    index=index,
                    total=total,
                )
                for name, template in static.items()
            }
        produced = computed(
            self._properties_fn,
            record,
            owner="ibm_mq_destination",
            what="properties",
            index=index,
            total=total,
        )
        if isinstance(produced, Mapping):
            produced = {name: value for name, value in produced.items() if value is not None}
        return _checked_properties(
            {} if produced is None else produced, f" on record {index + 1} of {total}"
        )

    # ------------------------------------------------------------ send

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        """
        Send records to the queue, one message per record, in order.

        They are committed in units of work of at most ``UNIT_MESSAGES``: a unit that
        fails leaves nothing on the queue, and a retry sends from that unit on. Only a
        connection lost, or a job stopped, at the moment of the commit can write a unit twice
        (nobody learns that it was done).

        Args:
            records: List of records to send
            metadata: Not sent: a property the caller did not ask for adds an RFH2 header
                that older applications read as part of the message

        Raises:
            DestinationError: If a unit fails (naming its records' positions)
            ValueError: If a record cannot be made a message (nothing is sent)
        """
        total = len(records)
        if not total:
            return
        # Built for every record before the first put, in a thread: a large job takes seconds.
        messages = await run_in_thread(self._build_messages, records)
        queue_name = self.config["queue"]
        pending = still_to_send(self, total, "ibm_mq_destination")
        units = 0
        for unit in _units(pending, messages):
            connection = await self._get_connection()
            stopped = threading.Event()
            try:
                await connection.run(
                    connection.put,
                    queue_name,
                    [messages[i] for i in unit],
                    self.config["persistent"],
                    stopped,
                )
            except asyncio.CancelledError:
                stopped.set()
                # It may be the reason for the stop (JOB_TIMEOUT_SECONDS): not for the next job.
                await self._drop(connection)
                raise
            except Exception as e:
                await self._drop(connection)
                which = f"record {unit[0] + 1}"
                if len(unit) > 1:
                    which = f"records {unit[0] + 1}-{unit[-1] + 1}"
                doing = f"Failed to send to queue '{queue_name}': {which} of {total} not written"
                if len(unit) > 1 and getattr(e, "reason", None) in _TOO_BIG:
                    largest = max(unit, key=lambda i: len(messages[i].body))
                    doing += (
                        f" (the largest is record {largest + 1}, "
                        f"{len(messages[largest].body)} bytes)"
                    )
                raise _failure(doing, e) from e
            units += 1
            for index in unit:
                mark_written(self, index)
            if observing_sends():
                await report_sent(self, [records[i] for i in unit], metadata)
        logger.debug(
            "Sent %d messages to %s in %d units of work",
            len(pending),
            queue_name,
            units,
            extra={"event": "ibm_mq_sent", "messages": len(pending), "units": units},
        )

    # ------------------------------------------------------------ identity, health, close

    def identity_config(self) -> Dict[str, Any]:
        """Where a record goes. Not how (channel, TLS, properties, persistence): changing
        those does not turn records already written into new work."""
        place = ("queue_manager", "conn_name", "queue", "username", "value_field")
        return {k: self.config[k] for k in place}

    def span_target(self) -> Dict[str, Any]:
        return {"queue": self.config["queue"], "queue_manager": self.config["queue_manager"]}

    def health_key(self) -> Optional[str]:
        """One check per queue: each has its own permission."""
        return f"{self._connection_key()}|{self.config['queue']}"

    async def health_check(self) -> bool:
        """
        Check that the queue manager answers and the queue can be opened for output.

        Pooled (a worker), a healthy result is reused for 30 s per :meth:`health_key`.
        """
        return await self._cached_health(self._probe)

    async def _probe(self) -> bool:
        try:
            while not await self._queue_opens():
                pass
        except DestinationError as exc:
            return log_unhealthy(logger, "IBM MQ destination", exc)
        return True

    async def _queue_opens(self) -> bool:
        """Open the queue; False when only an earlier connection was dead (ask again)."""
        queue_name = self.config["queue"]
        connection = await self._get_connection()
        reused = connection.reused
        try:
            await connection.run(connection.check, queue_name)
        except asyncio.CancelledError:
            await self._drop(connection)
            raise
        except Exception as e:
            await self._drop(connection)
            failure = _failure(f"Could not open queue '{queue_name}'", e)
            # A connection the queue manager has closed since (a restart) says nothing
            # about it now.
            if reused and not isinstance(failure, PermanentDestinationError):
                return False
            raise failure from e
        return True

    async def close(self) -> None:
        """Close this destination's own connection; a pooled one is only released."""
        await self._release_pooled()
        connection, self._connection = self._connection, None
        if connection is not None:
            await connection.close()


def _units(pending: Sequence[int], messages: Sequence[_Message]) -> Iterator[List[int]]:
    """``pending`` cut into units of work, by count and by size."""
    unit: List[int] = []
    size = 0
    for index in pending:
        length = len(messages[index].body)
        if unit and (len(unit) >= UNIT_MESSAGES or size + length > UNIT_BYTES):
            yield unit
            unit, size = [], 0
        unit.append(index)
        size += length
    if unit:
        yield unit


def _conn_names(conn_name: Union[str, List[str]]) -> str:
    """MQ's own form, ``"host1(1414),host2(1414)"``, checked."""
    names = conn_name.split(",") if isinstance(conn_name, str) else conn_name
    if not isinstance(cast(object, names), (list, tuple)) or not all(
        isinstance(cast(object, name), str) for name in names
    ):
        raise ValueError("ibm_mq_destination: conn_name must be a str or a list of str")
    names = [name.strip() for name in names]
    for name in names:
        if not _CONN_NAME.fullmatch(name) or re.fullmatch(r"[^:]+:\d+", name):
            raise ValueError(
                f"ibm_mq_destination: conn_name {name!r} is not 'host(port)', "
                "e.g. 'mq.example.com(1414)'"
            )
    if not names:
        raise ValueError("ibm_mq_destination: conn_name is empty")
    return ",".join(names)


def _checked_properties(properties: object, where: str) -> Dict[str, str]:
    """``properties`` as a dict, refusing what cannot be one: here the error can say which."""
    if not isinstance(properties, Mapping):
        raise ValueError(
            f"ibm_mq_destination: properties{where} must be a mapping of name to str, "
            f"got {type(properties).__name__}"
        )
    checked: Dict[str, str] = {}
    for name, value in cast(Mapping[Any, Any], properties).items():
        if (
            not isinstance(name, str)
            or not name.isascii()
            or not all(part.isidentifier() for part in name.split("."))
        ):
            raise ValueError(
                f"ibm_mq_destination: property name {name!r}{where} is not one MQ takes "
                "(letters, digits and '_', not starting with a digit)"
            )
        if not isinstance(value, str):
            raise ValueError(
                f"ibm_mq_destination: property {name!r}{where} is {type(value).__name__}; "
                "property values must be str"
            )
        checked[name] = value
    return checked


def ibm_mq_destination(
    queue_manager: str,
    conn_name: Union[str, List[str]],
    channel: str,
    queue: str,
    username: Optional[str] = None,
    password: Optional[str] = None,
    cipher_spec: Optional[str] = None,
    key_repository: Optional[str] = None,
    key_repository_password: Optional[str] = None,
    certificate_label: Optional[str] = None,
    value_field: Optional[str] = None,
    properties: Optional[MQProperties] = None,
    persistent: bool = True,
    retry_config: Optional[RetryConfig] = None,
) -> IBMMQDestination:
    """
    Factory function for IBM MQ destination.

    Needs ``reflowfy[ibmmq]`` and IBM's MQ redistributable client where it sends.

    Example:
        >>> destination = ibm_mq_destination(
        ...     queue_manager="QM1",
        ...     conn_name="mq.example.com(1414)",
        ...     channel="APP.SVRCONN",
        ...     queue="ORDERS.IN",
        ...     username="app",
        ...     password=secret("MQ_PASSWORD"),
        ...     value_field="data",  # send record["data"] as the message
        ...     properties={"tenant": "{tenant_id}"},  # per record
        ... )
    """
    return IBMMQDestination(
        queue_manager=queue_manager,
        conn_name=conn_name,
        channel=channel,
        queue=queue,
        username=username,
        password=password,
        cipher_spec=cipher_spec,
        key_repository=key_repository,
        key_repository_password=key_repository_password,
        certificate_label=certificate_label,
        value_field=value_field,
        properties=properties,
        persistent=persistent,
        retry_config=retry_config,
    )
