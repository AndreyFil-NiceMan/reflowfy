"""Destinations that keep a connection: where it comes from, and when it is replaced."""

from abc import abstractmethod
from typing import Any, Awaitable, Callable, ClassVar, Dict, Generic, Optional, Tuple, TypeVar

from reflowfy.core.retry import RetryConfig
from reflowfy.destinations.base import BaseDestination
from reflowfy.destinations.pool import ConnectionPool, loop_pool

C = TypeVar("C")

connection_guard: "Optional[Callable[[ConnectedDestination[Any]], None]]" = None
"""Called with a destination about to open a connection, and raises to refuse it. Set by
``reflowfy.testing`` while a session runs."""


class ConnectedDestination(BaseDestination, Generic[C]):
    """A destination whose sends share a connection (a producer, a client).

    A subclass says how to open, close and probe one, and which destinations may share it
    (:meth:`_connection_key`). It asks for it with :meth:`_connection` at each use, and hands
    one that failed to :meth:`_replace`. The connection comes from the job's pool, else the
    event loop's (``destinations/pool.py``), else from a pool of the destination's own, which
    :meth:`close` closes.
    """

    mocked_by_its_client: ClassVar[bool] = False
    """Whether ``reflowfy.testing`` answers or refuses the calls of this destination's client
    (httpx, urllib3, aiokafka, aiormq). Any other connection is refused in a replayed test."""

    def __init__(self, config: Dict[str, Any], retry_config: Optional[RetryConfig] = None):
        super().__init__(config, retry_config)
        # The pool this destination took a connection from, released by close().
        self._used_pool: Optional[ConnectionPool] = None
        self._own_pool: Optional[ConnectionPool] = None

    # ------------------------------------------------------------ what a subclass gives

    @abstractmethod
    def _connection_key(self) -> str:
        """Same key, same connection: everything it is opened with, credentials included."""

    @abstractmethod
    async def _open(self) -> C:
        """A new connection."""

    @staticmethod
    @abstractmethod
    async def _close_connection(connection: Any) -> None:
        """Close one that :meth:`_open` opened.

        Static: a pooled connection outlives the destination that opened it, whose config can
        hold a whole job's body.
        """

    @abstractmethod
    async def _probe(self) -> bool:
        """What :meth:`health_check` asks, uncached."""

    def _usable(self, connection: C) -> bool:
        """False for a pooled connection seen to be gone: another is opened in its place."""
        return True

    def unmocked(self) -> Tuple[str, str]:
        """For the test whose connection is refused: what it is, and what its author can do."""
        name = type(self).__name__
        return (
            f"a connection of {name}",
            f"{name} is not mocked: leave the destination as the capture, or pass "
            "allow_network=True to send to the real system.",
        )

    # ------------------------------------------------------------ the connection

    def _shared_pool(self) -> Optional[ConnectionPool]:
        """The job's pool, else the loop's. None outside any pool scope."""
        return self.connection_pool if self.connection_pool is not None else loop_pool()

    async def _connection(self) -> C:
        """The connection for these settings, opened if there is none; held until :meth:`close`."""
        pool = self._shared_pool()
        if pool is None:  # nothing else holds its connections: close() closes them
            if self._own_pool is None:
                self._own_pool = ConnectionPool(name="own")
            pool = self._own_pool
        self._used_pool = pool
        key = self._connection_key()
        connection: C = await pool.get(key, self._guarded_open, self._close_connection, holder=self)
        if not self._usable(connection):
            await pool.evict(key, connection)
            connection = await pool.get(
                key, self._guarded_open, self._close_connection, holder=self
            )
        return connection

    async def _guarded_open(self) -> C:
        if connection_guard is not None:
            connection_guard(self)
        return await self._open()

    async def _replace(self, connection: C) -> None:
        """``connection`` failed: the next use opens a fresh one, and the next health check
        probes again."""
        self._forget_health()
        if self._used_pool is not None:
            await self._used_pool.evict(self._connection_key(), connection)
        if self._own_pool is not None:  # nobody else uses it: closed now, not at close()
            await self._own_pool.release(self)

    def _forget_health(self) -> None:
        """A call failed: do not go by the last healthy answer."""
        if self._used_pool is not None:
            self._used_pool.forget_health(self.health_key())

    # ------------------------------------------------------------ destination API

    def health_key(self) -> Optional[str]:
        """One check per connection. Longer where the check asks about more (a queue)."""
        return self._connection_key()

    async def health_check(self) -> bool:
        """:meth:`_probe`. Pooled (a worker), a healthy result is reused for 30 s per
        :meth:`health_key`."""
        return await self._cached_health(self._probe)

    async def _cached_health(self, probe: Callable[[], Awaitable[bool]]) -> bool:
        """``probe()``, reused for ``HEALTH_CACHE_SECONDS`` per ``health_key()`` when pooled."""
        pool = self._shared_pool()
        key = self.health_key()
        if pool is None or key is None:
            return await probe()
        return await pool.cached_health(key, probe)

    async def close(self) -> None:
        """Release the connection; close it when it is this destination's own."""
        pool, self._used_pool = self._used_pool, None
        if pool is not None:
            await pool.release(self)
        own, self._own_pool = self._own_pool, None
        if own is not None:
            await own.close()
