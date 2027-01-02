# pyright: reportUnknownMemberType=false
# (clickhouse-connect: get_client takes an untyped **kwargs, which makes its type partly
# Unknown wherever it is named; everything else it ships is typed.)
"""The one way Reflowfy talks to ClickHouse.

:class:`HistoryClient` is what the sync, the schema and the CLI use; :func:`connect`
builds the real one over ``clickhouse-connect`` (the ``clickhouse`` extra), imported here
and only when a client is made, so an install without the extra never loads it. Unit
tests pass a fake with the same methods.
"""

from typing import TYPE_CHECKING, Any, Dict, List, Optional, Protocol, Sequence, Tuple
from urllib.parse import urlsplit

from reflowfy.analytics.settings import AnalyticsSettings

if TYPE_CHECKING:
    from clickhouse_connect.driver.client import Client
    from urllib3 import PoolManager

#: Sent with every insert of history rows. A batch resent after a crash carries the
#: token it was first sent with, and ClickHouse drops the second copy; the rollup's
#: materialized view must drop it too, or it counts the batch twice.
DEDUP_SETTINGS: Dict[str, Any] = {
    "insert_deduplicate": 1,
    "deduplicate_blocks_in_dependent_materialized_views": 1,
}


class HistoryClient(Protocol):
    def command(self, sql: str) -> None: ...

    def query_rows(self, sql: str, parameters: Dict[str, Any]) -> List[Tuple[Any, ...]]: ...

    def insert(
        self,
        table: str,
        rows: Sequence[Sequence[Any]],
        columns: Sequence[str],
        dedup_token: str,
    ) -> None: ...

    def reconnect(self) -> None:
        """The next statement goes over a new connection: behind a load balancer, maybe
        to another server."""
        ...

    def close(self) -> None: ...


class QueryClient(Protocol):
    """What the ``/analytics/*`` routes ask ClickHouse through (``queries.py``): one
    statement, its values as server-side parameters, rows by column name."""

    def query_named(self, sql: str, parameters: Dict[str, Any]) -> List[Dict[str, Any]]: ...

    def close(self) -> None: ...


class ClickHouseClient:
    """:class:`HistoryClient` over ``clickhouse-connect``'s HTTP client."""

    def __init__(self, client: "Client", pool: "Optional[PoolManager]" = None) -> None:
        self._client = client
        self._pool = pool  # the connections, when they are this client's own

    def command(self, sql: str) -> None:
        self._client.command(sql)

    def query_rows(self, sql: str, parameters: Dict[str, Any]) -> List[Tuple[Any, ...]]:
        return [tuple(row) for row in self._client.query(sql, parameters=parameters).result_rows]

    def query_named(self, sql: str, parameters: Dict[str, Any]) -> List[Dict[str, Any]]:
        result = self._client.query(sql, parameters=parameters)
        names = list(result.column_names)
        return [dict(zip(names, row)) for row in result.result_rows]

    def insert(
        self,
        table: str,
        rows: Sequence[Sequence[Any]],
        columns: Sequence[str],
        dedup_token: str,
    ) -> None:
        self._client.insert(
            table,
            rows,
            column_names=list(columns),
            settings={**DEDUP_SETTINGS, "insert_deduplication_token": dedup_token},
        )

    def reconnect(self) -> None:
        if self._pool is not None:
            self._pool.clear()

    def close(self) -> None:
        self._client.close()
        if self._pool is not None:
            _drop(self._pool)


CONNECT_TIMEOUT_SECONDS = 5


def connection_kwargs(settings: AnalyticsSettings) -> Dict[str, Any]:
    """``clickhouse_connect.get_client`` arguments for ``settings.url``."""
    parts = urlsplit(settings.url)  # checked when the settings were made
    secure = parts.scheme == "https"
    user, password = settings.user, settings.password
    kwargs: Dict[str, Any] = {
        "host": parts.hostname,
        "port": parts.port or (8443 if secure else 8123),
        "interface": parts.scheme,
        "secure": secure,
        "username": user,
        "password": password,
        # A ClickHouse that does not answer fails the call instead of hanging it: the
        # sync's insert must give up before its lease could pass to another manager.
        "connect_timeout": min(CONNECT_TIMEOUT_SECONDS, settings.request_timeout_seconds),
        "send_receive_timeout": settings.request_timeout_seconds,
    }
    if settings.ca_certs:
        kwargs["ca_cert"] = settings.ca_certs
    return kwargs


def connect(settings: AnalyticsSettings) -> HistoryClient:
    import clickhouse_connect

    kwargs = connection_kwargs(settings)
    pool = _own_pool(kwargs)
    try:
        return ClickHouseClient(clickhouse_connect.get_client(**kwargs, pool_mgr=pool), pool)
    except BaseException:  # it answered, and refused: nobody else would close the connection
        _drop(pool)
        raise


def _drop(pool: "PoolManager") -> None:
    """Close a pool's connections, and have clickhouse-connect forget it (it keeps every
    pool it made)."""
    from clickhouse_connect.driver import httputil

    pool.clear()
    httputil.all_managers.pop(pool, None)


def _own_pool(kwargs: Dict[str, Any]) -> "PoolManager":
    """Connections no other client uses (clickhouse-connect shares one pool between its
    clients), made as it makes them: the CA, and the proxy the environment names."""
    from clickhouse_connect.driver import httputil

    scheme, ca_cert = kwargs["interface"], kwargs.get("ca_cert")
    proxy = httputil.check_env_proxy(scheme, kwargs["host"], kwargs["port"])
    pool: "PoolManager" = (
        httputil.get_pool_manager(ca_cert=ca_cert, https_proxy=proxy)
        if scheme == "https"
        else httputil.get_pool_manager(ca_cert=ca_cert, http_proxy=proxy)
    )
    return pool


def reader_settings(settings: AnalyticsSettings) -> Dict[str, Any]:
    """The ClickHouse settings every query of the ``/analytics/*`` routes runs under:
    ``readonly=2`` (no writes, whoever the user is), its time and its rows bounded (a
    result past ``max_result_rows`` is refused, not cut)."""
    return {
        "readonly": 2,
        "max_execution_time": settings.query_timeout_seconds,
        "max_result_rows": settings.max_result_rows,
        "result_overflow_mode": "throw",
    }


def connect_reader(settings: AnalyticsSettings) -> QueryClient:
    """A client for the query routes: the query user (``AnalyticsSettings.reader``),
    every query bounded by :func:`reader_settings`."""
    import clickhouse_connect

    reader = settings.reader()
    return ClickHouseClient(
        clickhouse_connect.get_client(
            **connection_kwargs(reader), settings=reader_settings(settings)
        )
    )
