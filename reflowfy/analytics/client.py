# pyright: reportUnknownMemberType=false
# (clickhouse-connect: get_client takes an untyped **kwargs, which makes its type partly
# Unknown wherever it is named; everything else it ships is typed.)
"""The one way Reflowfy talks to ClickHouse.

:class:`HistoryClient` is what the sync, the schema and the CLI use; :func:`connect`
builds the real one over ``clickhouse-connect`` (the ``clickhouse`` extra), imported here
and only when a client is made, so an install without the extra never loads it. Unit
tests pass a fake with the same three methods.
"""

from typing import TYPE_CHECKING, Any, Dict, List, Protocol, Sequence, Tuple
from urllib.parse import urlsplit

from reflowfy.analytics.settings import AnalyticsSettings

if TYPE_CHECKING:
    from clickhouse_connect.driver.client import Client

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

    def close(self) -> None: ...


class ClickHouseClient:
    """:class:`HistoryClient` over ``clickhouse-connect``'s HTTP client."""

    def __init__(self, client: "Client") -> None:
        self._client = client

    def command(self, sql: str) -> None:
        self._client.command(sql)

    def query_rows(self, sql: str, parameters: Dict[str, Any]) -> List[Tuple[Any, ...]]:
        return [tuple(row) for row in self._client.query(sql, parameters=parameters).result_rows]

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

    def close(self) -> None:
        self._client.close()


CONNECT_TIMEOUT_SECONDS = 5


def connection_kwargs(settings: AnalyticsSettings, *, query: bool = False) -> Dict[str, Any]:
    """``clickhouse_connect.get_client`` arguments for ``settings.url``: the writer's
    credentials, or with ``query`` the read user's (the writer's when none is set)."""
    parts = urlsplit(settings.url)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ValueError(
            f"CLICKHOUSE_URL must be http(s)://host[:port] (ClickHouse's HTTP interface), "
            f"not {settings.url!r}"
        )
    secure = parts.scheme == "https"
    user, password = settings.user, settings.password
    if query and settings.query_user:
        user, password = settings.query_user, settings.query_password
    kwargs: Dict[str, Any] = {
        "host": parts.hostname,
        "port": parts.port or (8443 if secure else 8123),
        "interface": parts.scheme,
        "secure": secure,
        "username": user,
        "password": password,
        # A ClickHouse that does not answer fails the call instead of hanging it: the
        # sync's insert must give up before its lease could pass to another manager.
        "connect_timeout": CONNECT_TIMEOUT_SECONDS,
        "send_receive_timeout": settings.request_timeout_seconds,
    }
    if settings.ca_certs:
        kwargs["ca_cert"] = settings.ca_certs
    return kwargs


def connect(settings: AnalyticsSettings, *, query: bool = False) -> HistoryClient:
    import clickhouse_connect

    return ClickHouseClient(
        clickhouse_connect.get_client(**connection_kwargs(settings, query=query))
    )
