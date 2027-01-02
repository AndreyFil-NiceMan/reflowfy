"""Whether ``CLICKHOUSE_URL`` always reaches the same rows.

History lives in one shard. An address that picks any of several shards, or of several
unrelated servers (a Kubernetes Service, a load balancer), spreads the rows over them, and
each read answers from whichever its connection reached.

:func:`look` opens new connections, one after another, and asks each which server it reached
and where that server keeps the ``executions`` table. Two servers hold the same rows only as
replicas of one table: the same Keeper path, under two replica names. Chance decides which
server a connection reaches, so a look can miss: with two servers taking an equal share, one
in 32 768 looks of :data:`CONNECTIONS` does; a server that gets a tenth of the connections
is missed by about one in five. The sync therefore looks again. What no look from one host
can see is a balancer that sends every connection of a host to the same server.
"""

import re
from dataclasses import dataclass
from typing import Dict, List, Optional, Set, Tuple

from reflowfy.analytics.client import HistoryClient
from reflowfy.analytics.settings import AnalyticsSettings

#: How many new connections one look opens.
CONNECTIONS = 16
#: And once the address is known to be split, before it is believed to be mended.
CONNECTIONS_TO_CLEAR = 64

#: One statement, so that one server answers all of it. Nothing in it needs a grant beyond
#: the history's own tables (``system.replicas`` and ``system.macros`` would).
_WHICH = (
    "SELECT toString(serverUUID()), hostName(), (SELECT any(engine_full) FROM system.tables "
    "WHERE database = {{db:String}} AND name = 'executions'), (SELECT any(toString(uuid)) "
    "FROM system.tables WHERE database = {{db:String}} AND name = 'executions'){macros}"
)
#: A Replicated table's Keeper path and replica name.
_REPLICATED = re.compile(r"Replicated\w*MergeTree\('([^']*)', '([^']*)'")
#: An engine whose rows are on its own server only (not ``Shared…``, ``Distributed``, a view).
_LOCAL = re.compile(r"(?!Replicated|Shared)\w*MergeTree\b")
#: What a server's own configuration fills in (``{database}`` and ``{table}`` are the same on all).
_MACRO = re.compile(r"\{(?!database\}|table\})(\w+)\}")


@dataclass(frozen=True)
class _Server:
    host: str
    #: Its table is its own: no other server has the rows.
    local: bool
    #: Its table's Keeper path and replica name; None: not a Replicated table, or no table.
    replica: Optional[Tuple[str, str]]


@dataclass(frozen=True)
class Look:
    """What the connections found."""

    answers: int
    #: The servers that do not hold the same rows, by host name; none: not split.
    split_over: List[str]
    #: The type of the error that ended the look early.
    error: Optional[str] = None

    def problem(self) -> str:
        """What is wrong and what to do, for a log line or a terminal."""
        return (
            "CLICKHOUSE_URL reaches ClickHouse servers that do not hold the same rows "
            f"({', '.join(self.split_over)}): history would be spread over them, and each "
            "read would answer from one. Point CLICKHOUSE_URL at one server, or at the "
            "replicas of one shard"
        )


def look(client: HistoryClient, settings: AnalyticsSettings, connections: int) -> Look:
    """Ask ``connections`` new connections which rows they reach, until they
    reached different ones. A query that fails ends the look (``error``): not knowing is not a split.
    """
    macros: List[str] = []  # those the servers' own configuration fills in
    servers: Dict[str, _Server] = {}
    answers = 0
    while answers < connections:
        asked = "".join(f", getMacro('{name}')" for name in macros)
        client.reconnect()
        try:
            [row] = client.query_rows(_WHICH.format(macros=asked), {"db": settings.database})
        except Exception as exc:
            return Look(answers, [], type(exc).__name__)
        uuid, host, engine, table_uuid, *values = (str(value) for value in row)
        named = _REPLICATED.match(engine)
        # ClickHouse fills these two in itself: getMacro does not know them
        known = {"uuid": table_uuid, "server_uuid": uuid, **dict(zip(macros, values))}
        written: List[str] = _MACRO.findall("".join(named.groups())) if named else []
        unknown = sorted(set(written) - set(known))
        if unknown:  # the macros this table's path is written with: asked for from here on
            macros.extend(unknown)
            continue
        answers += 1
        servers[uuid] = _Server(
            host,
            local=_LOCAL.match(engine) is not None,
            replica=(
                (_filled(named.group(1), known), _filled(named.group(2), known)) if named else None
            ),
        )
        if _split(list(servers.values())):
            return Look(answers, sorted(server.host for server in servers.values()))
    return Look(answers, [])


def _filled(text: str, macros: Dict[str, str]) -> str:
    return _MACRO.sub(lambda found: macros[found.group(1)], text)


def _split(servers: List[_Server]) -> bool:
    if len(servers) > 1 and any(server.local for server in servers):
        return True
    replicas = [server.replica for server in servers if server.replica is not None]
    paths: Set[str] = {path for path, _ in replicas}
    # One replica name on two servers: each has a Keeper of its own, so neither copies the other.
    return len(paths) > 1 or len(set(replicas)) < len(replicas)
