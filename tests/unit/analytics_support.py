"""A ClickHouse stand-in for the analytics tests: it keeps the DDL it is sent (so
``schema.status`` reads it back), the rows inserted per table, and drops an insert
whose token it has seen, as the real tables do within their dedup window."""

import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from reflowfy.analytics.settings import AnalyticsSettings

_CREATE = re.compile(r"CREATE (?:TABLE|MATERIALIZED VIEW) IF NOT EXISTS (\w+)\.(\w+)")
_MIGRATION = re.compile(r"INSERT INTO (\w+)\.schema_migrations \(version\) VALUES \((\d+)\)")
_ALTER_TTL = re.compile(r"ALTER TABLE \w+\.(\w+).* MODIFY TTL .*INTERVAL (\d+) DAY")
_KEYS = re.compile(r"SELECT (\w+), (\w+) FROM \w+\.(\w+) WHERE")


def settings(**overrides: Any) -> AnalyticsSettings:
    values: Dict[str, Any] = {"enabled": True, "url": "http://ch:8123", "database": "rf"}
    values.update(overrides)
    return AnalyticsSettings(**values)


def _naive(value: Any) -> Any:
    """What the real client hands back for a DateTime64: naive UTC."""
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def _when(bound: str) -> datetime:
    """A time sent as text: a driver before 1.4 sends a ``datetime`` to the second."""
    return datetime.strptime(bound, "%Y-%m-%d %H:%M:%S.%f").replace(tzinfo=timezone.utc)


@dataclass
class Server:
    """One ClickHouse server behind the address. Its ``executions`` table is the fake's own,
    or as ``engine`` says ("": it has none)."""

    uuid: str
    macros: Dict[str, str] = field(default_factory=dict[str, str])
    engine: Optional[str] = None
    table_uuid: str = "t1"


_WHICH = re.compile(
    r"SELECT toString\(serverUUID\(\)\), hostName\(\), \(SELECT any\(engine_full\) .*'executions'\), "
    r"\(SELECT any\(toString\(uuid\)\) .*'executions'\)"
)
_GET_MACRO = re.compile(r"getMacro\('(\w+)'\)")


class FakeClickHouse:
    def __init__(self, version: str = "25.8.1") -> None:
        #: What new connections reach, in turn.
        self.servers: List[Server] = [Server("s1")]
        self.connections = 0
        self.version = version
        self.commands: List[str] = []
        self.tables: Dict[str, Tuple[str, str]] = {}  # name -> (engine, engine_full)
        self.database_of: Dict[str, str] = {}
        self.versions: Set[int] = set()
        self.rows: Dict[str, List[Dict[str, Any]]] = {}
        self.tokens: List[str] = []
        self.seen_tokens: Set[str] = set()
        self.fail_inserts: Optional[BaseException] = None
        self.fail_after_insert: Optional[BaseException] = None
        self.fail_queries: Optional[BaseException] = None
        self.closed = 0

    # ----- HistoryClient --------------------------------------------------------------

    def command(self, sql: str) -> None:
        self.commands.append(sql)
        created = _CREATE.search(sql)
        if created:
            name = created.group(2)
            self.database_of.setdefault(name, created.group(1))
            if name not in self.tables:
                if "MATERIALIZED VIEW" in sql:
                    self.tables[name] = ("MaterializedView", "")
                else:
                    full = sql.split("ENGINE = ", 1)[1]
                    self.tables[name] = (full.split("(", 1)[0], full)
            return
        migration = _MIGRATION.search(sql)
        if migration:
            self.versions.add(int(migration.group(2)))
            return
        altered = _ALTER_TTL.search(sql)
        if altered:
            name, days = altered.group(1), altered.group(2)
            engine, full = self.tables[name]
            self.tables[name] = (engine, re.sub(r"INTERVAL \d+ DAY", f"INTERVAL {days} DAY", full))

    def query_rows(self, sql: str, parameters: Dict[str, Any]) -> List[Tuple[Any, ...]]:
        if self.fail_queries is not None:
            raise self.fail_queries
        if _WHICH.match(sql):
            server = self.servers[self.connections % len(self.servers)]
            own = self.tables.get("executions", ("", ""))[1]
            engine = own if server.engine is None else server.engine
            macros = [server.macros[name] for name in _GET_MACRO.findall(sql)]
            return [(server.uuid, f"host-{server.uuid}", engine, server.table_uuid, *macros)]
        if sql == "SELECT version()":
            return [(self.version,)]
        if "FROM system.tables" in sql:
            if "engine_full" in sql and "engine," in sql:
                return [(n, e, f) for n, (e, f) in self._in(parameters["db"])]
            if "engine_full" in sql:
                return [(n, f) for n, (_, f) in self._in(parameters["db"])]
            return [(n,) for n, _ in self._in(parameters["db"])]
        if "schema_migrations" in sql:
            return [(v,) for v in sorted(self.versions)]
        if "WHERE execution_id = " in sql:
            return [
                (r["job_id"], _naive(r["completed_at"]))
                for r in self.rows.get("job_outcomes", [])
                if r["execution_id"] == parameters["execution"]
            ]
        keys = _KEYS.search(sql)
        if keys:
            id_column, ts_column, table = keys.groups()
            low, high = _when(parameters["low"]), _when(parameters["high"])
            return [
                (r[id_column], _naive(r[ts_column]))
                for r in self.rows.get(table, [])
                if low <= r[ts_column] <= high
            ]
        raise AssertionError(f"unexpected query: {sql}")

    def insert(
        self,
        table: str,
        rows: Sequence[Sequence[Any]],
        columns: Sequence[str],
        dedup_token: str,
    ) -> None:
        if self.fail_inserts is not None:
            raise self.fail_inserts
        self.tokens.append(dedup_token)
        if dedup_token not in self.seen_tokens:
            self.seen_tokens.add(dedup_token)
            name = table.split(".", 1)[1]
            self.rows.setdefault(name, []).extend(dict(zip(columns, row)) for row in rows)
        if self.fail_after_insert is not None:
            error, self.fail_after_insert = self.fail_after_insert, None
            raise error

    def reconnect(self) -> None:
        self.connections += 1

    def close(self) -> None:
        self.closed += 1

    def _in(self, database: str) -> List[Tuple[str, Tuple[str, str]]]:
        """The database's tables; one a test put there itself is in any."""
        return [
            (n, t) for n, t in self.tables.items() if self.database_of.get(n, database) == database
        ]

    # ----- for the tests --------------------------------------------------------------

    def ids(self, table: str, column: str) -> List[str]:
        return sorted(str(r[column]) for r in self.rows.get(table, []))
