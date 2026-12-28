"""Session settings for every Reflowfy connection to PostgreSQL (no import side effects).

A process killed without a clean shutdown (SIGKILL, OOM, a lost node) never closes
its database connections. The server only notices when TCP keepalives fail, and its
default is two hours; until then the dead session's locks stay — a manager killed
mid-plan left a session ``idle in transaction`` that blocked the replacement's
startup migrations for 10+ minutes. These settings make the *server* probe the
client, so a dead peer is dropped in about ``idle + interval * count`` seconds.
"""

import os
import ssl
from functools import lru_cache
from typing import Dict, Tuple
from urllib.parse import quote

from sqlalchemy.engine import URL, make_url

from reflowfy.observability.logging import get_logger

logger = get_logger("db_settings")

DEFAULT_DATABASE_URL = "postgresql://reflowfy:reflowfy@localhost:5432/reflowfy"


def database_url() -> str:
    """``DATABASE_URL``, or the local default every service and the worker share.

    The Helm chart builds it as ``postgresql://user:$(DATABASE_PASSWORD)@host…``, so
    Kubernetes puts the secret's password in verbatim, and ``p@ss`` made the host
    ``ss@host``. When that raw password is in the URL, the characters that end the
    password field (``@ / : # ?``) are percent-encoded; one already encoded (``%40``)
    has none left and is kept as it is.
    """
    url = os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL)
    password = os.getenv("DATABASE_PASSWORD", "")
    raw = f":{password}@"
    if password and raw in url:
        encoded = quote(password, safe="!$&'()*+,;=%-._~ ")
        if encoded != password:
            url = url.replace(raw, f":{encoded}@", 1)
    return url


def database_address(url: str) -> str:
    """Where ``url`` points (host, port, database), to log. Built from those parts: a
    password can be in the login or among the options after the ``?``."""
    login = url.partition("://")[2].rpartition("@")[0]
    if any(mark in login for mark in "@/?#"):
        # Not percent-encoded, one of these ends the password, or the host, too early: a part
        # of the password would pass for the host.
        return "(not shown: what comes before the last @ needs its @ / ? # percent-encoded)"
    given = make_url(url)
    place = URL.create("db", host=given.host, port=given.port, database=given.database)
    return place.render_as_string().partition("://")[2]


def _seconds(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def _enabled(url: str) -> bool:
    """Only for PostgreSQL URLs. DB_SESSION_KEEPALIVES=false turns it off, e.g. behind
    PgBouncer, which rejects startup ``options``."""
    if not url.startswith("postgres"):
        return False
    return os.getenv("DB_SESSION_KEEPALIVES", "true").strip().lower() not in ("0", "false", "no")


def _keepalives() -> Tuple[int, int, int]:
    """Idle seconds, interval seconds and probe count (30s, 10s x 3 ≈ 60s)."""
    return (
        _seconds("DB_KEEPALIVE_IDLE_SECONDS", 30),
        _seconds("DB_KEEPALIVE_INTERVAL_SECONDS", 10),
        _seconds("DB_KEEPALIVE_COUNT", 3),
    )


def keepalive_settings(url: str) -> Dict[str, str]:
    """``tcp_keepalives_*`` server settings, as strings."""
    if not _enabled(url):
        return {}
    idle, interval, count = _keepalives()
    return {
        "tcp_keepalives_idle": str(idle),
        "tcp_keepalives_interval": str(interval),
        "tcp_keepalives_count": str(count),
    }


def sync_connect_args(url: str) -> Dict[str, object]:
    """``connect_args`` for a psycopg2 engine on ``url``."""
    if not _enabled(url):
        return {}
    # Those of the URL first: as an argument, `options` replaces them.
    own = make_url(url).query.get("options", "")
    options = " ".join(
        [
            *([own] if isinstance(own, str) else own),
            *(f"-c {key}={value}" for key, value in keepalive_settings(url).items()),
        ]
    ).strip()
    idle, interval, count = _keepalives()
    return {
        "options": options,
        # client-side probes too, so this process also notices a vanished server
        "keepalives": 1,
        "keepalives_idle": idle,
        "keepalives_interval": interval,
        "keepalives_count": count,
    }


#: Options of a PostgreSQL URL that ``asyncpg.connect`` has an argument of the same name for,
#: libpq's and its own (a worker may have a DATABASE_URL to itself), and SQLAlchemy's.
_ASYNCPG_TAKES = frozenset(
    "host port user password passfile service servicefile target_session_attrs "
    "ssl direct_tls timeout command_timeout statement_cache_size max_cacheable_statement_size "
    "max_cached_statement_lifetime prepared_statement_cache_size async_fallback".split()
)
#: Those it reads itself from a DSN, and only from there.
_ASYNCPG_READS = frozenset(
    "sslmode sslrootcert sslcert sslkey sslcrl sslpassword sslnegotiation "
    "ssl_min_protocol_version ssl_max_protocol_version krbsrvname gsslib "
    "options application_name".split()
)
#: Of these, the ones it reads only while the TLS context is its own to make.
_WITHOUT_CONTEXT = frozenset("sslcrl ssl_min_protocol_version ssl_max_protocol_version".split())


@lru_cache(maxsize=None)
def _say_ignored(options: Tuple[str, ...]) -> None:
    """Said once per process: in local mode each run makes an engine."""
    logger.warning(
        "The workers' database driver has no %s: left out of its connections",
        ", ".join(options),
        extra={"event": "database_options_ignored", "options": list(options)},
    )


def async_engine_settings(url: str) -> Tuple[str, Dict[str, object]]:
    """The URL and ``connect_args`` of an asyncpg engine on ``url``, a ``postgresql://`` one.

    The same DATABASE_URL serves psycopg2 (the manager) and asyncpg (the workers), and what
    follows its ``?`` has libpq's names. SQLAlchemy hands each to ``asyncpg.connect`` as an
    argument, which refuses ``sslmode``: every connection of the worker failed.
    """
    settings = keepalive_settings(url)
    args: Dict[str, object] = {"server_settings": settings} if settings else {}
    if not url.startswith("postgresql"):
        return url, args
    asked = make_url(url).set(drivername="postgresql+asyncpg")
    left = dict(asked.query)
    timeout = left.pop("connect_timeout", None)
    if isinstance(timeout, str):
        # Zero or less: wait for ever, as libpq does.
        args["timeout"] = float(timeout) if float(timeout) > 0 else None
    if left.get("sslrootcert") == "system":
        # libpq's name for the authorities the system trusts, with the host name checked.
        args["ssl"] = context = ssl.create_default_context()
        own = [left.pop(name, None) for name in ("sslcert", "sslkey", "sslpassword")]
        cert, key, password = (str(value) if value else None for value in own)
        if cert:
            context.load_cert_chain(cert, key, password)
        del left["sslrootcert"]
        left.pop("sslmode", None)
    # With a context of ours, asyncpg passes over the TLS options of a DSN without a word.
    unread = _WITHOUT_CONTEXT if "ssl" in args else frozenset[str]()
    read = {name: left.pop(name) for name in (_ASYNCPG_READS - unread) & left.keys()}
    if read:
        # A DSN of the options alone: the address and the login are arguments, which win.
        args["dsn"] = make_url("postgresql://").set(query=read).render_as_string()
    taken = {name: left.pop(name) for name in _ASYNCPG_TAKES & left.keys()}
    if left:
        _say_ignored(tuple(sorted(left)))
    asked = asked.set(query=taken)
    return asked.render_as_string(hide_password=False), args
