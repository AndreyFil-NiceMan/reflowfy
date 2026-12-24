"""SQL database source connector.

Values in the query template are **bound, never spliced into the SQL**: each
``{{ expr }}`` renders as a bind placeholder (``:reflowfy_p0``…) and its value travels
beside the query, in ``config["params"]`` of every planned slice, so the worker runs
the same statement. An identifier (table, column, schema) cannot be a bind parameter;
it is spliced in with ``{{ name | ident }}``, which only accepts
``[A-Za-z_][A-Za-z0-9_.]*``.
"""

import inspect
import math
import os
import re
from collections import Counter
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional, Set, Tuple, Union, cast

from jinja2 import BaseLoader, TemplateSyntaxError, Undefined, UndefinedError
from jinja2.exceptions import SecurityError
from jinja2.sandbox import SandboxedEnvironment
from sqlalchemy import bindparam, create_engine, text
from sqlalchemy.engine import URL, Engine, make_url
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.pool import QueuePool
from sqlalchemy.sql.elements import BindParameter, TextClause

from reflowfy.core.execution_context import parameter_resolver
from reflowfy.core.literal import unmarked
from reflowfy.core.types import Records, wrap_as_record
from reflowfy.sources.base import BaseSource
from reflowfy.sources.step_fetch import MAX_THREADS, shared_client
from reflowfy.core.exceptions import SourceError
from reflowfy.core.retry import RetryConfig
from reflowfy.core.health import log_unhealthy
from reflowfy.core.secrets import mask_error_text
from reflowfy.observability.logging import get_logger

logger = get_logger(__name__)

#: Prefix of the bind parameters a template's ``{{ }}`` values become. Starts with a
#: letter: Oracle rejects bind names that start with an underscore.
BIND_PREFIX = "reflowfy_"

_IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_.]*")
_SENTINEL = re.compile("\x00(\\d+)\x00")
# Keywords after which a bare word is an identifier, not a value.
_IDENTIFIER_KEYWORDS = frozenset({"FROM", "JOIN", "INTO", "UPDATE", "TABLE", "BY", "AS"})
_IDENT_HINT = (
    "A table, column or schema name cannot be a bind parameter: write {{ name | ident }} "
    "(it accepts only [A-Za-z_][A-Za-z0-9_.]*)."
)


def db_error_text(exc: BaseException) -> str:
    """A database error's message without the values bound to the statement."""
    return mask_error_text(str(exc)) or ""


class SqlTemplateError(ValueError):
    """A ``sql_source`` query template cannot be turned into bound SQL."""


class _Ident(str):
    """Output of the ``ident`` filter: spliced into the SQL as written."""


class _Missing:
    """A ``{{ name }}`` whose parameter is not set: an error unless it sits in a comment."""

    def __init__(self, name: Optional[str]):
        self.name = name


#: The opening delimiter of a PostgreSQL dollar-quoted string: ``$$`` or ``$tag$``.
_DOLLAR_QUOTE = re.compile(r"\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$")


def _ident_filter(value: Any) -> Any:
    if isinstance(value, Undefined):
        return value  # reported by finalize, unless it is in a comment
    name = str(value)
    if not _IDENT.fullmatch(name):
        # The value itself is not shown: it comes from the run's params (docs: messages
        # show the template as {{ … }}, never the value).
        raise SqlTemplateError(
            f"{{{{ … | ident }}}} got a {type(value).__name__} of {len(name)} characters "
            "that is not an identifier ([A-Za-z_][A-Za-z0-9_.]*); a value belongs in a "
            "plain {{ … }}, which is bound"
        )
    return _Ident(name)


def validate_identifier(name: Any, what: str) -> str:
    """``name`` if it is a plain (optionally dotted) SQL identifier, else raise."""
    if not isinstance(name, str) or not _IDENT.fullmatch(name):
        raise SqlTemplateError(f"{what} {name!r} is not an identifier ([A-Za-z_][A-Za-z0-9_.]*)")
    return name


#: time_column values already warned about (sql_time_column_unused), once per process.
_TIME_COLUMN_WARNED: Set[str] = set()


#: A piece of SQL: a comment or space (``skip``), or a string, a quoted name or one character.
_SQL_PIECE = re.compile(
    r"""(?P<skip>--[^\n]*|/\*.*?\*/|\s+)
      | '(?:[^']|'')*' | "[^"]*"
      | (?<![\w$])(?P<tag>\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$).*?(?P=tag)
      | .""",
    re.VERBOSE | re.DOTALL,
)


def strip_trailing_semicolon(sql: str) -> str:
    """Drop one trailing ``;`` (and surrounding whitespace) so the query can be wrapped.

    The comments after it go too: ``ORDER BY id; -- note`` kept the ``;`` inside the
    wrapper and failed with a syntax error.
    """
    last = None
    for piece in _SQL_PIECE.finditer(sql):
        if piece.group("skip") is None:
            last = piece
    if last is not None and last.group() == ";":
        return sql[: last.start()].rstrip()
    # No `;`: the query keeps its comment, which the wrappers' own line breaks make safe.
    return sql.rstrip()


def _needs_space(sql: str, pos: int) -> bool:
    """A placeholder followed by ``:`` (``::type``) or a word char would not parse."""
    return pos < len(sql) and (sql[pos] == ":" or sql[pos].isalnum() or sql[pos] == "_")


def _word_before(sql: str) -> str:
    i = len(sql.rstrip())
    j = i
    while j > 0 and (sql[j - 1].isalnum() or sql[j - 1] == "_"):
        j -= 1
    return sql[j:i]


#: Functions whose arguments use FROM as a separator, not as the table clause:
#: ``EXTRACT(YEAR FROM {{ ts }})``, ``SUBSTRING(x FROM {{ n }})``, ``TRIM(BOTH 'x' FROM …)``.
_FROM_IN_FUNCTION = frozenset({"EXTRACT", "SUBSTRING", "SUBSTR", "TRIM", "OVERLAY", "POSITION"})


def _from_takes_a_value(sql: str) -> bool:
    """``sql`` ends with FROM: is what follows it a value rather than a table?

    True after ``IS [NOT] DISTINCT FROM`` and inside one of :data:`_FROM_IN_FUNCTION`'s
    parentheses. Those three used to be refused as "identifier position".
    """
    head = sql.rstrip()[: -len("FROM")]
    if _word_before(head).upper() == "DISTINCT":
        return True
    depth = 0
    for i in range(len(head) - 1, -1, -1):
        ch = head[i]
        if ch == ")":
            depth += 1
        elif ch == "(":
            if depth == 0:
                return _word_before(head[:i]).upper() in _FROM_IN_FUNCTION
            depth -= 1
    return False


def _unbindable(value: Any) -> Optional[str]:
    """Why ``value`` cannot be a bind parameter, or None when it can."""
    if isinstance(value, (list, tuple)) and not value:
        return (
            "is an empty list: `IN ()` is not valid SQL, and an empty expanding bind "
            "fails on most column types. Guard the clause: {% if ids %} … {% endif %}"
        )
    if isinstance(cast(object, value), (dict, set, frozenset)):
        # It reached the driver and failed every attempt as a retryable SourceError.
        return (
            f"is a {type(cast(object, value)).__name__}, which no database binds as one value "
            "(pass a scalar, a date, or a list of them)"
        )
    return None


def _char_before(sql: str) -> str:
    stripped = sql.rstrip()
    return stripped[-1] if stripped else ""


def _char_after(sql: str, pos: int) -> str:
    rest = sql[pos:].lstrip()
    return rest[0] if rest else ""


def _text(sql: str) -> str:
    """A literal as it was written (see ``_BindPlacer.place``)."""
    return sql.replace("\\:", ":")


def _described(fragment: str) -> str:
    """A fragment of rendered SQL with each value shown as ``{{ … }}``, never the value."""
    return _SENTINEL.sub("{{ … }}", fragment)


class _BindPlacer:
    """Replaces each value sentinel in rendered SQL with a bind placeholder.

    A small scanner tracks whether it is in code, a ``'…'`` literal, a ``"…"``
    identifier or a comment, which decides what a value there means.
    """

    def __init__(self, rendered: str, values: List[Any], names: Iterable[str] = ()):
        self.sql = rendered
        #: A ``:name`` of the source's own ``params``, bound inside a '…' literal too
        #: (``interval ':n days'``); any other colon in one is text. Only where SQLAlchemy
        #: binds one: left bare anywhere else (``'a::n'``), it kept the backslash of the
        #: colon before it in the query.
        own = "|".join(map(re.escape, names))
        self._own_bind = re.compile(rf"(?<![:\w$\\]):(?:{own})(?![:\w$])") if own else None
        self.values = values
        self.binds: Dict[str, Any] = {}
        self.out: List[str] = []
        self.state = "code"  # code | quote | dquote | dollar | line_comment | block_comment
        self.literal_start = 0  # index in `out` of the open '…' literal's quote
        self.dollar_tag = ""  # the open $tag$ … $tag$ literal's delimiter
        self._at = 0  # where in `sql` the value being placed is (for error fragments)

    def _placeholder(self, index: int) -> str:
        value = self.values[index]
        if isinstance(value, _Missing):
            raise SqlTemplateError(
                f"the query uses {{{{ {value.name} }}}} but no runtime parameter "
                f"{value.name!r} is set"
            )
        problem = _unbindable(value)
        if problem is not None:
            fragment = _described(self.sql[max(0, self._at - 30) : self._at + 30])
            raise SqlTemplateError(f"{{{{ … }}}} in {fragment!r} {problem}")
        name = f"{BIND_PREFIX}p{index}"
        self.binds[name] = value
        return f":{name}"

    def place(self) -> Tuple[str, Dict[str, Any]]:
        sql, i = self.sql, 0
        handlers: Dict[str, Callable[[int], Tuple[int, str]]] = {
            "code": self._code,
            "quote": self._quote,
            "dquote": self._dquote,
            "dollar": self._dollar,
            "line_comment": self._comment,
            "block_comment": self._comment,
        }
        while i < len(sql):
            if (
                self.state != "code"
                and sql[i] == ":"
                and not sql.startswith("\\", i - 1)
                and not (self.state == "quote" and self._own_bind and self._own_bind.match(sql, i))
            ):
                # Text, not a bind: SQLAlchemy's text() would read ':name' in it as one, and
                # gives an escaped colon back as it was.
                self.out.append("\\")
            i, self.state = handlers[self.state](i)
        return "".join(self.out), self.binds

    def _code(self, i: int) -> Tuple[int, str]:
        sql = self.sql
        match = _SENTINEL.match(sql, i)
        if match:
            return self._value_in_code(i, match)
        ch = sql[i]
        self.out.append(ch)
        if ch == "'":
            self.literal_start = len(self.out) - 1
            return i + 1, "quote"
        if ch == '"':
            return i + 1, "dquote"
        dollar = _DOLLAR_QUOTE.match(sql, i)
        if dollar and not (i and (sql[i - 1].isalnum() or sql[i - 1] in "_$")):
            # PostgreSQL's $$ … $$ / $tag$ … $tag$ string: a value there was bound as a
            # placeholder that PostgreSQL read as text, and the query matched nothing.
            self.dollar_tag = dollar.group(0)
            self.out.append(self.dollar_tag[1:])
            return dollar.end(), "dollar"
        if sql.startswith("--", i):
            return i + 1, "line_comment"
        if sql.startswith("/*", i):
            return i + 1, "block_comment"
        return i + 1, "code"

    def _value_in_code(self, i: int, match: "re.Match[str]") -> Tuple[int, str]:
        sql = self.sql
        self._at = i
        index, end = int(match.group(1)), match.end()
        if isinstance(self.values[index], _Missing):
            self._placeholder(index)  # raises, naming the missing parameter
        so_far = "".join(self.out)
        keyword = _word_before(so_far).upper()
        if (
            _char_before(so_far) == "."
            or _char_after(sql, end) == "."
            or (
                keyword in _IDENTIFIER_KEYWORDS
                and not (keyword == "FROM" and _from_takes_a_value(so_far))
            )
        ):
            fragment = _described(sql[max(0, i - 30) : end + 30])
            raise SqlTemplateError(
                f"{{{{ … }}}} in identifier position in {fragment!r}. {_IDENT_HINT}"
            )
        if (
            isinstance(self.values[index], (list, tuple))
            and _char_before(so_far) == "("
            and _char_after(sql, end) == ")"
        ):
            # `IN ({{ ids }})`: SQLAlchemy adds an expanding bind's parentheses itself.
            self.out = [so_far.rstrip()[:-1]]
            end = sql.index(")", end) + 1
        token = self._placeholder(index)
        self.out.append(token + " " if _needs_space(sql, end) else token)
        return end, "code"

    def _quote(self, i: int) -> Tuple[int, str]:
        sql = self.sql
        if sql.startswith("''", i):  # escaped quote
            self.out.append("''")
            return i + 2, "quote"
        ch = sql[i]
        if ch != "'":
            self.out.append(ch)
            return i + 1, "quote"
        literal = "".join(self.out[self.literal_start :]) + "'"
        if _SENTINEL.search(literal):
            raise SqlTemplateError(
                f"{{{{ … }}}} inside the string literal {_described(_text(literal))}: values are "
                "bound as parameters, so they cannot be part of a literal. Write the value "
                "unquoted ({{ x }}, not '{{ x }}'), build the string in the parameter, or "
                "concatenate in SQL ('%' || {{ x }} || '%')."
            )
        self.out.append(ch)
        return i + 1, "code"

    def _dollar(self, i: int) -> Tuple[int, str]:
        if _SENTINEL.match(self.sql, i):
            raise SqlTemplateError(
                f"{{{{ … }}}} inside a {self.dollar_tag}-quoted string: values are bound as "
                "parameters, so they cannot be part of a literal. Write the value unquoted."
            )
        if self.sql.startswith(self.dollar_tag, i):
            end = i + len(self.dollar_tag)
            # A space after it, which SQL does not mind, before a cast or a word: SQLAlchemy
            # takes "$$" and those for one name, and left the escapes of colons in the string.
            joined = re.match(r"[:\w$]", self.sql[end : end + 1])
            self.out.append(self.dollar_tag + (" " if joined else ""))
            return end, "code"
        self.out.append(self.sql[i])
        return i + 1, "dollar"

    def _dquote(self, i: int) -> Tuple[int, str]:
        if _SENTINEL.match(self.sql, i):
            raise SqlTemplateError(f"{{{{ … }}}} inside a quoted identifier. {_IDENT_HINT}")
        ch = self.sql[i]
        self.out.append(ch)
        return i + 1, "code" if ch == '"' else "dquote"

    def _comment(self, i: int) -> Tuple[int, str]:
        sql = self.sql
        match = _SENTINEL.match(sql, i)
        if match:  # a value in a comment is dropped: nothing to bind
            return match.end(), self.state
        if self.state == "block_comment" and sql.startswith("*/", i):
            self.out.append("*/")
            return i + 2, "code"
        ch = sql[i]
        self.out.append(ch)
        if self.state == "line_comment" and ch == "\n":
            return i + 1, "code"
        return i + 1, self.state


def render_sql_template(
    template: str, runtime_params: Dict[str, Any], names: Iterable[str] = ()
) -> Tuple[str, Dict[str, Any]]:
    """Render a query template to ``(sql, binds)``: every ``{{ expr }}`` value is bound.

    Values are written unquoted (``d >= {{ day }}``); a quoted one (``'{{ day }}'``) raises,
    like any value inside a string literal. A list or tuple value is an expanding bind
    (``id IN {{ ids }}`` or ``id IN ({{ ids }})``). ``{{ name | ident }}`` splices a
    validated identifier. A value in identifier position, inside a longer string
    literal or inside ``"…"`` raises :class:`SqlTemplateError`. ``names``: the binds
    written by hand as ``:name`` (the source's ``params``).
    """
    values: List[Any] = []

    def finalize(value: Any) -> str:
        if isinstance(value, _Ident):
            return str(value)
        if isinstance(value, Undefined):
            value = _Missing(getattr(value, "_undefined_name", None))
        values.append(value)
        return f"\x00{len(values) - 1}\x00"

    # Autoescape on: every value is a bind placeholder or a validated identifier, neither
    # of which contains a character HTML-escaping would touch, so it changes nothing here.
    env = SandboxedEnvironment(loader=BaseLoader(), finalize=finalize, autoescape=True)
    env.filters["ident"] = _ident_filter
    try:
        rendered = env.from_string(template).render(**runtime_params)
    except TemplateSyntaxError as e:
        raise SqlTemplateError(f"Invalid template syntax in query: {e}") from e
    except SecurityError as e:
        raise SqlTemplateError(f"Not allowed in a query template: {e}") from None
    except UndefinedError as e:
        raise SqlTemplateError(f"Missing required parameter in query: {e}") from e
    return _BindPlacer(rendered, values, names).place()


def _statement(sql: str, binds: Dict[str, Any]) -> TextClause:
    """``text(sql)`` with every list/tuple value bound as an expanding parameter. A value the
    statement does not name (its ``:name`` is in a comment) is left out."""
    clause = text(sql)
    named = clause.compile().params
    expanding: List[BindParameter[Any]] = [
        bindparam(k, expanding=True)
        for k, v in binds.items()
        if k in named and isinstance(v, (list, tuple))
    ]
    return clause.bindparams(*expanding) if expanding else clause


#: Column names already warned about (sql_duplicate_columns), once per process.
_DUPLICATES_WARNED: Set[Tuple[str, ...]] = set()


def _warn_duplicate_columns(names: Iterable[str]) -> None:
    """``SELECT a.id, b.id``: a record has one ``id``, the last, and nothing said so."""
    counts = Counter(names)
    twice = tuple(name for name, count in counts.items() if count > 1)
    if twice and twice not in _DUPLICATES_WARNED:
        _DUPLICATES_WARNED.add(twice)
        logger.warning(
            "sql_source: the query returns more than one column named %s; a record keeps "
            "only the last (name them apart with AS)",
            ", ".join(twice),
            extra={"event": "sql_duplicate_columns", "columns": list(twice)},
        )


def _rows(result: Any, names: Iterable[str]) -> Records:
    _warn_duplicate_columns(names)
    return [
        wrap_as_record(dict(row._mapping)) for row in result  # pyright: ignore[reportPrivateUsage]
    ]


def _check_batch_size(value: object) -> int:
    """``batch_size`` as a positive int: 0 or less planned windows forever.

    A templated one (``"{{ size }}"``) arrives rendered, as text: whole-number text is
    read as its number.
    """
    if isinstance(value, str) and re.fullmatch(r"\s*-?\d+\s*", value):
        value = int(value)
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"sql_source: batch_size must be an int >= 1, got {value!r}")
    return value


def _int_id(id_column: str, value: Any) -> int:
    """An ``id_column`` value rounded down, or an error naming the column (not the value).

    Down, not towards zero: ``-499.5`` read as ``-499`` was below the first window. Text is
    refused also when it holds digits: a database compares it with a number as text, or
    not at all.
    """
    try:
        floored: int = math.floor(value)
        return floored
    except (TypeError, ValueError, OverflowError):
        raise ValueError(
            f"sql_source: id_column {id_column!r} must hold integers to be split into "
            f"ranges; it holds {type(value).__name__}. Cast it to a number in the query, or "
            "leave id_column off for one job."
        ) from None


#: How long to wait for a database to accept a connection, unless the source says.
CONNECT_TIMEOUT_SECONDS = 10

# libpq: no connect timeout, and the system's keepalives (two hours idle on Linux). A host
# that vanishes is noticed in about a minute with these.
_LIBPQ_DEFAULTS: Dict[str, Any] = {
    "connect_timeout": CONNECT_TIMEOUT_SECONDS,
    "keepalives": 1,
    "keepalives_idle": 30,
    "keepalives_interval": 10,
    "keepalives_count": 3,
}
# No keepalive settings in either driver.
_MYSQL_DEFAULTS: Dict[str, Any] = {"connect_timeout": CONNECT_TIMEOUT_SECONDS}
_CONNECT_DEFAULTS: Dict[str, Dict[str, Any]] = {
    "psycopg2": _LIBPQ_DEFAULTS,
    "psycopg": _LIBPQ_DEFAULTS,
    "mysqldb": _MYSQL_DEFAULTS,
    "pymysql": _MYSQL_DEFAULTS,
}


def _connect_args(url: URL, given: Dict[str, Any]) -> Dict[str, Any]:
    """``connect_args`` with defaults for what neither it nor the URL sets.

    Without them a database that accepts the connection and never answers held the job
    (and its worker) for ever.
    """
    defaults = dict(_CONNECT_DEFAULTS.get(url.get_driver_name(), {}))
    if os.environ.get("PGCONNECT_TIMEOUT") and "keepalives" in defaults:
        del defaults["connect_timeout"]  # libpq reads it itself
    return {**{k: v for k, v in defaults.items() if k not in url.query}, **given}


def _in_memory(url: URL) -> bool:
    """A database that lives in its engine: another engine's, or a disposed one's, is empty."""
    return url.database in (None, "", ":memory:") and url.get_backend_name() in (
        "sqlite",
        "duckdb",
    )


def _windows(
    engine: Engine,
    id_column: str,
    base_query: str,
    binds: Dict[str, Any],
    lo: int,
    hi: int,
    count: int,
    batch_size: int,
) -> List[Tuple[int, int]]:
    """Every window ``[lo, hi)``, in order.

    Steps of ``batch_size`` from ``lo``, unless the ids are sparse: ids 1 and 10**9
    made a million windows, nearly all empty. Then the edges are every
    ``batch_size``-th id, read with ``ROW_NUMBER()`` (ties share a window).
    """
    stepped = (hi - lo) // batch_size + 1
    needed = -(-count // batch_size)
    if stepped <= 2 * needed + 10:
        windows = [(cur, cur + batch_size) for cur in range(lo, hi + 1, batch_size)]
        method = "range"
    else:
        numbered = (
            f"SELECT {id_column} AS edge FROM (SELECT {id_column}, ROW_NUMBER() OVER "
            f"(ORDER BY {id_column}) AS rn FROM ({base_query}\n) AS sub "
            f"WHERE {id_column} IS NOT NULL) AS numbered "
            f"WHERE (rn - 1) % {batch_size} = 0 ORDER BY edge"
        )
        with engine.connect() as conn:
            rows = conn.execute(_statement(numbered, binds), binds).fetchall()
        edges = sorted({_int_id(id_column, r[0]) for r in rows} | {lo})
        windows = list(zip(edges, edges[1:] + [hi + 1]))
        method = "row_number"
    logger.info(
        "sql_source: %d windows of %s (%s)",
        len(windows),
        id_column,
        method,
        extra={"event": "sql_windows_planned", "windows": len(windows), "method": method},
    )
    return windows


class SqlSource(BaseSource):
    """
    SQL database source connector.

    Supports:
    - ID range splitting for parallel processing
    - Query templates whose values are bound parameters (``{{ x }}``) and whose
      identifiers are validated (``{{ table | ident }}``)
    - Hand-written ``:name`` binds via ``params=``
    - Multiple database backends (Postgres, MySQL, SQLite, etc.)
    """

    # Only the password inside it: hidden in API responses, warned about if literal.
    secret_fields = ("connection_url",)

    def __init__(
        self,
        connection_url: str,
        query: str,
        id_column: Optional[str] = None,
        time_column: Optional[str] = None,
        batch_size: Union[int, str] = 1000,
        params: Optional[Dict[str, Any]] = None,
        template: bool = True,
        **engine_kwargs: Any,
    ):
        """
        Initialize SQL source.

        Args:
            connection_url: SQLAlchemy connection URL (``secret("ENV")`` keeps the
                password out of job messages)
            query: SQL query. A Jinja2 template whose ``{{ }}`` values are bound;
                identifiers need ``{{ name | ident }}``.
            id_column: Column for ID range splitting
            time_column: Not used: kept so existing code still builds. Setting it
                logs ``sql_time_column_unused`` (it splits nothing; use ``id_column``)
            batch_size: Records per job, or a template (``"{{ size }}"``) rendering to one
            params: Values for hand-written ``:name`` binds in ``query``; a list or
                tuple value is an expanding bind (``id IN :ids``)
            template: Whether ``query`` is a Jinja2 template. Planned slices carry the
                rendered SQL and its binds with ``template=False``.
            **engine_kwargs: Additional SQLAlchemy engine parameters
        """
        if not isinstance(batch_size, str):  # a template is checked once resolved
            _check_batch_size(batch_size)
        if time_column is not None and time_column not in _TIME_COLUMN_WARNED:
            # Once per process and column: the source is rebuilt per job and per check.
            _TIME_COLUMN_WARNED.add(time_column)
            logger.warning(
                "sql_source: time_column=%r is not used and splits nothing; "
                "use id_column= to split, or a WHERE on the column in the query",
                time_column,
                extra={"event": "sql_time_column_unused"},
            )
        config = {
            "connection_url": connection_url,
            "query": query,
            "id_column": id_column,
            "time_column": time_column,
            "batch_size": batch_size,
            "params": dict(params or {}),
            "template": template,
            **engine_kwargs,
        }
        super().__init__(config)
        self._engine: Optional[Engine] = None

    @staticmethod
    def _engine_kwargs(config: Dict[str, Any]) -> Dict[str, Any]:
        """**engine_kwargs: config minus the named parameters and split()'s window."""
        named = set(inspect.signature(SqlSource.__init__).parameters) | {"slice"}
        return {k: v for k, v in config.items() if k not in named}

    def connection_settings(self, config: Dict[str, Any]) -> Any:
        """The database URL and the engine's own arguments."""
        return config["connection_url"], self._engine_kwargs(config)

    def disconnect(self) -> None:
        self._engine = None

    def _get_engine(self) -> Engine:
        """Get or create SQLAlchemy engine."""
        if self._engine is None:
            # **engine_kwargs live in config beside the named settings (so the source
            # round-trips through SourceFactory); hand only those to SQLAlchemy.
            engine_kwargs = self._engine_kwargs(self.config)
            engine_kwargs.setdefault("pool_pre_ping", True)
            url = make_url(self.config["connection_url"])
            connect_args = _connect_args(url, engine_kwargs.get("connect_args") or {})
            if connect_args:
                engine_kwargs["connect_args"] = connect_args

            def create_shared() -> Engine:
                extra: Dict[str, Any] = {}
                own_pool = {"pool", "poolclass", "max_overflow"} & set(engine_kwargs)
                if not own_pool and issubclass(
                    cast(Any, url.get_dialect()).get_pool_class(url), QueuePool
                ):
                    # A step's concurrent fetches each get a connection: at the default 15
                    # the others would wait, and fail after 30 s behind slow queries.
                    extra["max_overflow"] = MAX_THREADS
                return create_engine(url, **engine_kwargs, **extra)

            if not _in_memory(url):
                settings = [url.render_as_string(hide_password=False), engine_kwargs]
                shared = shared_client(
                    self, settings, create_shared, lambda engine: engine.dispose()
                )
                if shared is not None:
                    return shared
            self._engine = create_engine(url, **engine_kwargs)
        return self._engine

    def resolve_parameters(self, runtime_params: Dict[str, Any]) -> Dict[str, Any]:
        """Resolve the config; the query becomes bound SQL with its values in ``params``.

        Every setting but ``query`` and ``params`` is resolved as any source's is. The
        query is rendered by :func:`render_sql_template` (unless ``template`` is off),
        one trailing ``;`` is dropped, and its values are merged into ``params``.
        """
        rest = {k: v for k, v in self.config.items() if k not in ("query", "params")}
        resolved: Dict[str, Any] = parameter_resolver.resolve(rest, runtime_params)
        binds: Dict[str, Any] = dict(self.config.get("params") or {})
        query: str = self.config["query"]
        if self.config.get("template", True):
            query, rendered_binds = render_sql_template(query, runtime_params, binds)
            clash = sorted(set(binds) & set(rendered_binds))
            if clash:
                raise SqlTemplateError(
                    f"params {clash} collide with the binds the template's values become; "
                    f"do not name a parameter {BIND_PREFIX}p<n>"
                )
            binds.update(rendered_binds)
        resolved["query"] = strip_trailing_semicolon(query)
        resolved["params"] = {k: unmarked(v) for k, v in binds.items()}
        if resolved.get("id_column"):
            id_column = validate_identifier(resolved["id_column"], "id_column")
            if "." in id_column:
                # The query is planned as a subquery, where only the bare column name
                # exists: "o.id" passed here and failed at planning.
                raise SqlTemplateError(
                    f"id_column {id_column!r} must be the column's name as the query "
                    f"returns it, without a table prefix (id_column="
                    f"{id_column.rsplit('.', 1)[-1]!r}; alias it in the SELECT if needed)"
                )
        self._resolved_config = resolved
        return resolved

    def fetch(self, runtime_params: Any, limit: Optional[int] = None) -> Records:
        """
        Fetch data from SQL database (local mode).

        Args:
            runtime_params: Runtime parameters for query template
            limit: Optional cap on rows, applied with ``fetchmany`` (the SQL is not
                rewritten, so it works with any query and any database)

        Returns:
            List of records as dictionaries
        """
        resolved = self.resolve_parameters(runtime_params)
        engine = self.filled(resolved)._get_engine()
        try:
            with engine.connect() as conn:
                result = conn.execute(
                    _statement(resolved["query"], resolved["params"]), resolved["params"]
                )
                rows = result.fetchmany(limit) if limit else result
                return _rows(rows, result.keys())
        except SQLAlchemyError as e:
            raise SourceError("sql", f"Failed to fetch data: {db_error_text(e)}", e)

    def split(self, runtime_params: Dict[str, Any]) -> Iterator["SqlSource"]:
        """Plan the job windows (:meth:`_plan`); a database error is a ``SourceError``.

        It used to escape as SQLAlchemy's own ``ProgrammingError``/``OperationalError``
        (a missing table, a wrong password), unlike the same error in ``fetch``.
        """
        engine: Optional[Engine] = None
        try:
            resolved = self.resolve_parameters(runtime_params)
            engine = self.filled(resolved)._get_engine()
            yield from self._plan(resolved, engine)
        except SQLAlchemyError as e:
            raise SourceError("sql", f"Failed to plan jobs: {db_error_text(e)}", e) from e
        finally:
            # The source is planned once and dropped, but its engine held a connection until
            # the garbage collector came by. It connects again if it is fetched here.
            if engine is not None and not _in_memory(engine.url):
                engine.dispose()

    def _plan(self, resolved: Dict[str, Any], engine: Engine) -> Iterator["SqlSource"]:
        """Plan id-range windows using MIN/MAX only — no row fetch.

        Falls back to a single job (yield self) when no id_column is set,
        since offset windows would require counting/among-pages coordination.
        That fallback first probes for at least one row, so an empty result
        set does not produce a no-op job.

        Each window is the rendered query wrapped in ``WHERE id >= :lo AND id < :hi``;
        the slice carries that SQL and every bound value, with ``template=False``.
        """
        id_column = resolved.get("id_column")
        base_query: str = resolved["query"]
        binds: Dict[str, Any] = resolved["params"]
        if not id_column:
            probe = f"SELECT 1 FROM ({base_query}\n) AS sub LIMIT 1"
            with engine.connect() as conn:
                row = conn.execute(_statement(probe, binds), binds).fetchone()
            if row is not None:
                yield self
            return

        batch_size = _check_batch_size(resolved.get("batch_size", 1000))
        counts = (
            f"SELECT MIN({id_column}) AS lo, MAX({id_column}) AS hi, COUNT({id_column}) AS n, "
            f"COUNT(*) - COUNT({id_column}) AS nulls FROM ({base_query}\n) AS sub"
        )
        with engine.connect() as conn:
            row = conn.execute(_statement(counts, binds), binds).fetchone()
        nulls = int(row[3] or 0) if row else 0

        lo_name, hi_name = f"{BIND_PREFIX}lo", f"{BIND_PREFIX}hi"

        def window(where: str, extra: Dict[str, Any], slice_: Dict[str, Any]) -> "SqlSource":
            sub = SqlSource(
                connection_url=resolved["connection_url"],
                query=f"SELECT * FROM ({base_query}\n) AS sub WHERE {where}",
                id_column=None,
                time_column=resolved.get("time_column"),
                batch_size=batch_size,
                params={**binds, **extra},
                template=False,
                **self._engine_kwargs(resolved),
            )
            sub.config["slice"] = slice_
            return sub

        if row and row[0] is not None:
            lo, hi = _int_id(id_column, row[0]), _int_id(id_column, row[1])
            windows = _windows(
                engine, id_column, base_query, binds, lo, hi, int(row[2]), batch_size
            )
            for cur, nxt in windows:
                yield window(
                    f"{id_column} >= :{lo_name} AND {id_column} < :{hi_name}",
                    {lo_name: cur, hi_name: nxt},
                    {"lo": cur, "hi": nxt},
                )
        if nulls:
            # A NULL id is in no range: those rows used to be read by no job.
            logger.info(
                "sql_source: %d rows have no %s; one job reads them",
                nulls,
                id_column,
                extra={"event": "sql_null_ids_planned", "null_rows": nulls},
            )
            yield window(f"{id_column} IS NULL", {}, {"null": True})

    def health_check(self) -> bool:
        """Check database connectivity."""
        try:
            engine = self._get_engine()
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            return True
        except Exception as exc:
            return log_unhealthy(logger, "SQL source", exc)


def sql_source(
    connection_url: str,
    query: str,
    id_column: Optional[str] = None,
    time_column: Optional[str] = None,
    batch_size: Union[int, str] = 1000,
    params: Optional[Dict[str, Any]] = None,
    retry: Optional[RetryConfig] = None,
    **engine_kwargs: Any,
) -> SqlSource:
    """
    Factory function for SQL source.

    ``{{ expr }}`` values are bound parameters; identifiers need ``| ident``.

    Example:
        >>> source = sql_source(
        ...     connection_url=secret("EVENTS_DB_URL"),
        ...     query="SELECT * FROM {{ table | ident }} WHERE created_at >= {{ start_time }}",
        ...     id_column="id",
        ...     batch_size=1000
        ... )

    ``retry`` (a :class:`RetryConfig`) retries a failed fetch inside the job.
    """
    return SqlSource(
        connection_url=connection_url,
        query=query,
        id_column=id_column,
        time_column=time_column,
        batch_size=batch_size,
        params=params,
        **engine_kwargs,
    ).with_retry(retry)
