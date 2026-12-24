"""Elasticsearch source with scroll-based pagination."""

import inspect
import re
import time
from copy import deepcopy
from datetime import datetime, timezone
from math import ceil
from typing import Any, Callable, Dict, Iterator, List, NamedTuple, Optional, Tuple, cast

from elasticsearch import Elasticsearch
from elasticsearch.exceptions import ApiError
from elastic_transport import TransportError

from reflowfy.core.execution_context import parameter_resolver
from reflowfy.core.literal import literal
from reflowfy.core.record_templates import key_names
from reflowfy.core.types import Record, Records, wrap_as_record
from reflowfy.observability.logging import get_logger
from reflowfy.sources.base import WHOLE_RECORD_HINT, BaseSource, SourceContractError
from reflowfy.sources.step_fetch import MAX_THREADS, is_lookup, shared_client
from reflowfy.core.exceptions import SourceError
from reflowfy.core.retry import RetryConfig
from reflowfy.core.health import log_unhealthy

# The manager opens a PIT while planning; workers search it later, as the
# rate-limited dispatch loop sends their jobs. Each search extends the
# keep_alive, so this only has to cover the gap between two consecutive fetches
# (about 60 / rate_limit seconds, longer if workers stall) — not the whole
# execution. It is deliberately NOT the ``scroll`` value: that is a per-page
# scroll timeout (default 2m), and reusing it here expired the PIT before later
# jobs ran, surfacing as ApiError(503, 'search_phase_execution_exception') in the
# worker. Workers stopped for longer than this (or an Elasticsearch restart) lose
# the PIT: every remaining job fails with "No search context found".
DEFAULT_PIT_KEEP_ALIVE = "30m"

# Lifetime of the PIT a range-mode job opens for itself. It only has to span the
# paging of one job (seconds to minutes), and is refreshed by every page.
RANGE_JOB_PIT_KEEP_ALIVE = "5m"

WINDOW_SNAPSHOT = "snapshot"
WINDOW_RANGE = "range"

# Range windows on these field types are cut from histogram counts (a few aggregation
# requests) instead of a scan of every document's sort key. Their sort values are the
# numbers the histogram buckets (a date's are epoch millis). date_nanos and
# unsigned_long are left to the scan: their sort values are not the histogram's keys.
HISTOGRAM_FIELD_TYPES = frozenset(
    {"long", "integer", "short", "byte", "date", "double", "float", "half_float", "scaled_float"}
)
_DATE_TYPES = frozenset({"date", "date_nanos"})
INTEGER_FIELD_TYPES = frozenset({"long", "integer", "short", "byte", "date"})

# Buckets per histogram request: under Elasticsearch's default search.max_buckets
# (65 536). A cluster with a lower limit refuses the request and planning falls back
# to the scan.
HISTOGRAM_BUCKETS = 50_000

# Rounds of splitting the buckets that alone hold more than a window (skewed data,
# e.g. most documents in the last day of a year). One request per round.
HISTOGRAM_REFINE_ROUNDS = 3

# Documents per request of ElasticSource.find_ids: half the default max_result_window.
FIND_IDS_PAGE = 5_000
# Whoever closes such a search's PIT waits no longer than this.
CLOSE_SECONDS = 2.0

# Keyword arguments of the Elasticsearch client a source passes on. The address and the
# (user, password) have parameters of their own.
CLIENT_SETTINGS = frozenset(inspect.signature(Elasticsearch.__init__).parameters) - {
    "self",
    "hosts",
    "cloud_id",
    "basic_auth",
    "http_auth",
    "maxsize",  # the old name of connections_per_node
    "verify_certs",
    "_transport",
}

# What else a config may hold: how to plan, and what split() gives one job.
PLAN_SETTINGS = frozenset(
    {
        "docs_per_job",
        "max_slices",
        "window_mode",
        "num_slices",
        "pit_id",
        "slice",
        "window",
        "composite_page",
    }
)

logger = get_logger(__name__)


def _body(response: Any) -> Dict[str, Any]:
    """The JSON body of an Elasticsearch response: elasticsearch-py 8 wraps it in an
    ``ObjectApiResponse`` (``.body``); 7, and test fakes, return the dict itself."""
    return cast(Dict[str, Any], getattr(response, "body", response))


def _complete(response: Any) -> Dict[str, Any]:
    """The body of a search, scroll or count that every shard answered in full.

    Elasticsearch answers 200 with the other shards' documents when one fails or runs out
    of time: read as complete, that lost records. Shards it ``skipped`` (they cannot
    match) are not failures.
    """
    page = _body(response)
    shards = cast(Dict[str, Any], page.get("_shards") or {})
    failed = int(shards.get("failed") or 0)
    if not failed and not page.get("timed_out"):
        return page
    why = f"{failed} of {shards.get('total')} shards failed" if failed else "it timed out"
    for failure in cast(List[Dict[str, Any]], shards.get("failures") or [])[:1]:
        reason = cast(Dict[str, Any], failure.get("reason") or {})
        why += f" ({reason.get('type')}: {reason.get('reason')})"
    raise SourceError("elasticsearch", f"Incomplete results: {why}", None)


def _search(client: Any, **request: Any) -> Dict[str, Any]:
    """One search, answered by every shard or an error (:func:`_complete`)."""
    return _complete(client.search(allow_partial_search_results=False, **request))


def _close_pit(client: Any, pit_id: str, what: str) -> None:
    """Close a PIT no job needs. Best effort: it expires on its own."""
    try:
        client.close_point_in_time(id=pit_id)
    except Exception:
        logger.debug("Could not close %s", what, exc_info=True, extra={"event": "pit_close_error"})


def _client_settings(config: Dict[str, Any]) -> Dict[str, Any]:
    """The Elasticsearch client's own keyword arguments among a source's config."""
    return {k: v for k, v in config.items() if k in CLIENT_SETTINGS}


def _pit_keep_alive(config: Dict[str, Any]) -> str:
    """Read the PIT keep_alive, tolerating job payloads serialized before it existed."""
    return str(config.get("pit_keep_alive") or DEFAULT_PIT_KEEP_ALIVE)


def _first_sort_key(base_query: Dict[str, Any]) -> Tuple[str, str]:
    """``(field, "asc"|"desc")`` of the query's first sort key, for range windows.

    Range windows cut the result set by value of this key, so it must be a real field.
    ``_shard_doc`` / ``_doc`` / ``_score`` (and no sort at all) order documents in
    a way a later query cannot reproduce, so they cannot define a window.
    """
    sort: Any = base_query.get("sort")
    first: Any = sort
    if isinstance(sort, list) and sort:
        first = cast(List[Any], sort)[0]
    field: Optional[str] = None
    order = "asc"
    if isinstance(first, str):
        field = first
    elif isinstance(first, dict) and len(first) == 1:  # pyright: ignore[reportUnknownArgumentType]
        spec = cast(Dict[str, Any], first)
        field, opts = next(iter(spec.items()))
        if isinstance(opts, str):
            order = opts
        elif isinstance(opts, dict):
            order = str(cast(Dict[str, Any], opts).get("order", "asc"))
    if not field or field in ("_shard_doc", "_doc", "_score") or order not in ("asc", "desc"):
        got = "no sort" if sort is None else f"got {first!r}"
        raise SourceError(
            "elasticsearch",
            'window_mode="range" needs base_query["sort"] to start with a field, e.g. '
            f'[{{"@timestamp": "asc"}}] — the windows are ranges of that field ({got})',
            None,
        )
    return field, order


# A date sort value as text. The number is milliseconds or nanoseconds by the field's type,
# and a range query reads it as milliseconds.
_DATE_EDGE_FORMAT = "strict_date_optional_time_nanos"

# The largest whole number of each type: a range query refuses a bound past it.
_INTEGER_MAX = {"byte": 2**7 - 1, "short": 2**15 - 1, "integer": 2**31 - 1, "long": 2**63 - 1}


def _fitting_edges(edges: List[Any], types: "frozenset[str]", field: str) -> List[Any]:
    """``edges`` as a range query on every index's ``field`` takes them."""
    if types == frozenset({"boolean"}):
        return [bool(edge) for edge in edges]  # sorted as 0 and 1
    limits = [_INTEGER_MAX[t] for t in types if t in _INTEGER_MAX]
    if not limits:
        return edges
    if len(limits) == len(types):
        # An edge past the last value (a histogram's keys are floats) cuts at that value.
        edges = [max(-max(limits) - 1, min(max(limits), edge)) for edge in edges]
    if any(not -min(limits) - 1 <= edge <= min(limits) for edge in edges):
        raise SourceError(
            "elasticsearch",
            f'window_mode="range": {field!r} is mapped as {" and ".join(sorted(types))} in '
            "different indices, and an edge between jobs does not fit the smallest of them; "
            'use window_mode="snapshot"',
            None,
        )
    return edges


# What of the query, beside ``query``, decides which documents match it.
_MATCHING_KEYS = ("runtime_mappings", "min_score")


def _matching(base_query: Dict[str, Any], query: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """The part of ``base_query`` that decides what matches, with ``query`` in place of its own."""
    own: Dict[str, Any] = {k: base_query[k] for k in _MATCHING_KEYS if k in base_query}
    return {**own, "query": query or base_query.get("query") or {"match_all": {}}}


def _and(user_query: Optional[Dict[str, Any]], *clauses: Dict[str, Any]) -> Dict[str, Any]:
    """``user_query`` narrowed by ``clauses``, its scores kept (``min_score`` reads them:
    in ``filter`` every document scores 0)."""
    return {"bool": {"must": [user_query or {"match_all": {}}], "filter": list(clauses)}}


_BOUNDS = ("gt", "gte", "lt", "lte", "from", "to")
_NOW = re.compile(r"\bnow\b")
_NOW_MATH = re.compile(r"now($|[-+/])")
#: What a date field reads unless its mapping names a format, and ``now`` once fixed.
_DATE_FORMAT = "strict_date_optional_time||epoch_millis"
_DEFAULT_FORMAT_DATE = re.compile(r"\d{4}(-\d\d(-\d\d(T.*)?)?)?")


def _fixed_now(value: Any, now: str) -> Any:
    """``value`` (a query) with the ``now`` of every date range replaced by the time ``now``.

    Each job evaluates ``now`` when it runs, so jobs cut from one plan each read another
    set of documents: a window of N documents after a cursor skipped some and read others
    twice, and a value range lost the oldest.
    """
    if isinstance(value, list):
        return [_fixed_now(item, now) for item in cast(List[Any], value)]
    if not isinstance(value, dict):
        return value
    mapping = cast(Dict[str, Any], value)
    ranges: Any = mapping.get("range")
    if len(mapping) == 1 and isinstance(ranges, dict) and len(cast(Dict[str, Any], ranges)) == 1:
        field, spec = next(iter(cast(Dict[str, Any], ranges).items()))
        if isinstance(spec, dict):
            return _fixed_range(field, cast(Dict[str, Any], spec), now)
    return {key: _fixed_now(item, now) for key, item in mapping.items()}


def _fixed_range(field: str, spec: Dict[str, Any], now: str) -> Dict[str, Any]:
    fixed = {
        key: f"{now}||{bound[3:]}" if len(bound) > 3 else now
        for key, bound in spec.items()
        if key in _BOUNDS and isinstance(bound, str) and _NOW_MATH.match(bound)
    }
    if not fixed:
        return {"range": {field: spec}}
    if "format" in spec:
        return {"range": {field: {**spec, **fixed, "format": f"{spec['format']}||{_DATE_FORMAT}"}}}
    others = {k: v for k, v in spec.items() if k in _BOUNDS and k not in fixed and v is not None}
    if all(
        isinstance(bound, str) and _DEFAULT_FORMAT_DATE.fullmatch(bound.partition("||")[0])
        for bound in others.values()
    ):
        return {"range": {field: {**spec, **fixed, "format": _DATE_FORMAT}}}
    # The other bound is written in the mapping's own format, which is not known here
    # (a number too: seconds with `epoch_second`, milliseconds by default).
    options = {k: v for k, v in spec.items() if k not in _BOUNDS}
    return {
        "bool": {
            "must": [
                {"range": {field: {**options, **fixed, "format": _DATE_FORMAT}}},
                {"range": {field: {**options, **others}}},
            ]
        }
    }


def _query_texts(value: Any) -> Iterator[str]:
    """The text of every ``query_string`` / ``simple_query_string`` in a query."""
    if isinstance(value, dict):
        for key, item in cast(Dict[str, Any], value).items():
            if key in ("query_string", "simple_query_string") and isinstance(item, dict):
                yield str(cast(Dict[str, Any], item).get("query"))
            yield from _query_texts(item)
    elif isinstance(value, list):
        for item in cast(List[Any], value):
            yield from _query_texts(item)


def _fix_now(query: Dict[str, Any]) -> Tuple[Dict[str, Any], bool]:
    """``query`` with its ``now`` fixed (:func:`_fixed_now`), and whether a query_string still
    holds one."""
    now = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    fixed = _fixed_now(query, now)
    return fixed, any(_NOW.search(text) for text in _query_texts(fixed))


def _with_fixed_now(resolved: Dict[str, Any]) -> Dict[str, Any]:
    """``resolved`` as every job of one plan reads it."""
    base_query, moves = _fix_now(resolved["base_query"])
    if moves:
        logger.warning(
            "A query_string holds `now`, which each job evaluates when it runs: documents at "
            "the edge can be missed or read twice. Use a range query for the dates",
            extra={"event": "elastic_now_in_query_string"},
        )
    return {**resolved, "base_query": base_query}


def _range_clause(
    field: str, order: str, after: Any, upto: Any, date_format: Optional[str] = None
) -> Dict[str, Any]:
    """The ES ``range`` filter for the window ``(after, upto]`` in sort order."""
    bounds: Dict[str, Any] = {"format": date_format} if date_format else {}
    if after is not None:
        bounds["gt" if order == "asc" else "lt"] = after
    if upto is not None:
        bounds["lte" if order == "asc" else "gte"] = upto
    return {"range": {field: bounds}}


def _with_sort_options(
    resolved: Dict[str, Any], field: str, order: str, **options: str
) -> Dict[str, Any]:
    """``resolved`` with ``options`` on its query's first sort key (``field``)."""
    sort: Any = resolved["base_query"]["sort"]
    keys: List[Any] = list(cast(List[Any], sort)) if isinstance(sort, list) else [sort]
    first: Any = keys[0]
    own: Any = cast(Dict[str, Any], first)[field] if isinstance(first, dict) else {}
    if isinstance(own, str):  # {"field": "desc"}
        own = {}
    keys[0] = {field: {"order": order, **own, **options}}
    return {**resolved, "base_query": {**resolved["base_query"], "sort": keys}}


def _windows(count: int, docs_per_job: int, max_slices: int) -> Tuple[int, int]:
    """``(windows, window_size)`` for ``count`` documents.

    The count is recomputed from the size: 5000 documents capped at 1024 windows are
    1000 windows of 5, and the 1024-window count used to plan one empty job at the end.
    A cap by ``max_slices`` is logged: it used to override ``docs_per_job`` silently.
    """
    wanted = ceil(count / docs_per_job)
    windows = min(wanted, max_slices)
    if windows <= 1:
        return windows, count
    size = ceil(count / windows)
    windows = ceil(count / size)
    if wanted > max_slices:
        logger.info(
            "docs_per_job=%d would plan %d jobs; max_slices=%d caps them at %d jobs of %d documents",
            docs_per_job,
            wanted,
            max_slices,
            windows,
            size,
            extra={"event": "max_slices_capped", "jobs_wanted": wanted, "jobs": windows},
        )
    return windows, size


def _check_positive_int(name: str, value: Any) -> None:
    """0 or a negative number used to plan one job for the whole query (docs_per_job,
    max_slices) or to read nothing at all (size), silently."""
    if value is None or (isinstance(value, str) and "{{" in value):
        return  # unset, or a template checked once split() has resolved it
    number: Any = value
    if isinstance(value, str):  # a rendered template is text: "10"
        number = int(value) if value.strip().isdigit() else None
    if isinstance(number, bool) or not isinstance(number, int) or number < 1:
        raise ValueError(f"elastic_source: {name} must be an int >= 1, got {value!r}")


class _Bucket:
    """Documents with a sort value in ``[lo, hi)``: one histogram bucket, clipped."""

    __slots__ = ("lo", "hi", "count")

    def __init__(self, lo: float, hi: float, count: int):
        self.lo, self.hi, self.count = lo, hi, count


class _PlannedEdges:
    """What :meth:`ElasticSource._histogram_boundaries` found, and what it cost."""

    def __init__(self) -> None:
        self.boundaries: Optional[List[Any]] = None
        self.reason: Optional[str] = None
        self.requests = 0


def _field_types(caps: Dict[str, Any], field: str) -> "frozenset[str]":
    """The mapped types of ``field`` across the queried indices (``_field_caps``)."""
    return frozenset(cast(Dict[str, Any], caps.get("fields", {}).get(field, {})))


def _bucket_width(span: float, buckets: int, integer: bool) -> float:
    """Histogram interval that cuts ``span`` into about ``buckets`` buckets."""
    if integer:
        return max(1, ceil(span / buckets))
    return span / buckets if span > 0 else 1.0


def _can_split(bucket: _Bucket, integer: bool) -> bool:
    """A bucket of one integer value cannot be split: its documents share one value."""
    return bool(bucket.hi - bucket.lo > 1) if integer else bool(bucket.hi > bucket.lo)


def _cut_buckets(
    buckets: List[_Bucket], window_size: int, num_windows: int, order: str, integer: bool
) -> List[Any]:
    """Window edges, in sort order, cutting the value axis every ``window_size`` documents.

    A cut is a value ``c``: the documents below it go to one window, the rest onward.
    Where a window needs only part of a bucket, ``c`` is placed inside it in proportion
    (as if the bucket's documents were spread evenly), so jobs stay near
    ``docs_per_job`` even when buckets are coarser than jobs. Any cut gives a partition,
    so this moves sizes only, never coverage. No cut at or past the last bucket's end
    (it would leave the last window empty).
    """
    cuts: List[float] = []
    end = buckets[-1].hi
    running = 0
    for b in buckets:
        start, left = b.lo, b.count
        while left and running + left >= window_size and len(cuts) < num_windows - 1:
            share = (window_size - running) / left
            c = start + (b.hi - start) * share
            if integer:  # values are whole numbers: a cut between two of them
                c = min(b.hi, max(start + 1, round(c)))
            if c <= start:  # a decimal width too small to cut inside
                c = b.hi
            if c >= end:
                break
            cuts.append(c)
            taken = left if c >= b.hi else round(left * (c - start) / (b.hi - start))
            start, left, running = c, left - taken, 0
        running += left
    # A window is (after, upto] in sort order. Ascending, the edge below c is the last
    # value under it: c - 1 for integers (exact), c itself for decimals (a document at
    # exactly c joins the lower window: sizes shift, coverage does not). Descending,
    # ``gte c`` keeps the values from c up in the window above: exact.
    if order == "desc":
        return cuts[::-1]
    return [c - 1 if integer else c for c in cuts]


def _histogram_buckets(
    raw: List[Dict[str, Any]],
    interval: float,
    lo: Optional[float],
    hi: Optional[float],
    integer: bool,
) -> List[_Bucket]:
    """A histogram's buckets as ``[lo, hi)`` ranges, clipped to the range they split."""
    out: List[_Bucket] = []
    for b in raw:
        key: float = int(b["key"]) if integer else float(b["key"])
        start, end = key, key + interval
        if lo is not None:
            start = max(start, lo)
        if hi is not None:
            end = min(end, hi)
        out.append(_Bucket(start, end, int(b["doc_count"])))
    return out


def _missing_query(user_query: Dict[str, Any], field: str) -> Dict[str, Any]:
    """The query's documents that have no value for ``field``: no range matches them."""
    return {"bool": {"must": [user_query], "must_not": [{"exists": {"field": field}}]}}


def _hit_record(hit: Dict[str, Any]) -> Record:
    """One search hit as a record: ``{"data": _source}``, plus ``fields`` if present.

    ``script_fields`` / ``fields`` / ``stored_fields`` come back in ``hit["fields"]``,
    and with ``_source: false`` (or ``script_fields`` alone) there is no ``_source``.
    """
    record = wrap_as_record(hit.get("_source", {}))
    if "fields" in hit:
        record["fields"] = hit["fields"]
    return record


def _sub_aggs(spec: Any) -> Dict[str, Any]:
    """The ``aggs``/``aggregations`` children of one aggregation (or query) body."""
    if not isinstance(spec, dict):
        return {}
    d = cast(Dict[str, Any], spec)
    return cast(Dict[str, Any], d.get("aggs") or d.get("aggregations") or {})


def _find_composites(aggs: Dict[str, Any], prefix: Tuple[str, ...] = ()) -> List[Tuple[str, ...]]:
    """Name paths to every composite aggregation, at any nesting depth."""
    found: List[Tuple[str, ...]] = []
    for name, spec in aggs.items():
        path = (*prefix, str(name))
        if isinstance(spec, dict) and "composite" in spec:
            found.append(path)
        else:
            found.extend(_find_composites(_sub_aggs(spec), path))
    return found


def _composite_path(base_query: Any) -> Optional[Tuple[str, ...]]:
    """Path to the query's composite aggregation, ``None`` if it has none.

    Raises ``SourceError`` for several: each needs its own ``after_key`` paging
    and they would otherwise be silently dropped after the first.
    """
    found = _find_composites(_sub_aggs(base_query))
    if len(found) > 1:
        names = ", ".join("/".join(p) for p in found)
        raise SourceError(
            "elasticsearch",
            f"Query has {len(found)} composite aggregations ({names}); "
            "only one per source is supported — use one source per composite.",
            None,
        )
    return found[0] if found else None


def _prune_to_path(aggs: Dict[str, Any], path: Tuple[str, ...]) -> List[str]:
    """Drop every aggregation not on ``path`` (in place); return the dropped names.

    Siblings are dead weight — their results are never read — and cost the
    cluster work on every page.
    """
    dropped: List[str] = []
    for name in [n for n in aggs if n != path[0]]:
        dropped.append(name)
        del aggs[name]
    if len(path) > 1:
        dropped.extend(_prune_to_path(_sub_aggs(aggs[path[0]]), path[1:]))
    return dropped


def _check_window_mode(mode: Any) -> None:
    """A mode other than snapshot or range (a typo: "rnage") used to plan snapshot jobs."""
    if isinstance(mode, str) and "{{" in mode:
        return  # a template: checked once split() has resolved it
    if mode not in (WINDOW_SNAPSHOT, WINDOW_RANGE, None):
        raise ValueError(
            f"elastic_source: window_mode must be {WINDOW_SNAPSHOT!r} or {WINDOW_RANGE!r}, "
            f"got {mode!r}"
        )


def _refuse_objects_in_terms(query: Any) -> None:
    """A whole record in the list of a ``terms`` query, where a value belongs.

    Elasticsearch accepts it and reads every key and value inside as a term, so the query
    returned the documents of any other id the record holds. Names the field, the position
    and the record's keys, never a value. A ``terms`` aggregation (it names its ``field``
    or ``script``) is another thing: its ``order`` is a list of objects. What is inside a
    ``script``, or a document to compare with (``percolate``, ``more_like_this``), is its own.
    """
    if isinstance(query, (list, tuple)):
        for item in cast(List[Any], query):
            _refuse_objects_in_terms(item)
    if not isinstance(query, dict):
        return
    for name, inner in cast(Dict[str, Any], query).items():
        if name in ("script", "document", "documents", "doc"):
            continue
        _refuse_objects_in_terms(inner)
        if name != "terms" or not isinstance(inner, dict):
            continue
        if isinstance(cast(Dict[str, Any], inner).get("field"), str) or "script" in inner:
            continue
        for field, values in cast(Dict[str, Any], inner).items():
            for index, value in enumerate(
                cast(List[Any], values) if isinstance(values, (list, tuple)) else []
            ):
                if isinstance(value, dict):
                    raise SourceContractError(
                        f"elastic_source: terms on {field!r}: value {index + 1} of "
                        f"{len(cast(List[Any], values))} is a whole record "
                        f"(keys: {key_names(cast(Dict[str, Any], value))}), not a value. "
                        + WHOLE_RECORD_HINT
                    )


class FoundIds(NamedTuple):
    """What :meth:`ElasticSource.find_ids` found."""

    pit_id: str  # the index as it was searched: pass it, and ``query``, to find the same again
    query: Dict[str, Any]
    documents: int  # that match, those without the field included
    ids: List[Any]  # each once, in the order they were met
    repeated: int
    without_id: int


def _leaves(value: Any) -> Iterator[Any]:
    """The values in a hit's ``fields``: one below a ``nested`` field is a level deeper."""
    if isinstance(value, dict):
        for item in cast(Dict[str, Any], value).values():
            yield from _leaves(item)
    elif isinstance(value, list):
        for item in cast(List[Any], value):
            yield from _leaves(item)
    else:
        yield value


class ElasticSource(BaseSource):
    """
    Elasticsearch source connector.

    Supports:
    - Runtime parameter resolution in queries (Jinja2)
    - Scroll API for pagination
    - Job splitting per scroll page
    """

    # Hidden in API responses; of (username, password) only the password.
    secret_fields = ("auth", "api_key", "bearer_auth", "headers")

    def __init__(
        self,
        url: str,
        index: str,
        base_query: Dict[str, Any],
        scroll: str = "2m",
        size: int = 1000,
        auth: Optional[Tuple[str, str]] = None,
        verify_certs: bool = True,
        pit_keep_alive: str = DEFAULT_PIT_KEEP_ALIVE,
        **kwargs: Any,
    ):
        """
        Initialize Elasticsearch source.

        Args:
            url: Elasticsearch URL
            index: Index pattern to query
            base_query: Query DSL (supports Jinja2 templates)
            scroll: Scroll window duration
            size: Documents per scroll page
            auth: Optional (username, password) tuple
            verify_certs: Whether to verify SSL certificates
            pit_keep_alive: Lifetime of the point-in-time opened by ``split()``.
                Must outlive the gap between two consecutive worker fetches
                against it, not the whole execution — every search on a PIT
                extends its keep_alive. See :data:`DEFAULT_PIT_KEEP_ALIVE`.
            **kwargs: Additional Elasticsearch client params (``request_timeout``,
                ``api_key``, ``ca_certs``…); a name the client does not take raises
        """
        unknown = sorted(set(kwargs) - CLIENT_SETTINGS - PLAN_SETTINGS)
        if unknown:
            raise TypeError(
                f"elastic_source: unknown setting {', '.join(unknown)}; it takes its own "
                "parameters and those of the Elasticsearch client (request_timeout, api_key, "
                "ca_certs, …), with url= for hosts and auth=(user, password) for basic_auth"
            )
        config = {
            "url": url,
            "index": index,
            "base_query": base_query,
            "scroll": scroll,
            "size": size,
            "pit_keep_alive": pit_keep_alive,
            "auth": auth,
            "verify_certs": verify_certs,
            **kwargs,
        }
        _check_window_mode(config.get("window_mode", WINDOW_SNAPSHOT))
        _refuse_objects_in_terms(base_query)
        for name in ("docs_per_job", "max_slices", "size"):
            _check_positive_int(name, config.get(name))
        super().__init__(config)
        self._client: Optional[Elasticsearch] = None

    def connection_settings(self, config: Dict[str, Any]) -> Dict[str, Any]:
        """The arguments of the ``Elasticsearch`` client."""
        auth: Any = config.get("auth")
        if isinstance(auth, list):
            auth = tuple(cast(List[Any], auth))
        url = config["url"]
        verify_certs = config["verify_certs"]
        kwargs: Dict[str, Any] = {
            "hosts": [url],
            "basic_auth": auth,
            "verify_certs": verify_certs,
            **_client_settings(config),
        }
        if isinstance(kwargs.get("api_key"), list):  # (id, key), as JSON brought it
            kwargs["api_key"] = tuple(kwargs["api_key"])
        # Silence elastic_transport's "verify_certs=False is insecure"
        # SecurityWarning when cert verification is deliberately disabled on
        # an https cluster (ssl_show_warn is only valid on https URLs).
        if url.lower().startswith("https://") and not verify_certs:
            kwargs.setdefault("ssl_show_warn", False)
        return kwargs

    def disconnect(self) -> None:
        self._client = None

    def connection_only(self, params: Dict[str, Any]) -> "ElasticSource":
        """The same Elasticsearch and login with no index or query, its templates filled
        from ``params``. Raises ``ValueError`` for a missing one, or a URL without a port."""
        connection = {k: self.config[k] for k in ("url", "auth", "verify_certs")}
        connection.update(_client_settings(self.config))
        source = ElasticSource(
            index="", base_query={}, **parameter_resolver.resolve(connection, params)
        )
        source._get_client()  # connects to nothing, but refuses an address it cannot use
        return source

    def find_ids(
        self,
        index: str,
        field: str,
        query: Dict[str, Any],
        *,
        pit_id: Optional[str] = None,
        max_documents: int,
        timeout: float,
    ) -> FoundIds:
        """The values of ``field`` in every document of ``index`` that ``query`` matches.

        Nothing given here is rendered as a template. Read on one point in time, left open
        for :data:`DEFAULT_PIT_KEEP_ALIVE`: given back with the answer's ``query`` (its
        ``now`` fixed), it finds the same ids. ``_id`` is the document's own. Raises
        ``SourceError`` past ``max_documents``, or when ``timeout`` seconds were not enough.
        """
        ends = time.monotonic() + timeout

        def client() -> Elasticsearch:
            left = ends - time.monotonic()
            if left <= 0:
                raise SourceError(
                    "elasticsearch", f"Not done after {timeout:.0f} seconds; narrow the query", None
                )
            return self._get_client().options(request_timeout=left, max_retries=0)

        pit = pit_id
        if pit is None:
            query, moves = _fix_now(query)
            if moves:
                raise SourceError(
                    "elasticsearch",
                    "`now` in a query_string would find other records later: use a range query "
                    "for the dates",
                    None,
                )
            opened = client().open_point_in_time(index=index, keep_alive=DEFAULT_PIT_KEEP_ALIVE)
            pit = str(opened["id"])
        body: Dict[str, Any] = {
            "query": query,
            "_source": False,
            "sort": ["_shard_doc"],
            "track_total_hits": True,
            "pit": {"id": pit, "keep_alive": DEFAULT_PIT_KEEP_ALIVE},
        }
        if field != "_id":
            body["fields"] = [field]
        documents = values = without_id = 0
        ids: Dict[Tuple[str, Any], Any] = {}  # 1 and true are two values
        try:
            while True:
                # A body per request: the client writes its keyword arguments into it.
                hits = _search(client(), body=dict(body), size=FIND_IDS_PAGE)["hits"]
                if "search_after" not in body:
                    documents = int(hits["total"]["value"])
                    if documents > max_documents:
                        raise SourceError(
                            "elasticsearch",
                            f"{documents:,} documents match; at most {max_documents:,} can be "
                            "pushed at once, so narrow the query",
                            None,
                        )
                    body["track_total_hits"] = False
                for hit in hits["hits"]:
                    found = [hit["_id"]] if field == "_id" else list(_leaves(hit.get("fields")))
                    found = [value for value in found if value is not None]
                    without_id += not found
                    values += len(found)
                    for value in found:
                        ids.setdefault((type(value).__name__, value), value)
                if len(hits["hits"]) < FIND_IDS_PAGE:
                    break
                body["search_after"] = hits["hits"][-1]["sort"]
        except Exception:
            if pit_id is None:
                self.close_pit(pit)
            raise
        return FoundIds(pit, query, documents, list(ids.values()), values - len(ids), without_id)

    def close_pit(self, pit_id: str) -> None:
        """Close a point in time :meth:`find_ids` left open. Best effort: it expires."""
        client = self._get_client().options(request_timeout=CLOSE_SECONDS, max_retries=0)
        _close_pit(client, pit_id, "the PIT of an ID search")

    def _get_client(self) -> Elasticsearch:
        """Get or create Elasticsearch client."""
        if self._client is None:
            kwargs = self.connection_settings(self.config)

            def create_shared() -> Elasticsearch:
                # The client's default is 10: a step's other concurrent fetches would wait.
                pooled: Dict[str, Any] = {"connections_per_node": MAX_THREADS, **kwargs}
                return Elasticsearch(**pooled)

            shared = shared_client(self, kwargs, create_shared, lambda client: client.close())
            if shared is not None:
                return shared
            self._client = Elasticsearch(**kwargs)
        return self._client

    def fetch(self, runtime_params: Any, limit: Optional[int] = None) -> Records:
        """
        Fetch data from Elasticsearch (local mode).

        Args:
            runtime_params: Runtime parameters for query template
            limit: Optional limit for testing

        Returns:
            List of documents
        """
        resolved_config = self.resolve_parameters(runtime_params)

        if resolved_config is None:
            raise SourceError("elasticsearch", "No valid configuration resolved", None)

        client = self.filled(resolved_config)._get_client()

        path = _composite_path(resolved_config["base_query"])
        if path:
            return self._fetch_composite(client, resolved_config, path, limit)

        if "search_after" in resolved_config["base_query"] and not resolved_config.get("pit_id"):
            return self._fetch_search_after(client, resolved_config, limit)

        window = resolved_config.get("window")
        if window is not None and window.get("mode") == WINDOW_RANGE:
            return self._fetch_range_window(client, resolved_config, window, limit)

        pit_id = resolved_config.get("pit_id")
        if pit_id and window is not None:
            # Deterministic positional window (docs_per_job path): resume from this
            # job's ``search_after`` cursor and pull exactly ``size`` docs. Adjacent
            # windows share boundary cursors, so there is no overlap or gap.
            try:
                body = dict(resolved_config["base_query"])
                body["pit"] = {"id": pit_id, "keep_alive": _pit_keep_alive(resolved_config)}
                body.setdefault("sort", ["_shard_doc"])
                target = int(window["size"])
                search_after = window.get("search_after")
                out: List[Any] = []
                while len(out) < target:
                    page_body = dict(body)
                    if search_after is not None:
                        page_body["search_after"] = search_after
                    remaining = target - len(out)
                    page = _search(
                        client, body=page_body, size=min(resolved_config["size"], remaining)
                    )
                    hits = page["hits"]["hits"]
                    if not hits:
                        break
                    out.extend(_hit_record(h) for h in hits)
                    search_after = hits[-1]["sort"]
                    if limit and len(out) >= limit:
                        return out[:limit]
                return out[:target]
            except ApiError as e:
                raise SourceError("elasticsearch", f"Failed to fetch data: {e}", e)

        slice_spec = resolved_config.get("slice")
        if pit_id and slice_spec is not None:
            try:
                body = dict(resolved_config["base_query"])
                body["slice"] = slice_spec
                body["pit"] = {"id": pit_id, "keep_alive": _pit_keep_alive(resolved_config)}
                records: List[Any] = []
                search_after = None
                while True:
                    page_body = dict(body)
                    if search_after is not None:
                        page_body["search_after"] = search_after
                    page_body.setdefault("sort", ["_shard_doc"])
                    resp = _search(client, body=page_body, size=resolved_config["size"])
                    hits = resp["hits"]["hits"]
                    if not hits:
                        break
                    records.extend(_hit_record(h) for h in hits)
                    search_after = hits[-1]["sort"]
                    if limit and len(records) >= limit:
                        return records[:limit]
                return records
            except ApiError as e:
                raise SourceError("elasticsearch", f"Failed to fetch data: {e}", e)

        try:
            # Scroll through the whole job. ``size`` is the per-page batch
            # size, not a cap on the job — a single job fetches every matching
            # document. ``limit`` (test/preview only) caps the sample early.
            page_size = min(limit, resolved_config["size"]) if limit else resolved_config["size"]
            scroll = resolved_config["scroll"]

            if is_lookup(self):
                # A lookup from the pipeline's own code: usually one page, so ask without
                # a scroll (two requests more, and a cluster allows 500 open ones).
                page = _search(
                    client,
                    index=resolved_config["index"],
                    body=dict(resolved_config["base_query"]),
                    size=page_size,
                )
                hits = page["hits"]["hits"]
                if len(hits) < page_size or limit == page_size:
                    return [_hit_record(hit) for hit in hits]

            page = _search(
                client,
                index=resolved_config["index"],
                body=resolved_config["base_query"],
                scroll=scroll,
                size=page_size,
            )
            scroll_id = page["_scroll_id"]
            hits = page["hits"]["hits"]

            records = []
            while hits:
                records.extend(_hit_record(hit) for hit in hits)
                if limit and len(records) >= limit:
                    records = records[:limit]
                    break
                page = _complete(client.scroll(scroll_id=scroll_id, scroll=scroll))
                scroll_id = page["_scroll_id"]
                hits = page["hits"]["hits"]

            client.clear_scroll(scroll_id=scroll_id)
            return records

        except ApiError as e:
            raise SourceError("elasticsearch", f"Failed to fetch data: {e}", e)

    def _fetch_search_after(
        self, client: Any, resolved: Dict[str, Any], limit: Optional[int]
    ) -> Records:
        """Page a query that brings its own ``search_after`` cursor.

        Elasticsearch rejects ``search_after`` inside a scroll, so the default
        scroll path can't serve it. Resume from the given cursor and keep going
        with the last hit's ``sort`` until a page comes back empty.

        ponytail: no PIT, so the caller's ``sort`` must end in a unique
        tiebreaker (e.g. ``_doc`` or an id) or ties can repeat/skip across pages.
        """
        body = deepcopy(resolved["base_query"])
        if not body.get("sort"):
            raise SourceError(
                "elasticsearch",
                "'search_after' needs a 'sort' in the query; it is the cursor's key.",
                None,
            )
        body["size"] = min(limit, resolved["size"]) if limit else resolved["size"]
        records: Records = []
        try:
            while True:
                page = _search(client, index=resolved["index"], body=body)
                hits = page["hits"]["hits"]
                if not hits:
                    return records
                records.extend(_hit_record(h) for h in hits)
                if limit and len(records) >= limit:
                    return records[:limit]
                body["search_after"] = hits[-1]["sort"]
        except ApiError as e:
            raise SourceError("elasticsearch", f"Failed to fetch data: {e}", e)

    def _composite_request(
        self, resolved: Dict[str, Any], path: Tuple[str, ...], size: Optional[int] = None
    ) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        """Build the composite search body; return ``(body, composite_spec)``.

        Other aggregations are pruned from the request (their results are never
        read). The composite's page size is ``size``, else its own, else the
        source's ``size`` (Elasticsearch would default to 10).
        """
        body = deepcopy(resolved["base_query"])
        # In the body, not as ``size=``: the 8.x client copies kwargs into the
        # body dict we reuse across pages, so page 2 would send ``size`` twice.
        body["size"] = 0
        if resolved.get("pit_id"):
            body["pit"] = {"id": resolved["pit_id"], "keep_alive": _pit_keep_alive(resolved)}
        aggs = _sub_aggs(body)
        dropped = _prune_to_path(aggs, path)
        if dropped:
            logger.info(
                "elastic composite: ignoring non-composite aggregations %s",
                dropped,
                extra={"event": "source_aggs_ignored"},
            )
        node: Dict[str, Any] = aggs
        for name in path[:-1]:
            node = _sub_aggs(node[name])
        composite = node[path[-1]]["composite"]
        if size:
            composite["size"] = size
        else:
            composite.setdefault("size", resolved["size"])
        return body, composite

    @staticmethod
    def _composite_page(
        client: Any, resolved: Dict[str, Any], body: Dict[str, Any], path: Tuple[str, ...]
    ) -> Tuple[List[Any], Any]:
        """Run one composite request; return ``(buckets, after_key)``."""
        # A search on a PIT must not name the index: the PIT holds it.
        target = {} if "pit" in body else {"index": resolved["index"]}
        try:
            resp = _search(client, body=body, **target)
        except ApiError as e:
            raise SourceError("elasticsearch", f"Failed to fetch data: {e}", e)
        agg: Any = resp.get("aggregations", {})
        for name in path:
            if not isinstance(agg, dict) or name not in agg:
                raise SourceError(
                    "elasticsearch",
                    f"Composite aggregation '{'/'.join(path)}' not found in the "
                    f"response at '{name}'. Only single-bucket parents "
                    "(filter, nested, global, ...) are supported, not terms/range. "
                    "Make the parent a source of the composite instead.",
                    None,
                )
            agg = cast(Dict[str, Any], agg)[name]
        found = cast(Dict[str, Any], agg)
        return found.get("buckets", []), found.get("after_key")

    def _fetch_composite(
        self, client: Any, resolved: Dict[str, Any], path: Tuple[str, ...], limit: Optional[int]
    ) -> Records:
        """Read a composite aggregation; one record per bucket.

        Buckets live in ``aggregations``, not ``hits``, so the hit-based paths
        would return nothing (or raw docs) for such a query. The composite may sit
        under single-bucket parents (``filter``, ``nested``, ...). The top-level
        hit ``size`` is forced to 0.

        A sub-source planned by ``split()`` carries ``composite_page`` and reads
        exactly that one page. Otherwise every page is walked via ``after_key``
        and held in memory — use ``docs_per_job`` to bound that.
        """
        page_spec = resolved.get("composite_page")
        body, composite = self._composite_request(
            resolved, path, page_spec["size"] if page_spec else None
        )
        if page_spec:
            if page_spec["after"] is not None:
                composite["after"] = page_spec["after"]
            buckets, _ = self._composite_page(client, resolved, body, path)
            paged: Records = [wrap_as_record(b) for b in buckets]
            return paged[:limit] if limit else paged

        records: Records = []
        pages = 0
        while True:
            buckets, after_key = self._composite_page(client, resolved, body, path)
            pages += 1
            records.extend(wrap_as_record(b) for b in buckets)
            logger.debug(
                "elastic composite page %d: %d buckets",
                pages,
                len(buckets),
                extra={"event": "source_page"},
            )
            if limit and len(records) >= limit:
                return records[:limit]
            if not buckets or not after_key:
                logger.info(
                    "elastic composite '%s': %d buckets in %d pages",
                    "/".join(path),
                    len(records),
                    pages,
                    extra={"event": "source_planned", "source_type": "elastic", "pages": pages},
                )
                return records
            composite["after"] = after_key

    def _split_composite(
        self, client: Any, resolved: Dict[str, Any], path: Tuple[str, ...], page_size: int
    ) -> Iterator["ElasticSource"]:
        """Yield one sub-source per composite page of ``page_size`` buckets.

        ``resolved`` holds the ``pit_id`` every page is planned and read on: a page is
        "the next ``page_size`` buckets after this key", so on the live index a bucket
        that appeared in between pushed one off the end of its page, read by no job.
        A single page needs no such position: that job is ``self``.

        The scan keeps only each page's ``after_key`` — sub-aggregations are
        stripped so it stays cheap — and workers re-read their own page. Jobs
        are yielded as the scan advances, so neither side holds all buckets.
        """
        body, composite = self._composite_request(resolved, path, page_size)
        node: Dict[str, Any] = _sub_aggs(body)
        for name in path[:-1]:
            node = _sub_aggs(node[name])
        node[path[-1]].pop("aggs", None)
        node[path[-1]].pop("aggregations", None)

        cursor = composite.get("after")
        pages = 0
        while True:
            buckets, after_key = self._composite_page(client, resolved, body, path)
            if not buckets:
                break
            last = len(buckets) < page_size or not after_key
            if last and not pages:
                pages = 1
                yield self
                break
            sub = self._sub_source(resolved)
            sub.config["composite_page"] = {"after": literal(cursor), "size": page_size}
            pages += 1
            yield sub
            if last:
                break
            cursor = composite["after"] = after_key
        logger.info(
            "elastic composite '%s': planned %d jobs",
            "/".join(path),
            pages,
            extra={"event": "source_planned", "source_type": "elastic", "jobs_planned": pages},
        )

    def _count_documents(self, client: Any, resolved: Dict[str, Any]) -> int:
        """Return how many documents the base query matches (metadata only)."""
        return self._count(client, resolved, _matching(resolved.get("base_query") or {}))

    @staticmethod
    def _count(client: Any, resolved: Dict[str, Any], matching: Dict[str, Any]) -> int:
        """How many documents match ``matching`` (:func:`_matching`)."""
        index = resolved["index"]
        if len(matching) == 1:
            return int(_complete(client.count(index=index, body=matching)).get("count", 0))
        # _count takes neither runtime_mappings (a field it does not know matches nothing,
        # without an error) nor min_score.
        body = {**matching, "track_total_hits": True}
        return int(_search(client, index=index, body=body, size=0)["hits"]["total"]["value"])

    def _fetch_range_window(
        self,
        client: Elasticsearch,
        resolved: Dict[str, Any],
        window: Dict[str, Any],
        limit: Optional[int],
    ) -> Records:
        """Fetch one range window with a PIT opened just for this job.

        Nothing is shared with the plan or with other jobs: an Elasticsearch restart
        or a long worker stall costs only the jobs in flight, and re-running a failed
        job just works. The price is that jobs no longer see one snapshot — documents
        indexed or deleted while the execution runs show up or not depending on when
        their window is read.
        """
        field, order = window["field"], window["order"]
        base = dict(resolved["base_query"])
        user_query: Dict[str, Any] = base.get("query") or {"match_all": {}}
        if window.get("missing"):  # the documents with no value for the sort field
            base["query"] = _missing_query(user_query, field)
        else:
            after, upto = window.get("after"), window.get("upto")
            clause = _range_clause(field, order, after, upto, window.get("format"))
            base["query"] = _and(user_query, clause)
        page_size = int(resolved["size"])
        pit_id: Optional[str] = None
        try:
            pit_id = client.open_point_in_time(
                index=resolved["index"], keep_alive=RANGE_JOB_PIT_KEEP_ALIVE
            )["id"]
            base["pit"] = {"id": pit_id, "keep_alive": RANGE_JOB_PIT_KEEP_ALIVE}
            out: List[Any] = []
            search_after: Any = None
            while True:
                page_body = dict(base)
                if search_after is not None:
                    page_body["search_after"] = search_after
                page = _search(client, body=page_body, size=page_size)
                hits = page["hits"]["hits"]
                if not hits:
                    return out
                out.extend(_hit_record(h) for h in hits)
                search_after = hits[-1]["sort"]
                if limit and len(out) >= limit:
                    return out[:limit]
        except (ApiError, TransportError) as e:
            raise SourceError("elasticsearch", f"Failed to fetch data: {e}", e)
        finally:
            if pit_id:
                _close_pit(client, pit_id, "PIT for a range window")

    def _split_range_windows(
        self, client: Elasticsearch, resolved: Dict[str, Any], count: int
    ) -> Iterator["ElasticSource"]:
        """Plan ``window_mode="range"`` jobs: value ranges of the first sort key.

        The windows' edges come from histogram counts of the sort field when it is
        numeric or a date (:meth:`_histogram_boundaries`: a few aggregation requests),
        else from one pre-scan of every document's sort key under a short PIT
        (:meth:`_scan_boundaries`: one request per ``size`` documents). Either way a
        window is ``(edge[k-1], edge[k]]`` and the windows cover the whole axis, so
        every document with a value lands in exactly one; documents sharing a value at
        an edge all land in one window, so windows are approximately, not exactly,
        ``docs_per_job`` big.

        A range matches no document that lacks the field, so those get one more job of
        their own (``window["missing"]``), and the windows are sized on the rest.
        """
        field, order = _first_sort_key(resolved["base_query"])
        docs_per_job = int(resolved["docs_per_job"])
        max_slices = int(resolved.get("max_slices", 1024))
        if min(ceil(count / docs_per_job), max_slices) <= 1:
            yield self  # one job, no range: it reads every document
            return
        if "search_after" in resolved["base_query"]:
            raise SourceError(
                "elasticsearch",
                'window_mode="range" cannot start at base_query["search_after"]: put the '
                'cursor in the query as a range, or use window_mode="snapshot"',
                None,
            )
        started = time.monotonic()
        self._check_one_value_each(client, resolved, field)
        types = self._types_of(client, resolved, field)
        dates = bool(types) and types <= _DATE_TYPES
        if len(types) > 1 and dates:
            # One index sorts by milliseconds and the other by nanoseconds.
            resolved = _with_sort_options(resolved, field, order, numeric_type="date_nanos")
        missing = self._count_missing(client, resolved, field)
        present = count - missing
        if not present:
            self._check_sort_field_mapped(resolved["index"], field, types)
        num_windows, window_size = _windows(present, docs_per_job, max_slices)
        if num_windows <= 1:
            yield self
            return
        planned = self._histogram_boundaries(
            client, resolved, field, order, types, window_size, num_windows
        )
        date_format: Optional[str] = None
        if planned.boundaries is None:
            scanned = resolved
            if dates:
                date_format = _DATE_EDGE_FORMAT
                scanned = _with_sort_options(resolved, field, order, format=date_format)
            boundaries = self._scan_boundaries(client, scanned, field, window_size, num_windows)
            boundaries = _fitting_edges(boundaries, types, field)
            method, requests = "scan", planned.requests + ceil(present / int(resolved["size"]))
            if boundaries and not self._count_window(
                client, resolved, field, order, boundaries[-1], date_format
            ):
                # The last edge was the field's last value: the window after it was empty.
                boundaries.pop()
            requests += 1
        else:
            boundaries = _fitting_edges(planned.boundaries, types, field)
            method, requests = "histogram", planned.requests
        requests += 3  # the field's type, its values, and the documents without it
        took = round(time.monotonic() - started, 3)
        logger.info(
            "Planned %d range windows on %s by %s in %.1fs (%d requests)",
            len(boundaries) + 1,
            field,
            method,
            took,
            requests,
            extra={
                "event": "range_windows_planned",
                "method": method,
                "fallback_reason": planned.reason,
                "windows": len(boundaries) + 1,
                "missing_docs": missing,
                "requests": requests,
                "duration_seconds": took,
            },
        )
        if missing > 2 * docs_per_job:
            logger.warning(
                "%d documents have no %s: one job reads them all (docs_per_job is %d)",
                missing,
                field,
                docs_per_job,
                extra={"event": "range_missing_sort_field", "missing_docs": missing},
            )
        edges: List[Any] = [None, *boundaries, None]
        for after, upto in zip(edges[:-1], edges[1:]):
            sub = self._sub_source(resolved)
            sub.config["window"] = {
                "mode": WINDOW_RANGE,
                "field": field,
                "order": order,
                "after": literal(after),
                "upto": literal(upto),
                **({"format": date_format} if date_format else {}),
            }
            yield sub
        if missing:
            sub = self._sub_source(resolved)
            sub.config["window"] = {
                "mode": WINDOW_RANGE,
                "field": field,
                "order": order,
                "missing": True,
            }
            yield sub

    @staticmethod
    def _types_of(client: Elasticsearch, resolved: Dict[str, Any], field: str) -> "frozenset[str]":
        """The types ``field`` is mapped as in the queried indices."""
        runtime = resolved["base_query"].get("runtime_mappings")
        extra: Dict[str, Any] = {"runtime_mappings": runtime} if runtime else {}
        try:
            caps = _body(client.field_caps(index=resolved["index"], fields=field, **extra))
        except ApiError:
            return frozenset()  # not allowed to ask: planned by the scan
        return _field_types(caps, field)

    @staticmethod
    def _check_one_value_each(client: Elasticsearch, resolved: Dict[str, Any], field: str) -> None:
        """Refuse a sort field that holds arrays: a range matches a document by any of its
        values, so every window holding one of them read the document."""
        base_query = resolved["base_query"]
        body = {
            **_matching(base_query, _and(base_query.get("query"), {"exists": {"field": field}})),
            "size": 0,
            "track_total_hits": True,
            "aggs": {"values": {"value_count": {"field": field}}},
        }
        try:
            answer = _search(client, index=resolved["index"], body=body)
        except ApiError:
            return  # not a field that can be aggregated: its sort fails below, saying so
        documents, values = answer["hits"]["total"]["value"], answer["aggregations"]["values"]
        if values["value"] > documents:
            raise SourceError(
                "elasticsearch",
                f'window_mode="range": {field!r} holds more than one value in some documents, '
                "and a document would be read once per window that holds one of them; sort by "
                'a field with one value, or use window_mode="snapshot"',
                None,
            )

    @staticmethod
    def _check_sort_field_mapped(index: str, field: str, types: "frozenset[str]") -> None:
        """No document has the sort field: if it is not mapped either, every job would
        fail on its sort ("No mapping found"), so planning fails instead, as snapshot does.
        """
        if not types:
            raise SourceError(
                "elasticsearch",
                f'window_mode="range": the sort field {field!r} is not mapped in {index!r}',
                None,
            )

    def _count_window(
        self,
        client: Elasticsearch,
        resolved: Dict[str, Any],
        field: str,
        order: str,
        after: Any,
        date_format: Optional[str],
    ) -> int:
        """How many of the query's documents sort after ``after`` (the last window)."""
        base_query = resolved["base_query"]
        clause = _range_clause(field, order, after, None, date_format)
        query = _and(base_query.get("query"), clause)
        return self._count(client, resolved, _matching(base_query, query))

    def _count_missing(self, client: Elasticsearch, resolved: Dict[str, Any], field: str) -> int:
        """How many of the query's documents have no value for ``field``."""
        base_query = resolved["base_query"]
        query = _missing_query(base_query.get("query") or {"match_all": {}}, field)
        return self._count(client, resolved, _matching(base_query, query))

    def _scan_boundaries(
        self,
        client: Elasticsearch,
        resolved: Dict[str, Any],
        field: str,
        window_size: int,
        num_windows: int,
    ) -> List[Any]:
        """Window edges from a pre-scan of the sort keys under a short PIT, in sort order.

        The key's value at every ``window_size``-th document; equal neighbours merged.
        Only documents with a value for ``field`` are scanned: the others (sorted last)
        have no value to cut at, and their own job reads them. The PIT is closed before
        returning.
        """
        with_value = _and(resolved["base_query"].get("query"), {"exists": {"field": field}})
        resolved = {**resolved, "base_query": {**resolved["base_query"], "query": with_value}}
        pit_id = client.open_point_in_time(
            index=resolved["index"], keep_alive=_pit_keep_alive(resolved)
        )["id"]
        try:
            cursors = self._scan_window_cursors(client, resolved, pit_id, window_size, num_windows)
        finally:
            _close_pit(client, pit_id, "the planning PIT")
        boundaries: List[Any] = []
        for cursor in cursors[1:]:  # cursors[0] is None: window 0 starts at the beginning
            value = cursor[0]
            if not boundaries or value != boundaries[-1]:
                boundaries.append(value)
        return boundaries

    def _histogram_boundaries(
        self,
        client: Elasticsearch,
        resolved: Dict[str, Any],
        field: str,
        order: str,
        types: "frozenset[str]",
        window_size: int,
        num_windows: int,
    ) -> "_PlannedEdges":
        """Window edges from histogram counts of ``field``, in sort order.

        ``boundaries`` is None (with the ``reason``) when the field is not numeric or a
        date, has no values, or the cluster refuses the aggregation: the caller scans.

        One request finds the field's min/max, one buckets the range into
        ``HISTOGRAM_BUCKETS`` equal-width buckets; then up to ``HISTOGRAM_REFINE_ROUNDS``
        requests split, all at once, every bucket that alone holds more than a window.
        Walking the buckets in value order, an edge goes after the bucket that brings
        the running count to ``window_size``. Edges sit on bucket edges, so the windows
        are exact partitions of the axis whatever the bucket counts.
        """
        index = resolved["index"]
        planned = _PlannedEdges()
        try:
            if not types or not types <= HISTOGRAM_FIELD_TYPES:
                planned.reason = f"field type {'/'.join(sorted(types)) or 'unknown'}"
                return planned
            integer = types <= INTEGER_FIELD_TYPES
            matching = _matching(resolved["base_query"])

            def aggregate(aggs: Dict[str, Any]) -> Dict[str, Any]:
                planned.requests += 1
                body = {**matching, "size": 0, "track_total_hits": False, "aggs": aggs}
                return cast(Dict[str, Any], _search(client, index=index, body=body)["aggregations"])

            bounds = aggregate({"lo": {"min": {"field": field}}, "hi": {"max": {"field": field}}})
            lo, hi = bounds["lo"]["value"], bounds["hi"]["value"]
            if lo is None or hi is None:
                planned.reason = "no values"
                return planned
            interval = _bucket_width(hi - lo + (1 if integer else 0), HISTOGRAM_BUCKETS, integer)
            top = aggregate(
                {"h": {"histogram": {"field": field, "interval": interval, "min_doc_count": 1}}}
            )
            buckets = _histogram_buckets(top["h"]["buckets"], interval, None, None, integer)
            for _ in range(HISTOGRAM_REFINE_ROUNDS):
                heavy = [b for b in buckets if b.count > window_size and _can_split(b, integer)]
                if not heavy:
                    break
                split: Dict[Tuple[float, float], List[_Bucket]] = {}
                # A request holds each heavy bucket's range plus at least 2 sub-buckets:
                # at most HISTOGRAM_BUCKETS // 3 of them per request stays under the cap.
                step = HISTOGRAM_BUCKETS // 3
                for chunk in (heavy[i : i + step] for i in range(0, len(heavy), step)):
                    per = max(2, HISTOGRAM_BUCKETS // len(chunk) - 1)
                    sub = _bucket_width(max(b.hi - b.lo for b in chunk), per, integer)
                    ranges = [{"from": b.lo, "to": b.hi} for b in chunk]
                    hist = {"histogram": {"field": field, "interval": sub, "min_doc_count": 1}}
                    refined = aggregate(
                        {"r": {"range": {"field": field, "ranges": ranges}, "aggs": {"h": hist}}}
                    )["r"]["buckets"]
                    for b, r in zip(chunk, sorted(refined, key=lambda r: r["from"])):
                        raw = r["h"]["buckets"]
                        parts = _histogram_buckets(raw, sub, b.lo, b.hi, integer)
                        # Narrower than a float field's precision, the range that splits a
                        # bucket finds none of its documents: keep the bucket.
                        if sum(p.count for p in parts) >= b.count:
                            split[(b.lo, b.hi)] = parts
                buckets = [nb for b in buckets for nb in split.get((b.lo, b.hi), [b])]
        except (ApiError, TransportError) as e:
            planned.reason = f"aggregation refused: {type(e).__name__}"
            return planned

        planned.boundaries = _cut_buckets(buckets, window_size, num_windows, order, integer)
        return planned

    def split(self, runtime_params: Dict[str, Any]) -> Iterator["ElasticSource"]:
        """:meth:`_split`, with an Elasticsearch error during planning a ``SourceError``.

        It was the client's own exception (``NotFoundError(…, meta=ApiResponseMeta(…))``
        for a missing index), which ``job_retry`` and step retries do not match.
        """
        try:
            yield from self._split(runtime_params)
        except (ApiError, TransportError) as e:
            raise SourceError("elasticsearch", f"Failed to plan jobs: {e}", e) from e

    def _split(self, runtime_params: Dict[str, Any]) -> Iterator["ElasticSource"]:
        """Open a PIT and yield one narrowed source per job.

        Two planning strategies:

        - ``docs_per_job`` set → **deterministic positional windows**. Job count
          is ``num_windows = min(ceil(count / docs_per_job), max_slices)`` and
          each job holds ~``ceil(count / num_windows)`` *consecutive* docs (so
          ``docs_per_job=1`` gives exactly one doc per job, no empty jobs). The
          windows are cut by one ``search_after`` pre-scan of the sort keys, so
          this scales past ``index.max_result_window`` unlike ``from``/``size``.
        - ``docs_per_job`` unset → legacy **sliced scroll** with ``num_slices``
          (config, default 1). Elastic hash-partitions docs across slices, so
          slice sizes are uneven — fine for parallelism, not for exact sizing.

        No documents are fetched here — the query is counted first, so a query
        matching no documents yields no jobs. A single job yields ``self``.
        """
        resolved = self.resolve_parameters(runtime_params) or self.config
        # Not for `yield self`: one job reads one point in time anyway.
        resolved = _with_fixed_now(resolved)
        path = _composite_path(resolved["base_query"])
        source = self.filled(resolved)
        if path:
            if int(resolved.get("num_slices") or 1) > 1:
                logger.warning(
                    "elastic source: num_slices is ignored for composite aggregations",
                    extra={"event": "source_option_ignored"},
                )
            docs_per_job = int(resolved.get("docs_per_job") or 0)
            if docs_per_job:
                client = source._get_client()
                yield from self._split_on_pit(
                    client,
                    resolved,
                    lambda on_pit: self._split_composite(client, on_pit, path, docs_per_job),
                )
            else:
                yield self  # one job pages the whole aggregation into memory
            return
        client = source._get_client()
        count = self._count_documents(client, resolved)
        if count == 0:
            return

        for name in ("docs_per_job", "max_slices", "size"):  # templates, resolved
            _check_positive_int(name, resolved.get(name))
        docs_per_job = int(resolved.get("docs_per_job") or 0)
        _check_window_mode(resolved.get("window_mode", WINDOW_SNAPSHOT))  # a template, resolved
        if docs_per_job and resolved.get("window_mode") == WINDOW_RANGE:
            yield from self._split_range_windows(client, resolved, count)
            return
        if docs_per_job:
            max_slices = int(resolved.get("max_slices", 1024))
            if min(ceil(count / docs_per_job), max_slices) <= 1:
                yield self
                return
            yield from self._split_on_pit(
                client,
                resolved,
                lambda on_pit: self._split_snapshot(client, on_pit, docs_per_job, max_slices),
            )
            return

        num_slices = int(resolved.get("num_slices", 1))
        if num_slices <= 1:
            yield self
            return

        def slices(on_pit: Dict[str, Any]) -> Iterator["ElasticSource"]:
            for i in range(num_slices):
                sub = self._sub_source(on_pit)
                sub.config["slice"] = {"id": i, "max": num_slices}
                yield sub

        yield from self._split_on_pit(client, resolved, slices)

    def _split_on_pit(
        self,
        client: Elasticsearch,
        resolved: Dict[str, Any],
        plan: Callable[[Dict[str, Any]], Iterator["ElasticSource"]],
    ) -> Iterator["ElasticSource"]:
        """Jobs that all read one new PIT; ``plan`` gets ``resolved`` with its ``pit_id``.

        The jobs share the PIT and nothing knows which one is the last to read it, so it is
        left to expire. When no job got it (no documents, one job, a failed plan) it is
        closed here instead of holding its segments for ``pit_keep_alive``.
        """
        pit_id = client.open_point_in_time(
            index=resolved["index"], keep_alive=_pit_keep_alive(resolved)
        )["id"]
        used = False
        try:
            for sub in plan({**resolved, "pit_id": pit_id}):
                if sub is not self:
                    sub.config["pit_id"] = pit_id
                    used = True
                yield sub
        finally:
            if not used:
                _close_pit(client, pit_id, "a PIT no job was given")

    def _split_snapshot(
        self, client: Any, resolved: Dict[str, Any], docs_per_job: int, max_slices: int
    ) -> Iterator["ElasticSource"]:
        """Windows of ``docs_per_job`` documents, by position in the PIT.

        Sized by a count on the PIT itself: documents that became visible between a count
        of the index and the PIT were past the last window, so others were read by no job.
        """
        body: Dict[str, Any] = {
            **_matching(resolved["base_query"]),
            "pit": {"id": resolved["pit_id"], "keep_alive": _pit_keep_alive(resolved)},
            "track_total_hits": True,
        }
        count = int(_search(client, body=body, size=0)["hits"]["total"]["value"])
        if not count:
            return
        num_windows, window_size = _windows(count, docs_per_job, max_slices)
        if num_windows <= 1:
            yield self
            return
        cursors = self._scan_window_cursors(
            client, resolved, resolved["pit_id"], window_size, num_windows
        )
        for start in cursors:
            sub = self._sub_source(resolved)
            sub.config["window"] = {"search_after": literal(start), "size": window_size}
            yield sub

    def _sub_source(self, resolved: Dict[str, Any]) -> "ElasticSource":
        """Build a narrowed child source carrying the parent's connection config."""
        return ElasticSource(
            url=resolved["url"],
            index=resolved["index"],
            base_query=resolved["base_query"],
            scroll=resolved["scroll"],
            size=resolved["size"],
            auth=resolved.get("auth"),
            verify_certs=resolved["verify_certs"],
            pit_keep_alive=_pit_keep_alive(resolved),
            **_client_settings(resolved),
        )

    def _scan_window_cursors(
        self,
        client: Any,
        resolved: Dict[str, Any],
        pit_id: str,
        window_size: int,
        num_windows: int,
    ) -> List[Any]:
        """Return the ``search_after`` start cursor for each of ``num_windows`` windows.

        One O(count) pass over the sort keys (``_source: false``), recording the
        cursor at every ``window_size``-th doc. Window 0 starts at the beginning
        (``None``); window k starts after the last doc of window k-1.

        ponytail: single pre-scan is O(count); the alternative (each job doing
        ``from = k*window_size``) hits ``index.max_result_window`` past ~10k docs.
        """
        base = dict(resolved["base_query"])
        base["pit"] = {"id": pit_id, "keep_alive": _pit_keep_alive(resolved)}
        base.setdefault("sort", ["_shard_doc"])
        base["_source"] = False
        page_size = int(resolved["size"])
        cursors: List[Any] = [None]  # window 0 starts at the beginning
        seen = 0
        search_after = None
        while len(cursors) < num_windows:
            page = dict(base)
            if search_after is not None:
                page["search_after"] = search_after
            hits = _search(client, body=page, size=page_size)["hits"]["hits"]
            if not hits:
                break
            for h in hits:
                seen += 1
                search_after = h["sort"]
                if seen % window_size == 0 and len(cursors) < num_windows:
                    cursors.append(h["sort"])
        return cursors

    def health_check(self) -> bool:
        """Check Elasticsearch cluster health."""
        try:
            client = self._get_client()
            health = client.cluster.health()
            return health["status"] in ["green", "yellow"]
        except Exception as exc:
            return log_unhealthy(logger, "Elasticsearch source", exc)


def elastic_source(
    url: str,
    index: str,
    base_query: Dict[str, Any],
    scroll: str = "2m",
    size: int = 1000,
    auth: Optional[Tuple[str, str]] = None,
    verify_certs: bool = True,
    docs_per_job: Optional[int] = None,
    max_slices: int = 1024,
    pit_keep_alive: str = DEFAULT_PIT_KEEP_ALIVE,
    window_mode: str = WINDOW_SNAPSHOT,
    retry: Optional[RetryConfig] = None,
    **kwargs: Any,
) -> ElasticSource:
    """
    Factory function for Elasticsearch source.

    Example:
        >>> source = elastic_source(
        ...     url="https://elastic:9200",
        ...     index="logs-*",
        ...     base_query={
        ...         "query": {
        ...             "range": {
        ...                 "@timestamp": {
        ...                     "gte": "{{ start_time }}",
        ...                     "lte": "{{ end_time }}"
        ...                 }
        ...             }
        ...         }
        ...     },
        ...     scroll="2m",
        ...     size=1000
        ... )

        To split the query across the worker pool, pass ``docs_per_job`` — the
        manager counts matches and dispatches ``ceil(count / docs_per_job)``
        jobs (capped by ``max_slices``, default 1024). Each job holds a
        *deterministic, consecutive* window of that many docs, so
        ``docs_per_job=1`` gives exactly one doc per job with no empty jobs.
        Windows are cut by a single ``search_after`` pre-scan of the sort keys,
        so this scales past ``index.max_result_window``:

        >>> source = elastic_source(
        ...     url="https://elastic:9200",
        ...     index="logs-*",
        ...     base_query={"query": {"match_all": {}}},
        ...     docs_per_job=1000,
        ... )

    A composite aggregation is split by ``docs_per_job`` too, one page of buckets per
    job, all read from one point-in-time (see ``pit_keep_alive`` below).

    Window modes (``docs_per_job`` only):

        ``window_mode="snapshot"`` (default) reads every job from one point-in-time
        opened at planning, so the whole execution sees the index as it was when it
        started. The price: that PIT is shared state. An Elasticsearch restart
        or a worker stall longer than ``pit_keep_alive`` destroys it and every
        remaining job fails with "No search context found".

        ``window_mode="range"`` cuts the result set into value ranges of the first
        ``sort`` key and each job opens its own short PIT. An Elasticsearch restart
        fails only the jobs in flight (re-run them with
        ``POST /executions/{id}/retry-failed``), and there is no long-lived PIT to
        expire — use it for long runs. Trade-offs: documents indexed or deleted
        while the run is in progress may or may not appear, and documents sharing a
        boundary value stay together, so job sizes are only approximately
        ``docs_per_job``. When that field is numeric or a date, planning takes a
        few aggregation requests (histogram counts), not a scan of every
        document; other fields (keyword) fall back to the scan. Documents
        without the sort field match no range: one more job reads them. Requires
        ``base_query["sort"]`` to start with a field:

        >>> source = elastic_source(
        ...     url="https://elastic:9200",
        ...     index="logs-*",
        ...     base_query={"query": {"match_all": {}}, "sort": [{"@timestamp": "asc"}]},
        ...     docs_per_job=1000,
        ...     window_mode="range",
        ... )

    Note:
        The PIT that ``split()`` opens lives for ``pit_keep_alive`` (default
        ``"30m"``), independent of ``scroll``. Workers search that PIT as their
        jobs are dispatched, so a value shorter than the gap between two
        consecutive fetches (a very low rate_limit, or workers stopped for a
        while) expires it mid-execution and the remaining jobs fail with
        ``ApiError(503, 'search_phase_execution_exception')`` / "No search
        context found". Raise it for such executions; every search on the PIT
        extends the window, so it need not span the whole run.

        ``docs_per_job=1`` produces one job per matched document. On large
        result sets that is a very large number of jobs (each its own Kafka
        message, DB row, and ES query) — use a larger ``docs_per_job`` unless
        per-document isolation is truly required.

    ``retry`` (a :class:`RetryConfig`) retries a failed fetch inside the job. Other
    keyword arguments go to the Elasticsearch client (``request_timeout``, ``api_key``…).
    """
    return ElasticSource(
        url=url,
        index=index,
        base_query=base_query,
        scroll=scroll,
        size=size,
        auth=auth,
        verify_certs=verify_certs,
        docs_per_job=docs_per_job,
        max_slices=max_slices,
        pit_keep_alive=pit_keep_alive,
        window_mode=window_mode,
        **kwargs,
    ).with_retry(retry)
