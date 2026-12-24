"""Archaeologist: find a push pipeline's records in Elasticsearch, look at them, run them.

The search runs here because the manager has the logins: a source is named, and only its
address and login are used. A search leaves its point in time open and answers with what a
run needs to read exactly the same IDs again, so nothing is kept on the manager.
"""

import hashlib
import inspect
import json
import logging
import os
import sys
import time
from functools import partial
from typing import (
    Any,
    Callable,
    Dict,
    Iterator,
    List,
    NamedTuple,
    NoReturn,
    Optional,
    Set,
    Tuple,
    cast,
)

from elastic_transport import TransportError
from elasticsearch import ApiError
from fastapi import APIRouter, HTTPException

from reflowfy.contracts import FoundRecords, SearchableSources
from reflowfy.core.exceptions import SourceError
from reflowfy.core.push_pipeline import RECORDS_PARAM, PushPipeline
from reflowfy.core.registry import pipeline_registry
from reflowfy.core.run_reason import merge_reasons
from reflowfy.core.secrets import (
    mask_error_text,
    mask_url_password,
    mask_url_passwords_in_text,
)
from reflowfy.reflow_manager.database import DBRoute
from reflowfy.reflow_manager.schemas import (
    RunFoundRecordsRequest,
    RunPipelineRequest,
    SearchRequest,
)
from reflowfy.sources.elastic import ElasticSource, FoundIds

logger = logging.getLogger(__name__)

router = APIRouter(route_class=DBRoute)

#: The most documents one search may match: a run holds all their IDs in memory.
MAX_DOCUMENTS = 200_000
#: Under the API's MANAGER_TIMEOUT_SECONDS (30): it would give up on a run that then starts.
SEARCH_SECONDS = 20.0
SAMPLES = 10
#: DEFAULT_PIT_KEEP_ALIVE, as the console says it.
KEPT_MINUTES = 30


class Searchable(NamedTuple):
    """An Elasticsearch a search can name."""

    kind: str
    own_index: str
    source: ElasticSource  # its address and login only


def enabled() -> bool:
    """``ARCHAEOLOGIST_ENABLED``: on unless set to false. Whoever may use the console can
    see the IDs of any index the sources' logins can read."""
    return os.getenv("ARCHAEOLOGIST_ENABLED", "true").strip().lower() not in ("false", "0", "no")


def _is_a_source_function(fn: Any) -> bool:
    """A function that can be called with nothing, and says it returns a source or names
    ``elastic_source`` or ``ElasticSource``."""
    if not inspect.isfunction(fn) or inspect.iscoroutinefunction(fn):
        return False
    optional = (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
    for parameter in inspect.signature(fn).parameters.values():
        if parameter.default is parameter.empty and parameter.kind not in optional:
            return False
    return _says_it_returns_one(fn) or bool(
        {"elastic_source", "ElasticSource"} & set(fn.__code__.co_names)
    )


def _says_it_returns_one(fn: Any) -> bool:
    returns: Any = fn.__annotations__.get("return")
    said = str(getattr(returns, "__name__", returns)).rpartition(".")[2]
    return said in ("BaseSource", "ElasticSource")


class NotAnnotated(TypeError):
    """A function of ``sources/`` with no ``-> BaseSource``. It is not called to find out:
    that could do anything, reading a whole index included."""


def _made_by(fn: Any) -> Any:
    if not _says_it_returns_one(fn):
        raise NotAnnotated("annotate it -> BaseSource")
    return fn()


class _Candidate(NamedTuple):
    """Something that may be an Elasticsearch source."""

    name: str
    kind: str
    where: str
    make: Callable[[], Any]
    params: Callable[[], Any]  # what its templates are filled from


def _candidates() -> Iterator[_Candidate]:
    for module_name, module in sorted(sys.modules.items()):
        package, _, where = module_name.partition(".")
        if package != "sources":
            continue
        for name, value in sorted(vars(module).items()):
            if name.startswith("_"):
                continue
            if isinstance(value, ElasticSource):
                yield _Candidate(name, "function", where, partial(_same, value), dict)
            elif _is_a_source_function(value) and value.__module__ == module_name:
                yield _Candidate(name, "function", where, partial(_made_by, value), dict)
    for pipeline in sorted(pipeline_registry.list_all(), key=lambda p: p.name):
        yield _Candidate(
            pipeline.name,
            "pipeline",
            "pipeline",
            pipeline.source_without_run,
            pipeline.describe_params,
        )


def _same(source: ElasticSource) -> ElasticSource:
    return source


# What each candidate gave, by (name, kind, where): None when that cannot be searched.
_known: Dict[Tuple[str, str, str], Optional[Searchable]] = {}
# Those left out, so that each is logged once.
_left_out: Set[Tuple[str, str, str]] = set()


def searchable_sources() -> Dict[str, Searchable]:
    """The Elasticsearch sources of the project, by name. Each is asked for once per
    process, as the pipelines' descriptions are: it calls the project's code. A function
    of ``sources/`` that fails is asked again: what it reads (a secret store) may be back.
    A pipeline is not: most that fail need a run's parameters."""
    for name, kind, where, make, params in _candidates():
        key = (name, kind, where)
        if key in _known:
            continue
        try:
            source: Any = make()
            if isinstance(source, ElasticSource):
                connection = source.connection_only(params())
                _known[key] = Searchable(kind, str(source.config["index"]), connection)
            else:
                _known[key] = None
        except Exception as exc:
            if kind == "pipeline":
                _known[key] = None
            if key not in _left_out:
                _left_out.add(key)
                logger.info(
                    "%s %s is not offered to Archaeologist: %s",
                    kind,
                    name,
                    type(exc).__name__,
                    extra={
                        "event": "archaeologist_source_left_out",
                        "source_kind": kind,
                        "source_name": name,
                        "error_type": type(exc).__name__,
                    },
                )
    return _by_name()


def _by_name() -> Dict[str, Searchable]:
    """Those known, in the order they were found: in this process, a name never moves to
    another."""
    found: Dict[str, Searchable] = {}
    for (name, kind, where), searchable in list(_known.items()):
        if searchable:
            # A pipeline called like a function, or two modules' functions.
            shown = f"{name} ({kind if kind == 'pipeline' else f'sources.{where}'})"
            found[shown if name in found else name] = searchable
    return found


@router.get(
    "/archaeologist/sources", response_model=SearchableSources, response_model_exclude_unset=True
)
def list_sources() -> Dict[str, Any]:
    """The Elasticsearch sources a search can name."""
    if not enabled():
        return {"enabled": False, "sources": []}
    sources: List[Dict[str, Any]] = [
        {
            "name": name,
            "kind": s.kind,
            "url": mask_url_password(str(s.source.config["url"])),
            "index": s.own_index,
        }
        for name, s in searchable_sources().items()
    ]
    return {"enabled": True, "sources": sources}


@router.post(
    "/archaeologist/search", response_model=FoundRecords, response_model_exclude_unset=True
)
def search(request: SearchRequest) -> Dict[str, Any]:
    """Find the IDs a run would push: how many, and the first of them. Reads only."""
    name, source = _named(request.source)
    query = _query_of(request.query)
    if request.replaces:
        replaced = _by_name().get(request.replaces.source)
        if replaced:
            replaced.source.close_pit(request.replaces.pit_id)
    found = _find(name, source, request.index, request.id_field, query)
    return {
        "source": name,
        "index": request.index,
        "id_field": request.id_field,
        "query": found.query,
        "pit_id": found.pit_id,
        "records": len(found.ids),
        "digest": _digest(found.ids),
        "documents": found.documents,
        "repeated": found.repeated,
        "without_id": found.without_id,
        "samples": [str(value) for value in found.ids[:SAMPLES]],
        "minutes": KEPT_MINUTES,
    }


def _digest(ids: List[Any]) -> str:
    """The IDs in short, to know them again."""
    return hashlib.sha256("\n".join(sorted(map(json.dumps, ids))).encode()).hexdigest()


class LoadedRun(NamedTuple):
    """The run of a search's records, about to start."""

    run: RunPipelineRequest
    source_name: str
    source: ElasticSource
    pit_id: str
    records: int

    def started(self, execution_id: str) -> None:
        """The run is saved, with its records: the search is over."""
        self.source.close_pit(self.pit_id)
        logger.info(
            "Started a run with %d record(s) found in Elasticsearch",
            self.records,
            extra={
                "event": "archaeologist_run_started",
                "execution_id": execution_id,
                "pipeline_name": self.run.pipeline_name,
                "source_name": self.source_name,
                "records": self.records,
            },
        )


def loaded_run(request: RunFoundRecordsRequest) -> LoadedRun:
    """The run of the search the caller loaded, its records read again."""
    name, source = _named(request.found.source)
    pipeline = pipeline_registry.get(request.pipeline_name)
    if pipeline is not None and not isinstance(pipeline, PushPipeline):
        raise HTTPException(422, f"'{request.pipeline_name}' takes no records: not a PushPipeline")
    params = dict(request.runtime_params or {})
    if RECORDS_PARAM in params:
        raise HTTPException(422, "runtime_params holds records: they come from the search")
    asked = request.found
    found = _find(name, source, asked.index, asked.id_field, asked.query, pit_id=asked.pit_id)
    if _digest(found.ids) != asked.digest:
        logger.warning(
            "A search no longer finds the records that were loaded: no run",
            extra={
                "event": "archaeologist_records_changed",
                "source_name": name,
                "pipeline_name": pipeline.name if pipeline else None,
                "records": len(found.ids),
            },
        )
        raise HTTPException(
            409,
            f"This search does not find the {asked.records:,} records loaded any more. Find the "
            "records again. If the query says `now`, use it in a range query only.",
        )
    params[RECORDS_PARAM] = [{asked.id_field: value} for value in found.ids]
    where = f"Archaeologist: {name}, {asked.index}, {asked.id_field}, {json.dumps(asked.query)}"
    run = RunPipelineRequest(
        pipeline_name=request.pipeline_name,
        execution_id=None,
        runtime_params=params,
        rate_limit=request.rate_limit,
        record_rate_limit=request.record_rate_limit,
        # Masked first: cut to the reason's length, half a password could show.
        reason=merge_reasons([request.reason, mask_url_passwords_in_text(where)]),
        mode=request.mode,
    )
    return LoadedRun(run, name, source, asked.pit_id, len(found.ids))


def _named(name: str) -> Tuple[str, ElasticSource]:
    """The source of that name, and the name as the project has it (it is logged)."""
    if not enabled():
        raise HTTPException(404, "Archaeologist is turned off (ARCHAEOLOGIST_ENABLED)")
    # The project is asked only for one not known yet (a manager started since).
    for sources in (_by_name, searchable_sources):
        for known, searchable in sources().items():
            if known == name:
                return known, searchable.source
    raise HTTPException(404, f"No Elasticsearch source named '{name}' in this project")


def _query_of(body: Dict[str, Any]) -> Dict[str, Any]:
    """The query itself, out of the search body it may be pasted in."""
    if "query" not in body:
        return body
    others = sorted(set(body) - {"query"})
    if others:
        raise HTTPException(422, f"Only the query is used: remove {', '.join(others)}")
    if not isinstance(body["query"], dict):
        raise HTTPException(422, 'query must be a JSON object, e.g. {"term": {"status": "failed"}}')
    return cast(Dict[str, Any], body["query"])


def _find(
    name: str,
    source: ElasticSource,
    index: str,
    id_field: str,
    query: Dict[str, Any],
    pit_id: "str | None" = None,
) -> FoundIds:
    if "*" in id_field:
        raise HTTPException(422, "The ID field is one field, not a pattern")
    started = time.monotonic()
    try:
        found = source.find_ids(
            index,
            id_field,
            query,
            pit_id=pit_id,
            max_documents=MAX_DOCUMENTS,
            timeout=SEARCH_SECONDS,
        )
    except (ApiError, TransportError, SourceError) as exc:
        _refused(name, exc)
    logger.info(
        "Found %d record(s) in %d document(s)",
        len(found.ids),
        found.documents,
        extra={
            "event": "archaeologist_searched",
            "source_name": name,
            "for_run": pit_id is not None,
            "records": len(found.ids),
            "documents": found.documents,
            "without_id": found.without_id,
            "duration_ms": round((time.monotonic() - started) * 1000),
        },
    )
    return found


def _refused(name: str, exc: Exception) -> NoReturn:
    """Answer an error of the search, in words the console can show."""
    status = int(exc.status_code) if isinstance(exc, ApiError) else None
    logger.warning(
        "Archaeologist's search failed: %s",
        type(exc).__name__,
        extra={
            "event": "archaeologist_search_failed",
            "source_name": name,
            "error_type": type(exc).__name__,
            "status_code": status,
        },
    )
    if isinstance(exc, SourceError):
        raise HTTPException(422, mask_error_text(exc.message)) from exc
    if not isinstance(exc, ApiError) or status in (429, 502, 503, 504):
        raise HTTPException(503, f"Elasticsearch did not answer ({type(exc).__name__})") from exc
    why = _reason_of(exc)
    if status in (401, 403):
        raise HTTPException(422, f"Elasticsearch does not let {name} read this: {why}") from exc
    if status == 404 and "search context" in why:
        raise HTTPException(
            409,
            f"The search is older than {KEPT_MINUTES} minutes. Find the records again.",
        ) from exc
    raise HTTPException(422, f"Elasticsearch refused the search: {why}") from exc


def _reason_of(exc: ApiError) -> str:
    """The first cause Elasticsearch names (``all shards failed`` says nothing)."""
    try:
        cause = cast(Dict[str, Any], exc.body)["error"]["root_cause"][0]
        why = f"{cause['type']}: {cause['reason']}"
    except (KeyError, IndexError, TypeError):
        why = str(exc)
    return mask_error_text(why) or type(exc).__name__
