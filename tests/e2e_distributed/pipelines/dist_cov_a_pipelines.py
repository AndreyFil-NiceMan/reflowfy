"""Built-in sources planned on the manager and fetched on the workers (cov_a).

    dist_cov_a_sources   ``kind`` = es | sql | api, ``case`` picks the source's mode; every
                         record's id is delivered to the sink (``/ingest/<run>``)
    dist_cov_a_custom    a user source whose config cannot reach a worker (``case``), or
                         one holding a literal credential (planned and delivered, warned)

Elasticsearch reads index ``cov_a_dist_docs`` (seq 1..300, group g0..g2), SQL table
``cov_a_dist_events`` (id 1..120, kind a|b), the API is the stack's mock API. The tests
create the index and the table.
"""

from typing import Any, Dict, Iterable, List, Optional

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    BaseSource,
    Param,
    Records,
    RuntimeParams,
    Transformations,
)
from reflowfy.destinations.api import api_destination
from reflowfy.sources.api import id_based_api_source
from reflowfy.sources.elastic import elastic_source
from reflowfy.sources.sql import sql_source

SINK = "http://e2e-sink:8080"
INDEX = "cov_a_dist_docs"
TABLE = "cov_a_dist_events"
GROUPS = {"g": {"terms": {"field": "group"}}}
MATCH_ALL: Dict[str, Any] = {"match_all": {}}

ES_CASES: Dict[str, Dict[str, Any]] = {
    "scroll": {"base_query": {"query": MATCH_ALL}, "size": 40},
    "slices": {"base_query": {"query": MATCH_ALL}, "size": 40, "num_slices": 3},
    "search_after": {
        "base_query": {"query": MATCH_ALL, "sort": [{"seq": "asc"}], "search_after": [100]},
        "size": 40,
    },
    "composite": {
        "base_query": {"aggs": {"by_group": {"composite": {"sources": [GROUPS]}}}},
        "docs_per_job": 1,
    },
    "range_desc": {
        "base_query": {"query": MATCH_ALL, "sort": [{"seq": {"order": "desc"}}]},
        "size": 40,
        "docs_per_job": 100,
        "window_mode": "range",
    },
}

SQL_CASES: Dict[str, Dict[str, Any]] = {
    "windows": {
        "query": (
            "SELECT * FROM {{ table | ident }} WHERE kind = {{ kind_filter }} -- {{ kind_filter }}\n;"
        ),
        "id_column": "id",
        "batch_size": 25,
    },
    "in_list": {"query": "SELECT * FROM {{ table | ident }} WHERE id IN ({{ ids }})"},
    "hand_bind": {
        "query": "SELECT * FROM {{ table | ident }} WHERE id IN :wanted",
        "params": {"wanted": [7, 8, 9]},
        "id_column": "id",
        "batch_size": 2,
    },
}

API_CASES: Dict[str, Dict[str, Any]] = {
    "per_id_post": {
        "endpoint_template": "/users/{id}/enrich",
        "ids": [1, 2, 3, 4, 5, 6],
        "batch_size": 2,
        "method": "POST",
        "body": {"context": "cov-a {id}"},
    },
    "per_id_raw_body": {
        "endpoint_template": "/users/{id}/enrich",
        "ids": [7, 8],
        "method": "POST",
        "headers": {"Content-Type": "application/json"},
        "body": '{"context": "raw"}',
    },
    "batch_raw_body": {
        "endpoint_template": "/users/search",
        "method": "POST",
        "headers": {"Content-Type": "application/json"},
        "body": "[11, 12, 13]",
        "response_key": "results",
    },
    "batch_get": {"endpoint_template": "/users", "params": {"limit": 4}, "response_key": "data"},
    "per_id_500": {
        "endpoint_template": "/slow-users/cov-a/{id}",
        "ids": [1, 2],
        "params": {"status": 500},
    },
    "batch_unreachable": {"base_url": "http://127.0.0.1:1", "endpoint_template": "/users"},
}


class CovASourceParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[NotRequired[str], Param("Sink as the workers see it", default=SINK)]
    kind: Annotated[NotRequired[str], Param("es | sql | api", default="es")]
    case: Annotated[NotRequired[str], Param("The source's mode", default="scroll")]
    es_url: Annotated[NotRequired[str], Param("Elasticsearch for the workers", default="")]
    sql_url: Annotated[NotRequired[str], Param("Postgres for the manager and workers", default="")]
    api_url: Annotated[NotRequired[str], Param("Mock API for the workers", default="")]
    table: Annotated[NotRequired[str], Param("SQL table", default=TABLE)]
    index: Annotated[NotRequired[str], Param("Elasticsearch index", default=INDEX)]
    kind_filter: Annotated[NotRequired[str], Param("SQL kind", default="a")]
    ids: Annotated[NotRequired[List[int]], Param("SQL ids", default=[3, 30, 60])]


def record_id(record: Dict[str, Any]) -> Any:
    data: Dict[str, Any] = record.get("data", record)
    for key in ("seq", "id"):
        if key in data:
            return data[key]
    return data["key"]["g"]  # a composite bucket


class CovASources(AbstractPipeline[CovASourceParams]):
    name = "dist_cov_a_sources"
    description = "Distributed E2E (cov_a): built-in sources, fetched on workers -> sink"
    rate_limit = 6000

    def define_source(self, runtime_params: CovASourceParams) -> BaseSource:
        kind = runtime_params.get("kind", "es")
        case = runtime_params.get("case", "scroll")
        if kind == "es":
            return elastic_source(
                url=runtime_params.get("es_url", ""),
                index=runtime_params.get("index", INDEX),
                **ES_CASES[case],
            )
        if kind == "sql":
            return sql_source(connection_url=runtime_params.get("sql_url", ""), **SQL_CASES[case])
        options = dict(API_CASES[case])
        base_url = options.pop("base_url", runtime_params.get("api_url", ""))
        return id_based_api_source(base_url=base_url, **options)

    def define_transformations(
        self, records: Records, runtime_params: CovASourceParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: Records, runtime_params: CovASourceParams
    ) -> BaseDestination:
        sink = runtime_params.get("sink_url", SINK)
        body = {"records": [{"id": record_id(r)} for r in records]}
        return api_destination(url=f"{sink}/ingest/{runtime_params['run']}", body=body)


class CovANotJson(BaseSource):
    """Its config holds a set: it cannot be sent to a worker."""

    def __init__(self, tags: Any = None):
        super().__init__({"tags": set(tags or [1, 2])})

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> Iterable[Any]:
        return []

    def health_check(self) -> bool:
        return True


class CovAChangesOnRebuild(BaseSource):
    """Rebuilt from its config, it has a different config."""

    def __init__(self, n: int = 1):
        super().__init__({"n": n + 1})

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> Iterable[Any]:
        return []

    def health_check(self) -> bool:
        return True


class CovANotRebuildable(BaseSource):
    """Its constructor takes a keyword its config does not hold."""

    def __init__(self, needed: int):
        super().__init__({"other": needed})

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> Iterable[Any]:
        return []

    def health_check(self) -> bool:
        return True


class CovAUnregistered(BaseSource):
    """Registered under another name than the one it reports."""

    @property
    def registry_type(self) -> str:
        return "CovANoSuchType"

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> Iterable[Any]:
        return []

    def health_check(self) -> bool:
        return True


class CovACustomParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[NotRequired[str], Param("Sink as the workers see it", default=SINK)]
    case: Annotated[NotRequired[str], Param("not_json | changes | unbuildable | ...", default="")]
    sql_url: Annotated[NotRequired[str], Param("Postgres with a literal password", default="")]
    table: Annotated[NotRequired[str], Param("SQL table", default=TABLE)]


class CovACustom(AbstractPipeline[CovACustomParams]):
    name = "dist_cov_a_custom"
    description = "Distributed E2E (cov_a): user sources that cannot round-trip"

    def define_source(self, runtime_params: CovACustomParams) -> BaseSource:
        case = runtime_params.get("case", "")
        if case == "not_json":
            return CovANotJson()
        if case == "changes":
            return CovAChangesOnRebuild()
        if case == "unbuildable":
            return CovANotRebuildable(needed=3)
        if case == "unregistered":
            return CovAUnregistered({"x": 1})
        # A literal password in the connection URL: planned, delivered, and warned about.
        return sql_source(
            connection_url=runtime_params.get("sql_url", ""),
            query="SELECT id FROM {{ table | ident }} WHERE id <= 5",
        )

    def define_transformations(
        self, records: Records, runtime_params: CovACustomParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: Records, runtime_params: CovACustomParams
    ) -> BaseDestination:
        sink = runtime_params.get("sink_url", SINK)
        body = {"records": [{"id": record_id(r)} for r in records]}
        return api_destination(url=f"{sink}/ingest/{runtime_params['run']}", body=body)
