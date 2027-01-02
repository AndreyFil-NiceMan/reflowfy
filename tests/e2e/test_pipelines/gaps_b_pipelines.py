"""E2E pipelines for the connector edge cases of ``tests/e2e/test_round3_fixes.py`` and
``tests/e2e/test_round7_fixes.py`` (the ``e2e_gb_`` tests).

Each sends to the mock HTTP server (``tests/e2e/destinations/mock_api_server.py``) under a
per-test ``run`` key (``/gaps/{run}/{name}`` or ``/items/{run}/{id}``), so tests never see
each other's requests.

- ``e2e_gb_api_source``: ``id_based_api_source`` in batch mode against the mock API
  (``tests/e2e/sources/mock_api_server.py``): ``scenario="nested"`` reads
  ``response_key="total.count"`` (``total`` is a number), ``"null"`` reads
  ``next_cursor`` of the last page (null), ``"down"`` asks a port nothing listens on.
- ``e2e_gb_elastic``: ``window_mode="range"`` over an index the test creates
  (``index``, ``sort_field``, ``docs_per_job``); ``scenario="nosort"`` has no sort.
- ``e2e_gb_sql``: ``sql_source`` over the seeded ``test_events``, one query per
  ``scenario`` (see :data:`GB_SQL_QUERIES`).
- ``e2e_gb_api_dest``: ``api_destination`` edge cases: a ``params_field`` the records
  hold only under ``data``, a body JSON cannot encode, a URL with no host.
- ``e2e_gb_kafka``: ``kafka_destination`` with records JSON cannot encode (a set, a
  record holding itself) or an empty topic.
- ``e2e_gb_kafka_lag``: ``kafka_destination`` with the lag check on, for a group that
  never committed (``group``), at ``lag_threshold``.
- ``e2e_gb_router``: a hand-written ``RecordDestination`` subclass whose class attribute
  ``concurrency = 2`` caps the per-record requests of a job.
"""

import os
from typing import Any, Dict, List, Optional

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    Param,
    RuntimeParams,
    api_destination,
    id_based_api_source,
    job,
    kafka_destination,
    sql_source,
    transformation,
)
from reflowfy.destinations.record import RecordDestination
from tests.e2e.test_pipelines.framework_gaps_pipelines import (
    FAST_RETRY,
    MOCK_BASE,
    SQL_URL,
    gap_destination,
    gap_url,
)
from tests.e2e.test_pipelines.sources import e2e_elastic
from tests.e2e.test_pipelines.each_record import each_record

MOCK_API_URL = os.getenv("MOCK_API_URL", "http://reflofy-e2e-mock-api:8092")
KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",  # Docker-internal PLAINTEXT (set by the run script)
    os.getenv("E2E_KAFKA_SERVERS", "127.0.0.1:9095"),
)
#: The topic e2e_gb_kafka_lag measures; the test puts a message on it first.
GB_LAG_TOPIC = "e2e-gb-lag"


class GbParams(RuntimeParams, total=False):
    run: str
    scenario: Annotated[NotRequired[str], Param(default="ok")]


# ---------------------------------------------------------------------------
# id_based_api_source, batch mode
# ---------------------------------------------------------------------------


class GbApiSource(AbstractPipeline[GbParams]):
    name = "e2e_gb_api_source"

    def define_source(self, runtime_params: GbParams) -> Any:
        scenario = runtime_params.get("scenario", "nested")
        if scenario == "down":
            # The mock API's host on a port nothing listens on: the connection is refused.
            base = MOCK_API_URL.rsplit(":", 1)[0] + ":1"
            return id_based_api_source(base_url=base, endpoint_template="/users")
        if scenario == "null":
            # The one page of all 50 products: its next_cursor is null.
            return id_based_api_source(
                base_url=MOCK_API_URL,
                endpoint_template="/products",
                params={"limit": 50},
                response_key="next_cursor",
            )
        return id_based_api_source(
            base_url=MOCK_API_URL, endpoint_template="/users", response_key="total.count"
        )

    def define_transformations(self, records: List[Any], runtime_params: GbParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: GbParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "apisrc")


# ---------------------------------------------------------------------------
# elastic_source, window_mode="range"
# ---------------------------------------------------------------------------


class GbElasticParams(GbParams, total=False):
    index: Annotated[NotRequired[str], Param(default="e2e-test-events")]
    sort_field: Annotated[NotRequired[str], Param(default="k")]
    docs_per_job: Annotated[NotRequired[int], Param(default=10)]


class GbElastic(AbstractPipeline[GbElasticParams]):
    name = "e2e_gb_elastic"

    def define_source(self, runtime_params: GbElasticParams) -> Any:
        query: Dict[str, Any] = {"query": {"match_all": {}}}
        if runtime_params.get("scenario") != "nosort":
            query["sort"] = [{runtime_params.get("sort_field", "k"): "asc"}]
        return e2e_elastic(
            index=runtime_params.get("index", "e2e-test-events"),
            base_query=query,
            docs_per_job=runtime_params.get("docs_per_job", 10),
            window_mode="range",
        )

    def define_transformations(self, records: List[Any], runtime_params: GbElasticParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: GbElasticParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "es")


# ---------------------------------------------------------------------------
# sql_source: comments, $$ strings, FROM in a function, values that cannot bind
# ---------------------------------------------------------------------------


class GbSqlParams(GbParams, total=False):
    word: Annotated[NotRequired[str], Param(default="XokX")]
    table: Annotated[NotRequired[str], Param(default="test_events")]
    where: NotRequired[Dict[str, Any]]


GB_SQL_QUERIES = {
    # A '--' inside a string is not a comment; the one after the ';' is, and goes with it.
    "comment": "SELECT id, status FROM test_events WHERE status <> 'x--y' "
    "ORDER BY id LIMIT 3; -- three rows",
    # A $$-quoted string: its closing $$ ends it.
    "dollar": "SELECT id, $$dollar quoted$$ AS note FROM test_events ORDER BY id LIMIT 2",
    # FROM inside TRIM(...), after a nested call: a value.
    "nested_from": "SELECT id, TRIM(BOTH upper('x') FROM {{ word }}) AS trimmed "
    "FROM test_events ORDER BY id LIMIT 2",
    # FROM outside any call: the table, which a value cannot be.
    "from_table": "SELECT id FROM {{ table }} LIMIT 2",
    # A dict cannot be one bind parameter.
    "dict_value": "SELECT id FROM test_events WHERE status = {{ where }} LIMIT 2",
    # The planning probe reads one row; the fetch divides by zero on the last one.
    "fetch_error": "SELECT id, 1 / (id - (SELECT max(id) FROM test_events)) AS x "
    "FROM test_events",
    # id_column with the table's alias.
    "id_prefix": "SELECT e.id, e.status FROM test_events e",
}


class GbSql(AbstractPipeline[GbSqlParams]):
    name = "e2e_gb_sql"

    def define_source(self, runtime_params: GbSqlParams) -> Any:
        scenario = runtime_params.get("scenario", "comment")
        query = GB_SQL_QUERIES.get(scenario, GB_SQL_QUERIES["comment"])
        id_column: Optional[str] = "e.id" if scenario == "id_prefix" else None
        return sql_source(connection_url=SQL_URL, query=query, id_column=id_column)

    def define_transformations(self, records: List[Any], runtime_params: GbSqlParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: GbSqlParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "sql")


# ---------------------------------------------------------------------------
# api_destination: params_field under "data", a body JSON cannot encode, no host
# ---------------------------------------------------------------------------


class GbApiDest(AbstractPipeline[GbParams]):
    name = "e2e_gb_api_dest"

    def define_jobs(self, runtime_params: GbParams) -> Any:
        # Shaped like a built-in source's records: the query dict is under "data".
        yield job([{"data": {"id": i, "query": {"page": str(i)}}} for i in (1, 2)])

    def define_transformations(self, records: List[Any], runtime_params: GbParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: GbParams) -> Any:
        run = runtime_params.get("run", "x")
        scenario = runtime_params.get("scenario", "params_field")
        if scenario == "set_body":
            return api_destination(
                url=gap_url(run, "setbody"),
                body={"records": records, "tags": {"a", "b"}},  # a set: not JSON
                health_check_enabled=False,
                retry_config=FAST_RETRY,
            )
        if scenario == "no_host":
            return each_record(
                api_destination(url="http:///e2e-gb/{data.id}", retry_config=FAST_RETRY)
            )
        return each_record(
            api_destination(
                url=gap_url(run, "pf"),
                params_field="query",  # a top-level key: these records hold it under "data"
                retry_config=FAST_RETRY,
            )
        )


# ---------------------------------------------------------------------------
# kafka_destination: records JSON cannot encode, an empty topic, the lag check
# ---------------------------------------------------------------------------


@transformation("e2e_gb_unjsonable")
def e2e_gb_unjsonable(records: List[Dict[str, Any]], runtime_params: GbParams) -> List[Any]:
    scenario = runtime_params.get("scenario")
    for record in records:
        if scenario == "set":
            record["tags"] = {"x", "y"}
        elif scenario == "circular":
            record["self"] = record
    return records


class GbKafka(AbstractPipeline[GbParams]):
    name = "e2e_gb_kafka"

    def define_jobs(self, runtime_params: GbParams) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: GbParams) -> Any:
        return [e2e_gb_unjsonable]

    def define_destination(self, records: List[Any], runtime_params: GbParams) -> Any:
        topic = "" if runtime_params.get("scenario") == "no_topic" else "e2e-gb-kafka"
        return kafka_destination(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, topic=topic)


class GbKafkaLagParams(GbParams, total=False):
    group: Annotated[NotRequired[str], Param(default="e2e-gb-lag-group")]
    lag_threshold: Annotated[NotRequired[int], Param(default=0)]


class GbKafkaLag(AbstractPipeline[GbKafkaLagParams]):
    name = "e2e_gb_kafka_lag"

    def define_jobs(self, runtime_params: GbKafkaLagParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: GbKafkaLagParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: GbKafkaLagParams) -> Any:
        return kafka_destination(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            topic=GB_LAG_TOPIC,
            lag_health_check_enabled=True,
            consumer_group_id=runtime_params.get("group", "e2e-gb-lag-group"),
            lag_threshold=runtime_params.get("lag_threshold", 0),
            lag_check_timeout=15.0,
        )


# ---------------------------------------------------------------------------
# A RecordDestination subclass with a class-attribute concurrency
# ---------------------------------------------------------------------------


class GbItemsRouter(RecordDestination):
    """Each record to ``PUT {base}/items/{run}/{id}``, held open ``delay_ms`` so the
    requests of one job overlap; at most ``concurrency`` of them at once."""

    name = "e2e_gb_items_router"
    concurrency = 2

    def destination_for_record(self, record: Any, runtime_params: Any) -> Any:
        run = str(self.options["run"])
        return api_destination(
            url=f"{self.options['base']}/items/{run}/{{id}}",
            method="PUT",
            params={"delay_ms": "150", "job": run},
            retry_config=FAST_RETRY,
        )


class GbRouterParams(GbParams, total=False):
    size: Annotated[NotRequired[int], Param(default=6)]


class GbRouter(AbstractPipeline[GbRouterParams]):
    name = "e2e_gb_router"

    def define_jobs(self, runtime_params: GbRouterParams) -> Any:
        yield job([{"id": i} for i in range(1, runtime_params.get("size", 6) + 1)])

    def define_transformations(self, records: List[Any], runtime_params: GbRouterParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: GbRouterParams) -> Any:
        return GbItemsRouter(base=MOCK_BASE, run=runtime_params.get("run", "x"))
