"""Pipelines for review-32 group C over Kafka and real workers (``test_review32_c.py``).

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the workers see it, ``sql_url`` Postgres and ``es_url`` Elasticsearch as the
manager and workers see them. Every pipeline sends a job's records in one
``POST /ingest/<run>`` (``{"records": [...]}`` plus the job's ``checksum`` param when it
has one).

    dist_r32c_sql      ``sql_source`` over ``table``: ``scenario="time_column"`` sets
                       ``time_column=<time_col>`` (not used; the manager logs it);
                       ``"dict_value"`` binds the dict ``where`` as one value;
                       ``"id_prefix"`` splits by ``id_column="e.id"``; ``"ident"`` puts
                       ``table`` in ``{{ table | ident }}`` (a value that is not one)
    dist_r32c_bytes    ``define_jobs`` reads a ``bytea`` from ``sql_url`` (a
                       ``memoryview``) and tags its one job with it as ``checksum``
    dist_r32c_elastic  ``elastic_source`` over ``index``: ``size`` and ``max_slices`` as
                       given (below 1 is refused); ``scenario="scan"`` is a
                       ``window_mode="range"`` run sorted by the keyword field ``k``, so
                       the scan plans the windows
    dist_r32c_s3       ``s3_source`` over ``s3_endpoint`` / ``s3_bucket`` / ``s3_prefix``
                       (``content_type="json"``); boto3 is imported only when the run plans

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

from typing import Any, Dict, Iterator, List, Optional

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    Param,
    RuntimeParams,
    api_destination,
    elastic_source,
    job,
    sql_source,
)
from reflowfy.core.planning import PlannedJob

SINK = "http://e2e-sink:8080"
ES = "http://es:9200"


def _ingest(params: Any, records: List[Any]) -> Any:
    """One ``POST /ingest/<run>`` with the job's records (and its ``checksum`` param)."""
    url = f"{params.get('sink_url', SINK)}/ingest/{params['run']}"
    body: Dict[str, Any] = {"records": records}
    if params.get("checksum") is not None:
        body["checksum"] = params.get("checksum")
    return api_destination(url=url, body=body, dedup_identity={"url": url})


class DistR32cParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    scenario: Annotated[NotRequired[str], Param("What to exercise", default="ok")]


# --------------------------------------------------------------------------------
# sql_source: time_column logged; a dict value, a dotted id_column, | ident refused
# --------------------------------------------------------------------------------


class DistR32cSqlParams(DistR32cParams, total=False):
    sql_url: Annotated[NotRequired[str], Param("Postgres as the services see it", default="")]
    table: Annotated[NotRequired[str], Param("SQL table to read", default="test_events")]
    time_col: Annotated[NotRequired[str], Param("An unused time column", default="created_at")]
    where: NotRequired[Dict[str, Any]]


DIST_R32C_SQL_QUERIES = {
    "time_column": "SELECT id, status FROM {{ table | ident }} ORDER BY id LIMIT 3",
    "dict_value": "SELECT id FROM {{ table | ident }} WHERE status = {{ where }} LIMIT 2",
    "id_prefix": "SELECT e.id, e.status FROM {{ table | ident }} e",
    "ident": "SELECT id FROM {{ table | ident }} LIMIT 2",
}


class DistR32cSql(AbstractPipeline[DistR32cSqlParams]):
    name = "dist_r32c_sql"

    def define_source(self, runtime_params: DistR32cSqlParams) -> Any:
        scenario = runtime_params.get("scenario", "time_column")
        query = DIST_R32C_SQL_QUERIES.get(scenario, DIST_R32C_SQL_QUERIES["time_column"])
        id_column: Optional[str] = "e.id" if scenario == "id_prefix" else None
        time_column: Optional[str] = None
        if scenario == "time_column":
            time_column = runtime_params.get("time_col", "created_at")
        return sql_source(
            connection_url=runtime_params.get("sql_url", ""),
            query=query,
            id_column=id_column,
            time_column=time_column,
        )

    def define_transformations(self, records: List[Any], runtime_params: DistR32cSqlParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR32cSqlParams) -> Any:
        return _ingest(runtime_params, [{"id": r["data"]["id"]} for r in records])


# --------------------------------------------------------------------------------
# A job param read from a bytea column
# --------------------------------------------------------------------------------


class DistR32cBytesParams(DistR32cParams, total=False):
    sql_url: Annotated[NotRequired[str], Param("Postgres as the services see it", default="")]


class DistR32cBytes(AbstractPipeline[DistR32cBytesParams]):
    name = "dist_r32c_bytes"

    def define_jobs(self, runtime_params: DistR32cBytesParams) -> Iterator[PlannedJob]:
        from sqlalchemy import create_engine, text

        engine = create_engine(runtime_params.get("sql_url", ""))
        try:
            with engine.connect() as connection:
                checksum = connection.execute(text("SELECT decode('01ff', 'hex')")).scalar()
        finally:
            engine.dispose()
        yield job([{"id": 1}, {"id": 2}], checksum=checksum)

    def define_transformations(
        self, records: List[Any], runtime_params: DistR32cBytesParams
    ) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR32cBytesParams) -> Any:
        return _ingest(runtime_params, records)


# --------------------------------------------------------------------------------
# elastic_source: size and max_slices below 1; the scan's last window
# --------------------------------------------------------------------------------


class DistR32cElasticParams(DistR32cParams, total=False):
    es_url: Annotated[NotRequired[str], Param("Elasticsearch as the services see it", default=ES)]
    index: Annotated[NotRequired[str], Param("Index to read", default="docs")]
    size: Annotated[NotRequired[int], Param("Page size", default=50)]
    max_slices: Annotated[NotRequired[int], Param("Most jobs planned", default=1024)]


class DistR32cElastic(AbstractPipeline[DistR32cElasticParams]):
    name = "dist_r32c_elastic"

    def define_source(self, runtime_params: DistR32cElasticParams) -> Any:
        scan = runtime_params.get("scenario") == "scan"
        return elastic_source(
            url=runtime_params.get("es_url", ES),
            index=runtime_params.get("index", "docs"),
            base_query={"query": {"match_all": {}}, "sort": [{"k" if scan else "seq": "asc"}]},
            size=runtime_params.get("size", 50),
            docs_per_job=10,
            max_slices=runtime_params.get("max_slices", 1024),
            window_mode="range" if scan else "snapshot",
        )

    def define_transformations(
        self, records: List[Any], runtime_params: DistR32cElasticParams
    ) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR32cElasticParams) -> Any:
        return _ingest(runtime_params, [{"id": r["data"]["seq"]} for r in records])


# --------------------------------------------------------------------------------
# S3: a whitespace-only body is no records; a {} body is one record
# --------------------------------------------------------------------------------


class DistR32cS3Params(DistR32cParams, total=False):
    s3_endpoint: Annotated[NotRequired[str], Param("S3 as the services see it", default="")]
    s3_bucket: Annotated[NotRequired[str], Param("Bucket", default="reflowfy-e2e")]
    s3_prefix: Annotated[NotRequired[str], Param("Key prefix", default="")]
    s3_key_id: Annotated[NotRequired[str], Param("Access key id", default="minioadmin")]
    s3_secret: Annotated[NotRequired[str], Param("Secret access key", default="minioadmin")]


class DistR32cS3(AbstractPipeline[DistR32cS3Params]):
    name = "dist_r32c_s3"

    def define_source(self, runtime_params: DistR32cS3Params) -> Any:
        # Imported here: boto3 is optional, and the services may not have it.
        from reflowfy import s3_source

        return s3_source(
            bucket=runtime_params.get("s3_bucket", "reflowfy-e2e"),
            prefix=runtime_params.get("s3_prefix", ""),
            endpoint_url=runtime_params.get("s3_endpoint") or None,
            aws_access_key_id=runtime_params.get("s3_key_id", "minioadmin"),
            aws_secret_access_key=runtime_params.get("s3_secret", "minioadmin"),
        )

    def define_transformations(self, records: List[Any], runtime_params: DistR32cS3Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR32cS3Params) -> Any:
        return _ingest(runtime_params, records)
