"""E2E pipelines for sources read inside transformations (``tests/e2e/test_step_fetch.py``).

``e2e_step_fetch``: pushed ids, read back from Elasticsearch by ``define_source``, then
looked up again by each kind of step: Elasticsearch per record (``await fetch_async`` with
a query from ``load_query``), Postgres, the mock API (which fails first, for ``retry=``)
and a user's ``AsyncSource``. ``define_transformations`` reads the mock API too, which
counts the requests. ``e2e_step_fetch_plain`` sends pushed records on as they are;
``e2e_step_fetch_kinds`` reads sources of a user's own: lazy, async, kept between jobs.
"""

import os
from typing import Any, Iterator, List, Optional

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AsyncSource,
    BaseSource,
    Param,
    PushPipeline,
    RetryConfig,
    RuntimeParams,
    api_destination,
    elastic_source,
    id_based_api_source,
    load_query,
    mock_source,
    sql_source,
    transformation,
)
from tests.e2e.test_pipelines.each_record import each_record

ES_URL = os.getenv("ELASTICSEARCH_URL", "http://reflofy-e2e-elasticsearch:9200")
SQL_URL = os.getenv("SQL_CONNECTION_URL", "postgresql://reflowfy:reflowfy@postgres:5432/reflowfy")
MOCK_BASE = os.getenv("MOCK_HTTP_URL", "http://reflofy-e2e-mock-http:8091/webhook").rsplit(
    "/webhook", 1
)[0]


class StepFetchParams(RuntimeParams, total=False):
    run: str
    index: Annotated[NotRequired[str], Param(default="e2e-step-fetch")]
    api_fail: Annotated[NotRequired[int], Param("503s before the API answers", default=0)]
    blocking: Annotated[NotRequired[bool], Param("fetch() in an async step", default=False)]
    large_hook: Annotated[NotRequired[bool], Param("A hook fetch over 1 MB", default=False)]
    escape: Annotated[NotRequired[str], Param("elastic | sql: a refused template", default="")]


def customers(params: StepFetchParams, query: Any, **options: Any) -> BaseSource:
    index = params.get("index", "e2e-step-fetch")
    return elastic_source(url=ES_URL, index=index, base_query=query, **options)


def mock_api(params: StepFetchParams, name: str, fail_first: int = 0) -> BaseSource:
    """One POST to ``/gaps/{run}/{name}``, which logs it and answers ``{"status": 200}``."""
    return id_based_api_source(
        MOCK_BASE,
        f"/gaps/{params.get('run', 'x')}/{{id}}",
        ids=[name],
        method="POST",
        params={"fail_first": fail_first},
    )


class E2EGreetingSource(AsyncSource):
    """A user's async source: one row."""

    def __init__(self, greeting: str):
        super().__init__({"greeting": greeting})

    async def fetch_async(self, runtime_params: Any, limit: Optional[int] = None) -> List[Any]:
        return [{"greeting": self.config["greeting"]}]

    def health_check(self) -> bool:
        return True


class E2ELoudGreetingSource(E2EGreetingSource):
    async def fetch_async(self, runtime_params: Any, limit: Optional[int] = None) -> List[Any]:
        rows = await super().fetch_async(runtime_params, limit)
        return [{"greeting": row["greeting"].upper()} for row in rows]


class E2ELazySource(BaseSource):
    """A user's source that yields its rows."""

    def __init__(self) -> None:
        super().__init__({})

    def fetch(self, runtime_params: Any, limit: Optional[int] = None) -> Iterator[Any]:
        yield {"n": 1}
        yield {"n": 2}

    def health_check(self) -> bool:
        return True


# Kept between jobs, so its connections are too.
KEPT_SOURCE = sql_source(SQL_URL, "SELECT pg_backend_pid() AS pid")


@transformation(per_record=True)
async def e2e_sf_customer(record: Any, runtime_params: StepFetchParams) -> Any:
    """The record's document, by its id, with the query kept in ``queries/``."""
    key = record["data"]["id"]
    source = customers(runtime_params, load_query("step_fetch_customer.json"))
    params: Any = {**runtime_params, "customer_id": key}
    if runtime_params.get("blocking"):
        rows: Any = source.fetch(params)
    else:
        rows = await source.fetch_async(params)
    return {"id": key, "name": rows[0]["data"]["name"]}


@transformation(per_record=True, concurrency=4)
async def e2e_sf_sql(record: Any, runtime_params: StepFetchParams) -> Any:
    """The id through Postgres, in a template's value and in a bound param."""
    source = sql_source(
        SQL_URL,
        "SELECT {{ key }}::text AS templated, CAST(:key AS text) AS bound",
        params={"key": record["id"]},
    )
    params: Any = {**runtime_params, "key": record["id"]}
    rows: Any = await source.fetch_async(params)
    return {**record, **rows[0]["data"]}


@transformation
async def e2e_sf_batch(records: List[Any], runtime_params: StepFetchParams) -> List[Any]:
    """Whole-batch lookups: an API that fails first, all documents in pages of 2, and a
    user's async source."""
    retry = RetryConfig(max_attempts=3, min_wait_seconds=0.1, multiplier=0.1)
    api = mock_api(runtime_params, "lookup", runtime_params.get("api_fail", 0)).with_retry(retry)
    status: Any = await api.fetch_async(runtime_params)
    everyone: Any = await customers(
        runtime_params, {"query": {"match_all": {}}}, size=2
    ).fetch_async(runtime_params)
    greeting: Any = await E2EGreetingSource("hi").fetch_async(runtime_params)
    found = {
        "status": status[0]["data"]["status"],
        "customers": len(everyone),
        "greeting": greeting[0]["greeting"],
    }
    return [{**record, **found} for record in records]


class StepFetchPipeline(PushPipeline[StepFetchParams]):
    name = "e2e_step_fetch"

    def define_source(self, records: List[Any], runtime_params: StepFetchParams) -> BaseSource:
        if runtime_params.get("escape") == "sql":
            return sql_source(SQL_URL, "SELECT {{ ''.__class__.__mro__ }}")
        if runtime_params.get("escape") == "elastic":
            return customers(
                runtime_params, {"query": {"term": {"id": "{{ ''.__class__.__mro__ }}"}}}
            )
        ids = [record["id"] for record in records]
        return customers(runtime_params, {"query": {"terms": {"id": ids}}})

    def define_transformations(self, records: List[Any], runtime_params: StepFetchParams) -> Any:
        mock_api(runtime_params, "hook").fetch(runtime_params)
        if runtime_params.get("large_hook"):
            mock_source([{"text": "x" * 1_100_000}]).fetch(runtime_params)
        return [e2e_sf_customer, e2e_sf_sql, e2e_sf_batch]

    def define_destination(self, records: List[Any], runtime_params: StepFetchParams) -> Any:
        return each_record(
            api_destination(f"{MOCK_BASE}/gaps/{runtime_params.get('run', 'x')}/dest")
        )


class StepFetchPlainPipeline(PushPipeline[StepFetchParams]):
    name = "e2e_step_fetch_plain"

    def define_transformations(self, records: List[Any], runtime_params: StepFetchParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: StepFetchParams) -> Any:
        return each_record(
            api_destination(f"{MOCK_BASE}/gaps/{runtime_params.get('run', 'x')}/dest")
        )


@transformation
def e2e_sf_kinds(records: List[Any], runtime_params: StepFetchParams, *, greeting: str) -> Any:
    retried = E2ELazySource().with_retry(RetryConfig(max_attempts=2))
    found = {
        "lazy": sum(row["n"] for row in E2ELazySource().fetch(runtime_params)),
        "retried": sum(row["n"] for row in retried.fetch(runtime_params)),
        "pid": KEPT_SOURCE.fetch(runtime_params)[0]["data"]["pid"],
        "greeting": greeting,
    }
    return [{**record, **found} for record in records]


class StepFetchKindsPipeline(PushPipeline[StepFetchParams]):
    name = "e2e_step_fetch_kinds"

    async def define_transformations(
        self, records: List[Any], runtime_params: StepFetchParams
    ) -> Any:
        rows = await E2ELoudGreetingSource("hi").fetch_async(runtime_params)
        return [e2e_sf_kinds(greeting=rows[0]["greeting"])]

    def define_destination(self, records: List[Any], runtime_params: StepFetchParams) -> Any:
        return each_record(
            api_destination(f"{MOCK_BASE}/gaps/{runtime_params.get('run', 'x')}/dest")
        )
