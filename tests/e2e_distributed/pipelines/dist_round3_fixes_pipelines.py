"""Pipelines for the round-3/4 fixes over Kafka and real workers (``test_round3_fixes.py``).

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the workers see it.

    dist_r3_start_child         a PushPipeline the others name (and the API test pushes
                                ``{"records": []}`` to, which the manager refuses)
    dist_r3_start_bad_records   a step calls ``start_pipeline`` with a dict
                                (``scenario="dict"``) or a string as ``records``
    dist_r3_dedup               ``enable_duplicate_records = False``,
                                ``dedup_key = "order_id"``: two jobs, three orders; or
                                ``scenario="missing_key"``: a record with no ``order_id``
    dist_r3_leaky               an error quoting a URL with ``api_key=<leak_value>`` in its
                                query: a step calling a sink route that does not exist
                                (``scenario="step"``) or an ``api_destination`` the sink
                                answers 404 (``scenario="destination"``, ``fail_next``)
    dist_r3_bad_request         an ``api_destination`` httpx refuses: a newline in the token
                                or a header, or an ``ftp://`` URL; three attempts allowed
    dist_r3_elastic             ``elastic_source`` with ``window_mode`` and ``index`` from
                                the params (``es_url`` as the services see Elasticsearch)
    dist_r3_query_only          scalar parameters only; one one-record job, ``flavour`` in
                                the batch
    dist_r3_ids_not_found       ``id_based_api_source`` per id against the sink's mock users
                                API (``missing_ids`` answers 404)
    dist_r3_job_retry_defaults  ``job_retry = JobRetryConfig()``, one job

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

from typing import Any, Dict, List, Literal

import httpx
from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    JobRetryConfig,
    Param,
    PushPipeline,
    RetryConfig,
    RuntimeParams,
    api_destination,
    elastic_source,
    id_based_api_source,
    job,
    start_pipeline,
    transformation,
)

SINK = "http://e2e-sink:8080"
#: A step retry that would retry a request httpx refuses, were it not permanent.
THREE_ATTEMPTS = RetryConfig(max_attempts=3, min_wait_seconds=0.1, max_wait_seconds=1, multiplier=1)


def _sink(params: Any) -> str:
    return str(params.get("sink_url", SINK))


def _ingest(params: Any, ids: List[Any], **extra: Any) -> Any:
    url = f"{_sink(params)}/ingest/{params['run']}"
    return api_destination(
        url=url,
        body={"records": [{"id": i} for i in ids], **extra},
        dedup_identity={"url": url},
    )


class DistR3Params(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    scenario: Annotated[NotRequired[str], Param("What to exercise", default="ok")]


# --------------------------------------------------------------------------------
# start_pipeline(records=<dict | str>)
# --------------------------------------------------------------------------------


class DistR3StartChild(PushPipeline[DistR3Params]):
    name = "dist_r3_start_child"
    records_per_job = 10

    def define_transformations(self, records: List[Any], runtime_params: DistR3Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR3Params) -> Any:
        return _ingest(runtime_params, [r.get("id") for r in records])


@transformation("dist_r3_start_bad_records")
def dist_r3_start_bad_records(
    records: List[Dict[str, Any]], runtime_params: DistR3Params
) -> List[Any]:
    bad: Any = {"id": 1} if runtime_params.get("scenario") == "dict" else "abc"
    start_pipeline("dist_r3_start_child", records=bad)
    return records


class DistR3StartBadRecords(AbstractPipeline[DistR3Params]):
    name = "dist_r3_start_bad_records"

    def define_jobs(self, runtime_params: DistR3Params) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistR3Params) -> Any:
        return [dist_r3_start_bad_records]

    def define_destination(self, records: List[Any], runtime_params: DistR3Params) -> Any:
        return _ingest(runtime_params, [r["id"] for r in records])


# --------------------------------------------------------------------------------
# Content dedup by dedup_key
# --------------------------------------------------------------------------------


class DistR3Dedup(AbstractPipeline[DistR3Params]):
    name = "dist_r3_dedup"
    enable_duplicate_records = False
    dedup_key = "order_id"

    def define_jobs(self, runtime_params: DistR3Params) -> Any:
        if runtime_params.get("scenario") == "missing_key":
            yield job([{"order_id": 1}, {"name": "no order id"}])
            return
        yield job([{"order_id": 1}, {"order_id": 2}])
        yield job([{"order_id": 3}])

    def define_transformations(self, records: List[Any], runtime_params: DistR3Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR3Params) -> Any:
        return _ingest(runtime_params, [r.get("order_id") for r in records])


# --------------------------------------------------------------------------------
# An error quoting a URL with a credential in its query
# --------------------------------------------------------------------------------


class DistR3LeakyParams(DistR3Params, total=False):
    #: Not credential-named on purpose: the value must reach the URL as given.
    leak_value: Annotated[NotRequired[str], Param("Goes into ?api_key=", default="")]


@transformation("dist_r3_leaky_step")
def dist_r3_leaky_step(
    records: List[Dict[str, Any]], runtime_params: DistR3LeakyParams
) -> List[Any]:
    # The sink has no such route (404): HTTPStatusError quotes the URL, query included.
    url = f"{_sink(runtime_params)}/nothing/{runtime_params['run']}"
    httpx.get(
        f"{url}?api_key={runtime_params.get('leak_value', '')}", timeout=10
    ).raise_for_status()
    return records


class DistR3Leaky(AbstractPipeline[DistR3LeakyParams]):
    name = "dist_r3_leaky"

    def define_jobs(self, runtime_params: DistR3LeakyParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistR3LeakyParams) -> Any:
        return [dist_r3_leaky_step] if runtime_params.get("scenario") == "step" else []

    def define_destination(self, records: List[Any], runtime_params: DistR3LeakyParams) -> Any:
        if runtime_params.get("scenario") == "step":
            return _ingest(runtime_params, [r["id"] for r in records])
        url = f"{_sink(runtime_params)}/ingest/{runtime_params['run']}"
        return api_destination(
            url=f"{url}?api_key={runtime_params.get('leak_value', '')}",
            body={"records": [{"id": r["id"]} for r in records]},
            health_check_enabled=False,
            retry_config=THREE_ATTEMPTS,
        )


# --------------------------------------------------------------------------------
# A request httpx refuses to send
# --------------------------------------------------------------------------------


class DistR3BadRequestParams(DistR3Params, total=False):
    hidden: Annotated[
        NotRequired[str], Param("Goes after a newline; never in an error", default="")
    ]


class DistR3BadRequest(AbstractPipeline[DistR3BadRequestParams]):
    name = "dist_r3_bad_request"

    def define_jobs(self, runtime_params: DistR3BadRequestParams) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(
        self, records: List[Any], runtime_params: DistR3BadRequestParams
    ) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR3BadRequestParams) -> Any:
        scenario = runtime_params.get("scenario", "ok")
        hidden = runtime_params.get("hidden", "")
        url = f"{_sink(runtime_params)}/ingest/{runtime_params['run']}"
        options: Dict[str, Any] = {}
        if scenario == "token_newline":
            options = {"auth_type": "bearer", "auth_token": f"tok\n{hidden}"}
        elif scenario == "header_newline":
            options = {"headers": {"X-Api-Key": f"key\n{hidden}"}}
        elif scenario == "bad_scheme":
            url = "ftp" + url[url.index(":") :]
        return api_destination(
            url=url,
            body={"records": [{"id": r["id"]} for r in records]},
            health_check_enabled=False,
            retry_config=THREE_ATTEMPTS,
            **options,
        )


# --------------------------------------------------------------------------------
# elastic_source: window_mode, a missing index
# --------------------------------------------------------------------------------


class DistR3ElasticParams(DistR3Params, total=False):
    es_url: Annotated[NotRequired[str], Param("Elasticsearch as the services see it", default="")]
    index: Annotated[NotRequired[str], Param("Index to read", default="docs")]
    window_mode: Annotated[NotRequired[str], Param("snapshot | range", default="snapshot")]


class DistR3Elastic(AbstractPipeline[DistR3ElasticParams]):
    name = "dist_r3_elastic"

    def define_source(self, runtime_params: DistR3ElasticParams) -> Any:
        return elastic_source(
            url=runtime_params.get("es_url", "http://es:9200"),
            index=runtime_params.get("index", "docs"),
            base_query={"query": {"match_all": {}}, "sort": [{"seq": "asc"}]},
            docs_per_job=100,
            window_mode=runtime_params.get("window_mode", "snapshot"),
        )

    def define_transformations(
        self, records: List[Any], runtime_params: DistR3ElasticParams
    ) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR3ElasticParams) -> Any:
        return _ingest(runtime_params, [r["data"]["seq"] for r in records])


# --------------------------------------------------------------------------------
# Query-string parameters only (the API's run route; DLQ dispatch)
# --------------------------------------------------------------------------------


class DistR3QueryOnlyParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    # 0f7a9de: a Literal's default must be one of its choices.
    flavour: Annotated[NotRequired[Literal["plain", "spicy"]], Param("A choice", default="plain")]


class DistR3QueryOnly(AbstractPipeline[DistR3QueryOnlyParams]):
    name = "dist_r3_query_only"

    def define_jobs(self, runtime_params: DistR3QueryOnlyParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(
        self, records: List[Any], runtime_params: DistR3QueryOnlyParams
    ) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR3QueryOnlyParams) -> Any:
        flavour = runtime_params.get("flavour", "plain")
        return _ingest(runtime_params, [r["id"] for r in records], flavour=flavour)


# --------------------------------------------------------------------------------
# id_based_api_source: an id that answers 404
# --------------------------------------------------------------------------------


class DistR3IdsNotFound(AbstractPipeline[DistR3Params]):
    name = "dist_r3_ids_not_found"

    def define_source(self, runtime_params: DistR3Params) -> Any:
        return id_based_api_source(
            base_url=f"{_sink(runtime_params)}/api/{runtime_params['run']}",
            endpoint_template="/users/{id}",
            ids=[1, 2, 3],
        )

    def define_transformations(self, records: List[Any], runtime_params: DistR3Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR3Params) -> Any:
        return _ingest(runtime_params, [r["data"]["id"] for r in records])


# --------------------------------------------------------------------------------
# job_retry with its default retry_on
# --------------------------------------------------------------------------------


class DistR3JobRetryDefaults(AbstractPipeline[DistR3Params]):
    name = "dist_r3_job_retry_defaults"
    job_retry = JobRetryConfig()

    def define_jobs(self, runtime_params: DistR3Params) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistR3Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR3Params) -> Any:
        return _ingest(runtime_params, [r["id"] for r in records])
