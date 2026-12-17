"""Pipelines for the round-2 fixes over Kafka and real workers (``test_round2_fixes.py``).

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the workers see it.

    dist_r2_sql            an ``sql_source`` over ``table`` (made by the test: sparse ids,
                           NULL ids) split by ``id_column``; each row's ``tag`` is
                           delivered. ``scenario="dollar"`` puts a value in ``$$ … $$``
    dist_r2_keyerror_step  a batch step raising ``KeyError`` when the sink's mock users API
                           answers 500 (``fail_first``), with a step ``RetryConfig``
                           naming ``KeyError``
    dist_r2_keyerror_job   the same step without a step retry, and a ``JobRetryConfig``
                           naming ``KeyError``
    dist_r2_auth           an ``api_destination`` with ``auth_type`` and an empty token,
                           or ``basic`` with no ``:`` in the token
    dist_r2_api_source     ``id_based_api_source`` in batch mode against the sink's
                           ``POST /api/<run>/users/batch`` (``{"users": [...]}``): the right
                           ``response_key``, none, a missing one, or an empty token
    dist_r2_masked         one job; ``callback_url`` is a URL with credentials in its query
    dist_r2_counters       ``jobs`` jobs of one record each (run it with a ``rate_limit``)

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

import os
from typing import Any, Dict, List

import httpx
from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    JobRetryConfig,
    Param,
    RetryConfig,
    RuntimeParams,
    api_destination,
    id_based_api_source,
    job,
    sql_source,
    transformation,
)

SINK = "http://e2e-sink:8080"
#: Never set on the deployment: an auth_token read from it is empty.
UNSET_TOKEN_VAR = "DIST_R2_TOKEN_NOBODY_SETS"


def _sink(params: Any) -> str:
    return str(params.get("sink_url", SINK))


def _ingest(params: Any, ids: List[Any]) -> Any:
    return api_destination(
        url=f"{_sink(params)}/ingest/{params['run']}",
        body={"records": [{"id": i} for i in ids]},
    )


class DistR2Params(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    scenario: Annotated[NotRequired[str], Param("What to exercise", default="ok")]


# --------------------------------------------------------------------------------
# sql_source: NULL ids, sparse ids, planning errors
# --------------------------------------------------------------------------------


class DistR2SqlParams(DistR2Params, total=False):
    sql_url: Annotated[NotRequired[str], Param("Postgres as the services see it", default="")]
    table: Annotated[NotRequired[str], Param("SQL table the test made", default="")]
    id_column: Annotated[NotRequired[str], Param("Column to split by", default="id")]
    batch_size: Annotated[NotRequired[int], Param("Rows per window", default=4)]


class DistR2Sql(AbstractPipeline[DistR2SqlParams]):
    name = "dist_r2_sql"

    def define_source(self, runtime_params: DistR2SqlParams) -> Any:
        query = "SELECT id, tag FROM {{ table | ident }}"
        if runtime_params.get("scenario") == "dollar":
            query += " WHERE tag <> $$ {{ run }} $$"
        return sql_source(
            connection_url=runtime_params.get("sql_url", ""),
            query=query,
            id_column=runtime_params.get("id_column", "id"),
            batch_size=runtime_params.get("batch_size", 4),
        )

    def define_transformations(self, records: List[Any], runtime_params: DistR2SqlParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR2SqlParams) -> Any:
        return _ingest(runtime_params, [r["data"]["tag"] for r in records])


# --------------------------------------------------------------------------------
# retry_on=(KeyError,)
# --------------------------------------------------------------------------------


def _probe(params: Any) -> None:
    """Ask the sink's mock users API for user 1: a 500 (``fail_first``) is a KeyError."""
    url = f"{_sink(params)}/api/{params['run']}/users/1"
    if httpx.get(url, timeout=10).status_code != 200:
        raise KeyError("user 1")


@transformation(
    "dist_r2_keyerror_step",
    retry=RetryConfig(max_attempts=2, min_wait_seconds=0, retry_on=(KeyError,)),
)
def dist_r2_keyerror_step(records: List[Dict[str, Any]], runtime_params: DistR2Params) -> List[Any]:
    _probe(runtime_params)
    return records


@transformation("dist_r2_keyerror_once")
def dist_r2_keyerror_once(records: List[Dict[str, Any]], runtime_params: DistR2Params) -> List[Any]:
    _probe(runtime_params)
    return records


class DistR2KeyErrorStep(AbstractPipeline[DistR2Params]):
    name = "dist_r2_keyerror_step"

    def define_jobs(self, runtime_params: DistR2Params) -> Any:
        yield job([{"id": i} for i in range(1, 5)])

    def define_transformations(self, records: List[Any], runtime_params: DistR2Params) -> Any:
        return [dist_r2_keyerror_step]

    def define_destination(self, records: List[Any], runtime_params: DistR2Params) -> Any:
        return _ingest(runtime_params, [r["id"] for r in records])


class DistR2KeyErrorJob(AbstractPipeline[DistR2Params]):
    name = "dist_r2_keyerror_job"
    job_retry = JobRetryConfig(max_retries=2, backoff_seconds=1, multiplier=1, retry_on=(KeyError,))

    def define_jobs(self, runtime_params: DistR2Params) -> Any:
        yield job([{"id": i} for i in range(1, 5)])

    def define_transformations(self, records: List[Any], runtime_params: DistR2Params) -> Any:
        return [dist_r2_keyerror_once]

    def define_destination(self, records: List[Any], runtime_params: DistR2Params) -> Any:
        return _ingest(runtime_params, [r["id"] for r in records])


# --------------------------------------------------------------------------------
# auth_type with no token
# --------------------------------------------------------------------------------


class DistR2Auth(AbstractPipeline[DistR2Params]):
    name = "dist_r2_auth"

    def define_jobs(self, runtime_params: DistR2Params) -> Any:
        yield job([{"id": 1}, {"id": 2}])
        yield job([{"id": 3}, {"id": 4}])

    def define_transformations(self, records: List[Any], runtime_params: DistR2Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR2Params) -> Any:
        url = f"{_sink(runtime_params)}/ingest/{runtime_params['run']}"
        body = {"records": [{"id": r["id"]} for r in records]}
        if runtime_params.get("scenario") == "basic_no_colon":
            return api_destination(url=url, body=body, auth_type="basic", auth_token="alice")
        return api_destination(
            url=url, body=body, auth_type="bearer", auth_token=os.getenv(UNSET_TOKEN_VAR, "")
        )


# --------------------------------------------------------------------------------
# id_based_api_source: a JSON object and response_key
# --------------------------------------------------------------------------------


class DistR2ApiSource(AbstractPipeline[DistR2Params]):
    name = "dist_r2_api_source"

    def define_source(self, runtime_params: DistR2Params) -> Any:
        scenario = runtime_params.get("scenario", "ok")
        response_key = {"ok": "users", "missing_key": "data", "no_key": None}.get(scenario, "users")
        auth: Dict[str, Any] = (
            {"auth_type": "apikey", "auth_token": os.getenv(UNSET_TOKEN_VAR, "")}
            if scenario == "empty_token"
            else {}
        )
        return id_based_api_source(
            base_url=f"{_sink(runtime_params)}/api/{runtime_params['run']}",
            endpoint_template="/users/batch",
            method="POST",
            body={"ids": [1, 2, 3]},
            response_key=response_key,
            **auth,
        )

    def define_transformations(self, records: List[Any], runtime_params: DistR2Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR2Params) -> Any:
        return _ingest(runtime_params, [r["data"]["id"] for r in records])


# --------------------------------------------------------------------------------
# A URL with credentials in its query, as a run parameter
# --------------------------------------------------------------------------------


class DistR2MaskedParams(DistR2Params, total=False):
    callback_url: Annotated[NotRequired[str], Param("A URL kept as a parameter", default="")]


class DistR2Masked(AbstractPipeline[DistR2MaskedParams]):
    name = "dist_r2_masked"

    def define_jobs(self, runtime_params: DistR2MaskedParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistR2MaskedParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR2MaskedParams) -> Any:
        return _ingest(runtime_params, [r["id"] for r in records])


# --------------------------------------------------------------------------------
# Many one-record jobs, for the live counters of a running execution
# --------------------------------------------------------------------------------


class DistR2CountersParams(DistR2Params, total=False):
    jobs: Annotated[NotRequired[int], Param("How many one-record jobs", default=30)]


class DistR2Counters(AbstractPipeline[DistR2CountersParams]):
    name = "dist_r2_counters"

    def define_jobs(self, runtime_params: DistR2CountersParams) -> Any:
        for i in range(1, runtime_params.get("jobs", 30) + 1):
            yield job([{"id": i}])

    def define_transformations(
        self, records: List[Any], runtime_params: DistR2CountersParams
    ) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR2CountersParams) -> Any:
        return _ingest(runtime_params, [r["id"] for r in records])
