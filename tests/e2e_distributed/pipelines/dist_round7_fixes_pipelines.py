"""Pipelines for the round-7 fixes over Kafka and real workers (``test_round7_fixes.py``).

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the workers see it, ``sql_url`` Postgres as the manager and workers see it.

    dist_r7_resume       ``size`` records ``{"id": 1..size}`` in one job, one ``PUT
                         /record/<run>/<id>`` each; the test makes the sink refuse some ids
                         once (``record_fail_once_ids``), so the destination's own retry
                         must send only what the failed attempt did not write
    dist_r7_sent_nothing three records; ``scenario="drop"`` drops every one in a per-record
                         step. A batch ``api_destination`` to ``/ingest/<run>`` whose health
                         probe answers ``head_status``
    dist_r7_unreachable  a per-record ``api_destination`` to port 1 of the sink's host (a
                         refused connection), its URL holding credentials, a path and a
                         token; ``scenario="health"`` probes it first
    dist_r7_body_param   a scalar ``run`` and a list ``tags`` on the API's run route
    dist_r7_dedup_key    ``enable_duplicate_records = False`` with a key *function* reading
                         ``order_id``; ``scenario="missing"`` sends records without it
    dist_r7_sql          ``sql_source`` over ``table``: ``scenario="empty_list"`` binds
                         ``IN {{ statuses }}`` to ``[]``, ``"bad_value"`` binds ``since``
                         (not a timestamp), ``"extract"`` puts values after ``FROM`` inside
                         ``EXTRACT`` and after ``IS DISTINCT FROM``
    dist_r7_retry_rule   ``job_retry`` set; a step raises ``DistR7Bad`` (a ``ValueError``,
                         in ``never_retry``) or ``DistR7Unlisted`` (in neither list)

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

from typing import Any, Dict, List, Optional

import httpx
from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    JobRetryConfig,
    Param,
    RetryConfig,
    RuntimeParams,
    api_destination,
    job,
    sql_source,
    transformation,
)
from tests.e2e.test_pipelines.each_record import each_record

SINK = "http://e2e-sink:8080"
FAST_RETRY = RetryConfig(max_attempts=3, min_wait_seconds=0.1, max_wait_seconds=1, multiplier=1)


def _sink(params: Any) -> str:
    return str(params.get("sink_url", SINK))


def _per_record(params: Any, key: str = "id") -> Any:
    """One ``PUT /record/<run>/<id>`` per record, the record as the body. ``key`` is the
    record's id field (``data.id`` for a source's rows, which come as ``{"data": row}``)."""
    return each_record(
        api_destination(
            url=f"{_sink(params)}/record/{params['run']}/{{{key}}}",
            method="PUT",
            retry_config=FAST_RETRY,
        )
    )


class DistR7Params(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    scenario: Annotated[NotRequired[str], Param("What to exercise", default="ok")]


# --------------------------------------------------------------------------------
# A destination retry resumes where the failed attempt stopped
# --------------------------------------------------------------------------------


class DistR7ResumeParams(DistR7Params, total=False):
    size: Annotated[NotRequired[int], Param("Records in the job", default=60)]


class DistR7Resume(AbstractPipeline[DistR7ResumeParams]):
    name = "dist_r7_resume"

    def define_jobs(self, runtime_params: DistR7ResumeParams) -> Any:
        yield job([{"id": i} for i in range(1, runtime_params.get("size", 60) + 1)])

    def define_transformations(self, records: List[Any], runtime_params: DistR7ResumeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR7ResumeParams) -> Any:
        return _per_record(runtime_params)


# --------------------------------------------------------------------------------
# A job whose transformations dropped every record sends nothing
# --------------------------------------------------------------------------------


class DistR7SentNothingParams(DistR7Params, total=False):
    head_status: Annotated[NotRequired[int], Param("What HEAD answers", default=200)]


@transformation("dist_r7_drop_all", per_record=True)
def dist_r7_drop_all(
    record: Dict[str, Any], runtime_params: DistR7SentNothingParams
) -> Optional[Dict[str, Any]]:
    return None if runtime_params.get("scenario") == "drop" else record


class DistR7SentNothing(AbstractPipeline[DistR7SentNothingParams]):
    name = "dist_r7_sent_nothing"

    def define_jobs(self, runtime_params: DistR7SentNothingParams) -> Any:
        yield job([{"id": 1}, {"id": 2}, {"id": 3}])

    def define_transformations(
        self, records: List[Any], runtime_params: DistR7SentNothingParams
    ) -> Any:
        return [dist_r7_drop_all]

    def define_destination(
        self, records: List[Any], runtime_params: DistR7SentNothingParams
    ) -> Any:
        run = runtime_params["run"]
        status = runtime_params.get("head_status", 200)
        return api_destination(
            url=f"{_sink(runtime_params)}/ingest/{run}?head_status={status}",
            body={"records": records},  # a batch: built from no records when all dropped
            headers={"X-Dist-R7-Run": run},  # a client of its own: a health result of its own
            retry_config=FAST_RETRY,
        )


# --------------------------------------------------------------------------------
# An unreachable API destination names its host, nothing more
# --------------------------------------------------------------------------------


class DistR7Unreachable(AbstractPipeline[DistR7Params]):
    name = "dist_r7_unreachable"

    def define_jobs(self, runtime_params: DistR7Params) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: DistR7Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR7Params) -> Any:
        host = httpx.URL(_sink(runtime_params)).host
        return each_record(
            api_destination(
                url=f"http://r7user:r7secret@{host}:1/r7/private/{{id}}?token=r7tok",
                health_check_enabled=runtime_params.get("scenario") == "health",
                retry_config=FAST_RETRY,
            )
        )


# --------------------------------------------------------------------------------
# A list parameter belongs in the run route's JSON body
# --------------------------------------------------------------------------------


class DistR7BodyParams(DistR7Params, total=False):
    tags: NotRequired[List[str]]


class DistR7BodyParam(AbstractPipeline[DistR7BodyParams]):
    name = "dist_r7_body_param"

    def define_jobs(self, runtime_params: DistR7BodyParams) -> Any:
        yield job([{"id": tag} for tag in runtime_params.get("tags", [])])

    def define_transformations(self, records: List[Any], runtime_params: DistR7BodyParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR7BodyParams) -> Any:
        return _per_record(runtime_params)


# --------------------------------------------------------------------------------
# A dedup_key function that raises KeyError
# --------------------------------------------------------------------------------


def dist_r7_order_key(record: Dict[str, Any], runtime_params: Any) -> Any:
    return record["order_id"]


class DistR7DedupKey(AbstractPipeline[DistR7Params]):
    name = "dist_r7_dedup_key"
    enable_duplicate_records = False
    dedup_key = staticmethod(dist_r7_order_key)

    def define_jobs(self, runtime_params: DistR7Params) -> Any:
        run = runtime_params["run"]
        if runtime_params.get("scenario") == "missing":
            yield job([{"id": 1}, {"id": 2}])
        else:
            yield job([{"id": i, "order_id": f"{run}-{i}"} for i in (1, 2)])

    def define_transformations(self, records: List[Any], runtime_params: DistR7Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR7Params) -> Any:
        return _per_record(runtime_params)


# --------------------------------------------------------------------------------
# sql_source: an empty list, a value the database refuses, FROM taking a value
# --------------------------------------------------------------------------------


class DistR7SqlParams(DistR7Params, total=False):
    sql_url: Annotated[NotRequired[str], Param("Postgres as the services see it", default="")]
    table: Annotated[NotRequired[str], Param("SQL table to read", default="test_events")]
    statuses: NotRequired[List[str]]
    since: Annotated[NotRequired[str], Param("A timestamp to bind", default="2000-01-01")]


DIST_R7_SQL_QUERIES = {
    "empty_list": "SELECT id, status FROM {{ table | ident }} WHERE status IN {{ statuses }} "
    "ORDER BY id LIMIT 5",
    "bad_value": "SELECT id, status FROM {{ table | ident }} "
    "WHERE created_at >= {{ since }}::timestamp ORDER BY id LIMIT 5",
    "extract": "SELECT id, status FROM {{ table | ident }} "
    "WHERE EXTRACT(YEAR FROM {{ since }}::timestamp) >= 2000 "
    "AND status IS DISTINCT FROM {{ scenario }} ORDER BY id LIMIT 5",
}


class DistR7Sql(AbstractPipeline[DistR7SqlParams]):
    name = "dist_r7_sql"

    def define_source(self, runtime_params: DistR7SqlParams) -> Any:
        scenario = runtime_params.get("scenario", "extract")
        query = DIST_R7_SQL_QUERIES.get(scenario, DIST_R7_SQL_QUERIES["extract"])
        return sql_source(connection_url=runtime_params.get("sql_url", ""), query=query)

    def define_transformations(self, records: List[Any], runtime_params: DistR7SqlParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR7SqlParams) -> Any:
        return _per_record(runtime_params, key="data.id")


# --------------------------------------------------------------------------------
# job_retry: an error it does not retry
# --------------------------------------------------------------------------------


class DistR7Bad(ValueError):
    """A ValueError: job_retry's never_retry holds ValueError."""


class DistR7Unlisted(Exception):
    """In neither retry_on nor never_retry."""


@transformation("dist_r7_raise")
def dist_r7_raise(records: List[Dict[str, Any]], runtime_params: DistR7Params) -> List[Any]:
    if runtime_params.get("scenario") == "never":
        raise DistR7Bad("dist_r7 bad data")
    raise DistR7Unlisted("dist_r7 unlisted")


class DistR7RetryRule(AbstractPipeline[DistR7Params]):
    name = "dist_r7_retry_rule"
    job_retry = JobRetryConfig(max_retries=2, backoff_seconds=1, multiplier=1)

    def define_jobs(self, runtime_params: DistR7Params) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistR7Params) -> Any:
        return [dist_r7_raise]

    def define_destination(self, records: List[Any], runtime_params: DistR7Params) -> Any:
        return _per_record(runtime_params)
