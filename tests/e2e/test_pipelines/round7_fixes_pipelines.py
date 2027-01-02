"""E2E pipelines for the round-7 fixes (``tests/e2e/test_round7_fixes.py``).

Each sends to the mock HTTP server (``tests/e2e/destinations/mock_api_server.py``) under a
per-test ``run`` key (``/gaps/{run}/{name}``), so tests never see each other's requests.

- ``e2e_r7_resume``: ``size`` records ``{"id": i}`` in one job to a per-record
  ``api_destination`` whose endpoint answers 503 to the first request it gets
  (``?fail_first=1``); the destination's own retry must send only what is left.
- ``e2e_r7_sent_nothing``: three records; ``scenario="drop"`` drops every one in a
  per-record step. The destination is a batch ``api_destination`` whose health probe
  answers 503 (``?head_status=503``): probing it fails the job, sending it POSTs a body.
- ``e2e_r7_unreachable``: a per-record ``api_destination`` to a port nothing listens on, its
  URL holding credentials, a path and a token; ``scenario="health"`` probes it first.
- ``e2e_r7_body_param``: a scalar ``run`` (query string) and a list ``tags`` (JSON body) on
  the API's run route.
- ``e2e_r7_dedup_key``: ``enable_duplicate_records = False`` with a key *function* reading
  ``order_id``; ``scenario="missing"`` sends records without it.
- ``e2e_r7_sql``: ``sql_source`` over the seeded ``test_events``: ``scenario="empty_list"``
  binds ``IN {{ statuses }}`` to ``[]``, ``scenario="bad_value"`` binds ``since`` (a value
  PostgreSQL cannot read as a timestamp), ``scenario="extract"`` puts values after ``FROM``
  inside ``EXTRACT`` and after ``IS DISTINCT FROM``, ``scenario="templated_batch"`` splits
  ids 1..6 by ``id_column`` with ``batch_size="{{ per_job }}"``.
- ``e2e_r7_retry_rule``: ``job_retry`` set; a step raises ``R7Bad`` (a ``ValueError``, in
  ``never_retry``) or ``R7Unlisted`` (in neither list).
"""

from typing import Any, Dict, List, Optional

import httpx
from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    JobRetryConfig,
    Param,
    RuntimeParams,
    api_destination,
    job,
    sql_source,
    transformation,
)
from tests.e2e.test_pipelines.framework_gaps_pipelines import (
    FAST_RETRY,
    MOCK_BASE,
    SQL_URL,
    gap_destination,
    gap_url,
)
from tests.e2e.test_pipelines.each_record import each_record

#: The mock HTTP server's host, on a port nothing listens on: a connection is refused.
UNREACHABLE_HOST = httpx.URL(MOCK_BASE).host
UNREACHABLE_PORT = 1


class R7Params(RuntimeParams, total=False):
    run: str
    scenario: Annotated[NotRequired[str], Param(default="ok")]


# ---------------------------------------------------------------------------
# A destination retry resumes where the failed attempt stopped
# ---------------------------------------------------------------------------


class R7ResumeParams(R7Params, total=False):
    size: Annotated[NotRequired[int], Param(default=40)]


class R7Resume(AbstractPipeline[R7ResumeParams]):
    name = "e2e_r7_resume"

    def define_jobs(self, runtime_params: R7ResumeParams) -> Any:
        yield job([{"id": i} for i in range(runtime_params.get("size", 40))])

    def define_transformations(self, records: List[Any], runtime_params: R7ResumeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R7ResumeParams) -> Any:
        # One request per record, 16 at a time; the first to arrive answers 503.
        return gap_destination(runtime_params.get("run", "x"), "resume", fail_first=1)


# ---------------------------------------------------------------------------
# A job whose transformations dropped every record sends nothing
# ---------------------------------------------------------------------------


@transformation("e2e_r7_drop_all", per_record=True)
def e2e_r7_drop_all(record: Dict[str, Any], runtime_params: R7Params) -> Optional[Dict[str, Any]]:
    return None if runtime_params.get("scenario") == "drop" else record


class R7SentNothing(AbstractPipeline[R7Params]):
    name = "e2e_r7_sent_nothing"

    def define_jobs(self, runtime_params: R7Params) -> Any:
        yield job([{"id": 1}, {"id": 2}, {"id": 3}])

    def define_transformations(self, records: List[Any], runtime_params: R7Params) -> Any:
        return [e2e_r7_drop_all]

    def define_destination(self, records: List[Any], runtime_params: R7Params) -> Any:
        run = runtime_params.get("run", "x")
        return api_destination(
            url=f"{gap_url(run, 'nothing')}?head_status=503",
            body={"records": records},  # a batch: built from no records when all dropped
            headers={"X-R7-Run": run},  # a client of its own: a health result of its own
            retry_config=FAST_RETRY,
        )


# ---------------------------------------------------------------------------
# An unreachable API destination names its host, nothing more
# ---------------------------------------------------------------------------


class R7Unreachable(AbstractPipeline[R7Params]):
    name = "e2e_r7_unreachable"

    def define_jobs(self, runtime_params: R7Params) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: R7Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R7Params) -> Any:
        return each_record(
            api_destination(
                url=(
                    f"http://r7user:r7secret@{UNREACHABLE_HOST}:{UNREACHABLE_PORT}"
                    "/r7/private/{id}?token=r7tok"
                ),
                health_check_enabled=runtime_params.get("scenario") == "health",
                retry_config=FAST_RETRY,
            )
        )


# ---------------------------------------------------------------------------
# A list parameter belongs in the run route's JSON body
# ---------------------------------------------------------------------------


class R7BodyParams(R7Params, total=False):
    tags: NotRequired[List[str]]


class R7BodyParam(AbstractPipeline[R7BodyParams]):
    name = "e2e_r7_body_param"

    def define_jobs(self, runtime_params: R7BodyParams) -> Any:
        yield job([{"tag": tag} for tag in runtime_params.get("tags", [])])

    def define_transformations(self, records: List[Any], runtime_params: R7BodyParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R7BodyParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "body")


# ---------------------------------------------------------------------------
# A dedup_key function that raises KeyError
# ---------------------------------------------------------------------------


def r7_order_key(record: Dict[str, Any], runtime_params: Any) -> Any:
    return record["order_id"]


class R7DedupKey(AbstractPipeline[R7Params]):
    name = "e2e_r7_dedup_key"
    enable_duplicate_records = False
    dedup_key = staticmethod(r7_order_key)

    def define_jobs(self, runtime_params: R7Params) -> Any:
        run = runtime_params.get("run", "x")
        if runtime_params.get("scenario") == "missing":
            yield job([{"id": 1}, {"id": 2}])
        else:
            yield job([{"id": i, "order_id": f"{run}-{i}"} for i in (1, 2)])

    def define_transformations(self, records: List[Any], runtime_params: R7Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R7Params) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "dedup")


# ---------------------------------------------------------------------------
# sql_source: an empty list, a value the database refuses, FROM taking a value
# ---------------------------------------------------------------------------


class R7SqlParams(R7Params, total=False):
    statuses: NotRequired[List[str]]
    since: Annotated[NotRequired[str], Param(default="2000-01-01")]
    per_job: Annotated[NotRequired[int], Param(default=2)]


R7_SQL_QUERIES = {
    "empty_list": "SELECT id, status FROM test_events WHERE status IN {{ statuses }} "
    "ORDER BY id LIMIT 5",
    "bad_value": "SELECT id, status FROM test_events WHERE created_at >= {{ since }}::timestamp "
    "ORDER BY id LIMIT 5",
    "extract": "SELECT id, status FROM test_events "
    "WHERE EXTRACT(YEAR FROM {{ since }}::timestamp) >= 2000 "
    "AND status IS DISTINCT FROM {{ scenario }} ORDER BY id LIMIT 5",
}


class R7Sql(AbstractPipeline[R7SqlParams]):
    name = "e2e_r7_sql"

    def define_source(self, runtime_params: R7SqlParams) -> Any:
        scenario = runtime_params.get("scenario", "extract")
        if scenario == "templated_batch":
            # batch_size as a template: it renders to text ("2"), which was refused.
            return sql_source(
                connection_url=SQL_URL,
                query="SELECT id, status FROM test_events WHERE id <= 6",
                id_column="id",
                batch_size="{{ per_job }}",
            )
        query = R7_SQL_QUERIES.get(scenario, R7_SQL_QUERIES["extract"])
        return sql_source(connection_url=SQL_URL, query=query)

    def define_transformations(self, records: List[Any], runtime_params: R7SqlParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R7SqlParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "sql")


# ---------------------------------------------------------------------------
# job_retry: the "not retried" log names the rule
# ---------------------------------------------------------------------------


class R7Bad(ValueError):
    """A ValueError: job_retry's never_retry holds ValueError."""


class R7Unlisted(Exception):
    """In neither retry_on nor never_retry."""


@transformation("e2e_r7_raise")
def e2e_r7_raise(records: List[Dict[str, Any]], runtime_params: R7Params) -> List[Any]:
    if runtime_params.get("scenario") == "never":
        raise R7Bad("e2e_r7 bad data")
    raise R7Unlisted("e2e_r7 unlisted")


class R7RetryRule(AbstractPipeline[R7Params]):
    name = "e2e_r7_retry_rule"
    job_retry = JobRetryConfig(max_retries=2, backoff_seconds=1, multiplier=1)

    def define_jobs(self, runtime_params: R7Params) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R7Params) -> Any:
        return [e2e_r7_raise]

    def define_destination(self, records: List[Any], runtime_params: R7Params) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "retry_rule")
