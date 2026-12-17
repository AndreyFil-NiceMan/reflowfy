"""E2E pipelines for the round-2 fixes (``tests/e2e/test_round2_fixes.py``).

Each sends to the mock API (``tests/e2e/destinations/mock_api_server.py``) under a
per-test ``run`` key (``/gaps/{run}/{name}``), so tests never see each other's requests.

- ``e2e_r2_sql``: an ``sql_source`` split by ``id_column`` over a table the test creates
  (sparse ids, rows with a NULL id); ``scenario="dollar"`` puts a value inside
  ``$$ … $$``; ``batch_size`` and ``id_column`` come from the params, so a test can give
  ``0`` or a text column.
- ``e2e_r2_keyerror_step``: a batch step that raises ``KeyError`` when the mock answers
  503 (its first call per run), with ``retry=RetryConfig(retry_on=(KeyError,))``.
- ``e2e_r2_keyerror_job``: the same step without a step retry, and
  ``job_retry = JobRetryConfig(retry_on=(KeyError,))``.
- ``e2e_r2_auth``: an ``api_destination`` with ``auth_type`` and an empty token (an unset
  variable), or ``basic`` with a token that has no ``:``.
- ``e2e_r2_api_source``: an ``id_based_api_source`` in batch mode against the mock API's
  ``POST /users/batch`` (a JSON object ``{"users": [...], "count": n}``): no
  ``response_key``, a missing one, the right one, or an empty ``auth_token``.
- ``e2e_r2_masked``: one job; ``callback_url`` is a URL with credentials in its query.
- ``e2e_r2_counters``: ``jobs`` jobs of one record each (run it with a ``rate_limit``).
"""

import os
from typing import Any, Dict, List

import httpx
from typing_extensions import Annotated, NotRequired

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
from tests.e2e.test_pipelines.framework_gaps_pipelines import (
    SQL_URL,
    gap_destination,
    gap_url,
)

MOCK_API_URL = os.getenv("MOCK_API_URL", "http://reflofy-e2e-mock-api:8092")
#: Never set on the stack: an auth_token read from it is empty.
UNSET_TOKEN_VAR = "E2E_R2_TOKEN_NOBODY_SETS"


class R2Params(RuntimeParams, total=False):
    run: str
    scenario: Annotated[NotRequired[str], Param(default="ok")]


# ---------------------------------------------------------------------------
# sql_source: NULL ids, sparse ids, batch_size, a non-integer id_column, $$ … $$
# ---------------------------------------------------------------------------


class R2SqlParams(R2Params, total=False):
    table: str
    id_column: Annotated[NotRequired[str], Param(default="id")]
    batch_size: Annotated[NotRequired[int], Param(default=4)]


class R2Sql(AbstractPipeline[R2SqlParams]):
    name = "e2e_r2_sql"

    def define_source(self, runtime_params: R2SqlParams) -> Any:
        query = "SELECT id, tag FROM {{ table | ident }}"
        if runtime_params.get("scenario") == "dollar":
            query += " WHERE tag <> $$ {{ run }} $$"
        return sql_source(
            connection_url=SQL_URL,
            query=query,
            id_column=runtime_params.get("id_column", "id"),
            batch_size=runtime_params.get("batch_size", 4),
        )

    def define_transformations(self, records: List[Any], runtime_params: R2SqlParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R2SqlParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "sql")


# ---------------------------------------------------------------------------
# retry_on=(KeyError,): a step retry and a job retry
# ---------------------------------------------------------------------------


def _probe(run: str) -> None:
    """Ask the mock, which answers 503 to the first call of the run: a KeyError then."""
    response = httpx.post(f"{gap_url(run, 'probe')}?fail_first=1", json={}, timeout=10)
    if response.status_code >= 300:
        raise KeyError("lookup")


@transformation(
    "e2e_r2_keyerror_step",
    retry=RetryConfig(max_attempts=2, min_wait_seconds=0, retry_on=(KeyError,)),
)
def e2e_r2_keyerror_step(records: List[Dict[str, Any]], runtime_params: R2Params) -> List[Any]:
    _probe(runtime_params.get("run", "x"))
    return records


@transformation("e2e_r2_keyerror_once")
def e2e_r2_keyerror_once(records: List[Dict[str, Any]], runtime_params: R2Params) -> List[Any]:
    _probe(runtime_params.get("run", "x"))
    return records


class R2KeyErrorStep(AbstractPipeline[R2Params]):
    name = "e2e_r2_keyerror_step"

    def define_jobs(self, runtime_params: R2Params) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: R2Params) -> Any:
        return [e2e_r2_keyerror_step]

    def define_destination(self, records: List[Any], runtime_params: R2Params) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "out")


class R2KeyErrorJob(AbstractPipeline[R2Params]):
    name = "e2e_r2_keyerror_job"
    job_retry = JobRetryConfig(max_retries=2, backoff_seconds=1, multiplier=1, retry_on=(KeyError,))

    def define_jobs(self, runtime_params: R2Params) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: R2Params) -> Any:
        return [e2e_r2_keyerror_once]

    def define_destination(self, records: List[Any], runtime_params: R2Params) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "out")


# ---------------------------------------------------------------------------
# auth_type with an empty token
# ---------------------------------------------------------------------------


class R2Auth(AbstractPipeline[R2Params]):
    name = "e2e_r2_auth"

    def define_jobs(self, runtime_params: R2Params) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: R2Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R2Params) -> Any:
        url = gap_url(runtime_params.get("run", "x"), "auth")
        if runtime_params.get("scenario") == "basic_no_colon":
            return api_destination(
                url=url, body={"records": records}, auth_type="basic", auth_token="alice"
            )
        return api_destination(
            url=url,
            body={"records": records},
            auth_type="bearer",
            auth_token=os.getenv(UNSET_TOKEN_VAR, ""),
        )


# ---------------------------------------------------------------------------
# id_based_api_source: a JSON object response and response_key
# ---------------------------------------------------------------------------


class R2ApiSource(AbstractPipeline[R2Params]):
    name = "e2e_r2_api_source"

    def define_source(self, runtime_params: R2Params) -> Any:
        scenario = runtime_params.get("scenario", "ok")
        response_key = {"ok": "users", "missing_key": "data", "no_key": None}.get(scenario, "users")
        auth: Dict[str, Any] = (
            {"auth_type": "apikey", "auth_token": os.getenv(UNSET_TOKEN_VAR, "")}
            if scenario == "empty_token"
            else {}
        )
        return id_based_api_source(
            base_url=MOCK_API_URL,
            endpoint_template="/users/batch",
            method="POST",
            body={"ids": [1, 2, 3]},
            response_key=response_key,
            **auth,
        )

    def define_transformations(self, records: List[Any], runtime_params: R2Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R2Params) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "src")


# ---------------------------------------------------------------------------
# A URL with credentials in its query, as a run parameter
# ---------------------------------------------------------------------------


class R2MaskedParams(R2Params, total=False):
    callback_url: str


class R2Masked(AbstractPipeline[R2MaskedParams]):
    name = "e2e_r2_masked"

    def define_jobs(self, runtime_params: R2MaskedParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R2MaskedParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R2MaskedParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "masked")


# ---------------------------------------------------------------------------
# Many one-record jobs, for the live counters of a running execution
# ---------------------------------------------------------------------------


class R2CountersParams(R2Params, total=False):
    jobs: Annotated[NotRequired[int], Param(default=30)]


class R2Counters(AbstractPipeline[R2CountersParams]):
    name = "e2e_r2_counters"

    def define_jobs(self, runtime_params: R2CountersParams) -> Any:
        for i in range(runtime_params.get("jobs", 30)):
            yield job([{"id": i}])

    def define_transformations(self, records: List[Any], runtime_params: R2CountersParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R2CountersParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "counters")
