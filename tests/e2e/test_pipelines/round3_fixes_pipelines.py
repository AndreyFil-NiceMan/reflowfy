"""E2E pipelines for the round-3/4 fixes (``tests/e2e/test_round3_fixes.py``).

Each sends to the mock HTTP server (``tests/e2e/destinations/mock_api_server.py``) under a
per-test ``run`` key (``/gaps/{run}/{name}``), so tests never see each other's requests.

- ``e2e_r3_start_child``: a PushPipeline the others name; the API test pushes it
  ``{"records": []}``, which the manager refuses.
- ``e2e_r3_start_bad_records``: a step calls ``start_pipeline`` with a dict
  (``scenario="dict"``) or a string (``scenario="str"``) as ``records``.
- ``e2e_r3_dedup``: ``enable_duplicate_records = False``, ``dedup_key = "order_id"``; two
  jobs (three orders), or ``scenario="missing_key"``: a record with no ``order_id``.
- ``e2e_r3_leaky``: an error that quotes a URL with ``api_key=<secret>`` in its query: a
  step that calls it (``scenario="step"``, the URL in the job's error message) or an
  ``api_destination`` sending to it (``scenario="destination"``, a 404: the URL is in the
  stored traceback).
- ``e2e_r3_bad_request``: an ``api_destination`` httpx refuses to send: a newline in the
  bearer token (``token_newline``) or in a header (``header_newline``), or an ``ftp://``
  URL (``bad_scheme``). Health checks are off, so the send itself fails; a step retry of
  three attempts would show in the job's ``step_retries`` if it were retried.
- ``e2e_r3_elastic``: ``elastic_source`` with a misspelt ``window_mode`` (literal, or a
  template resolved at planning), or an index that does not exist.
- ``e2e_r3_query_only``: scalar parameters only (query string), one one-record job.
- ``e2e_r3_ids_not_found``: ``id_based_api_source`` per id against the mock API's
  ``/users/{id}``; id 100000 answers 404.
- ``e2e_r3_job_retry_defaults``: ``job_retry = JobRetryConfig()`` with its default
  ``retry_on``, one job.

They also show that pipelines declared the way 0f7a9de / 5330244 / 9b44853 now require
(a ``Literal`` parameter whose default is one of its choices, step functions taking
``(records, runtime_params)``) load and run.
"""

import os
from typing import Any, Dict, List, Literal

import httpx
from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    JobRetryConfig,
    Param,
    PushPipeline,
    RetryConfig,
    RuntimeParams,
    api_destination,
    id_based_api_source,
    job,
    start_pipeline,
    transformation,
)
from tests.e2e.test_pipelines.framework_gaps_pipelines import gap_destination, gap_url
from tests.e2e.test_pipelines.sources import e2e_elastic

MOCK_API_URL = os.getenv("MOCK_API_URL", "http://reflofy-e2e-mock-api:8092")
#: A step retry that would retry a request httpx refuses, were it not permanent.
THREE_ATTEMPTS = RetryConfig(max_attempts=3, min_wait_seconds=0.1, max_wait_seconds=1, multiplier=1)


class R3Params(RuntimeParams, total=False):
    run: str
    scenario: Annotated[NotRequired[str], Param(default="ok")]


# ---------------------------------------------------------------------------
# start_pipeline(records=<dict | str>)
# ---------------------------------------------------------------------------


class R3StartChild(PushPipeline[R3Params]):
    name = "e2e_r3_start_child"
    records_per_job = 10

    def define_transformations(self, records: List[Any], runtime_params: R3Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R3Params) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "child")


@transformation("e2e_r3_start_bad_records")
def e2e_r3_start_bad_records(records: List[Dict[str, Any]], runtime_params: R3Params) -> List[Any]:
    bad: Any = {"id": 1} if runtime_params.get("scenario") == "dict" else "abc"
    start_pipeline("e2e_r3_start_child", records=bad)
    return records


class R3StartBadRecords(AbstractPipeline[R3Params]):
    name = "e2e_r3_start_bad_records"

    def define_jobs(self, runtime_params: R3Params) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R3Params) -> Any:
        return [e2e_r3_start_bad_records]

    def define_destination(self, records: List[Any], runtime_params: R3Params) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "out")


# ---------------------------------------------------------------------------
# Content dedup by dedup_key
# ---------------------------------------------------------------------------


class R3Dedup(AbstractPipeline[R3Params]):
    name = "e2e_r3_dedup"
    enable_duplicate_records = False
    dedup_key = "order_id"

    def define_jobs(self, runtime_params: R3Params) -> Any:
        if runtime_params.get("scenario") == "missing_key":
            yield job([{"order_id": 1}, {"name": "no order id"}])
            return
        yield job([{"order_id": 1}, {"order_id": 2}])
        yield job([{"order_id": 3}])

    def define_transformations(self, records: List[Any], runtime_params: R3Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R3Params) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "dedup")


# ---------------------------------------------------------------------------
# An error quoting a URL with a credential in its query
# ---------------------------------------------------------------------------


class R3LeakyParams(R3Params, total=False):
    #: Not credential-named on purpose: the value must reach the URL as given.
    leak_value: Annotated[NotRequired[str], Param(default="")]


def _leaky_url(runtime_params: R3LeakyParams) -> str:
    base = gap_url(runtime_params.get("run", "x"), "leak")
    return f"{base}?status=404&api_key={runtime_params.get('leak_value', '')}"


@transformation("e2e_r3_leaky_step")
def e2e_r3_leaky_step(records: List[Dict[str, Any]], runtime_params: R3LeakyParams) -> List[Any]:
    # A 404: HTTPStatusError's message quotes the request URL, query included.
    httpx.post(_leaky_url(runtime_params), json={}, timeout=10).raise_for_status()
    return records


class R3Leaky(AbstractPipeline[R3LeakyParams]):
    name = "e2e_r3_leaky"

    def define_jobs(self, runtime_params: R3LeakyParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R3LeakyParams) -> Any:
        return [e2e_r3_leaky_step] if runtime_params.get("scenario") == "step" else []

    def define_destination(self, records: List[Any], runtime_params: R3LeakyParams) -> Any:
        if runtime_params.get("scenario") == "step":
            return gap_destination(runtime_params.get("run", "x"), "out")
        return api_destination(
            url=_leaky_url(runtime_params),
            body={"records": records},
            health_check_enabled=False,
            retry_config=THREE_ATTEMPTS,
        )


# ---------------------------------------------------------------------------
# A request httpx refuses to send
# ---------------------------------------------------------------------------


class R3BadRequestParams(R3Params, total=False):
    #: Goes into the header or token after a newline; never in an error.
    hidden: Annotated[NotRequired[str], Param(default="")]


class R3BadRequest(AbstractPipeline[R3BadRequestParams]):
    name = "e2e_r3_bad_request"

    def define_jobs(self, runtime_params: R3BadRequestParams) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: R3BadRequestParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R3BadRequestParams) -> Any:
        scenario = runtime_params.get("scenario", "ok")
        hidden = runtime_params.get("hidden", "")
        url = gap_url(runtime_params.get("run", "x"), "bad")
        options: Dict[str, Any] = {}
        if scenario == "token_newline":
            options = {"auth_type": "bearer", "auth_token": f"tok\n{hidden}"}
        elif scenario == "header_newline":
            options = {"headers": {"X-Api-Key": f"key\n{hidden}"}}
        elif scenario == "bad_scheme":
            url = "ftp" + url[url.index(":") :]
        return api_destination(
            url=url,
            body={"records": records},
            health_check_enabled=False,
            retry_config=THREE_ATTEMPTS,
            **options,
        )


# ---------------------------------------------------------------------------
# elastic_source: a misspelt window_mode, a missing index
# ---------------------------------------------------------------------------


class R3ElasticParams(R3Params, total=False):
    window_mode: Annotated[NotRequired[str], Param(default="snapshot")]
    index: Annotated[NotRequired[str], Param(default="e2e-test-events")]


class R3Elastic(AbstractPipeline[R3ElasticParams]):
    name = "e2e_r3_elastic"

    def define_source(self, runtime_params: R3ElasticParams) -> Any:
        scenario = runtime_params.get("scenario", "ok")
        # "template": resolved only once split() runs, so checked at planning.
        mode = (
            "{{ window_mode }}"
            if scenario == "template"
            else runtime_params.get("window_mode", "snapshot")
        )
        return e2e_elastic(
            index=runtime_params.get("index", "e2e-test-events"),
            base_query={"query": {"match_all": {}}, "sort": [{"user_id": "asc"}]},
            docs_per_job=100,
            window_mode=mode,
        )

    def define_transformations(self, records: List[Any], runtime_params: R3ElasticParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R3ElasticParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "es")


# ---------------------------------------------------------------------------
# Query-string parameters only (the API's run route; DLQ dispatch)
# ---------------------------------------------------------------------------


class R3QueryOnlyParams(RuntimeParams, total=False):
    run: str
    # 0f7a9de: a Literal's default must be one of its choices.
    flavour: Annotated[NotRequired[Literal["plain", "spicy"]], Param(default="plain")]


class R3QueryOnly(AbstractPipeline[R3QueryOnlyParams]):
    name = "e2e_r3_query_only"

    def define_jobs(self, runtime_params: R3QueryOnlyParams) -> Any:
        yield job([{"id": 1, "flavour": runtime_params.get("flavour", "plain")}])

    def define_transformations(self, records: List[Any], runtime_params: R3QueryOnlyParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R3QueryOnlyParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "q")


# ---------------------------------------------------------------------------
# id_based_api_source: an id that answers 404
# ---------------------------------------------------------------------------


class R3IdsNotFound(AbstractPipeline[R3Params]):
    name = "e2e_r3_ids_not_found"

    def define_source(self, runtime_params: R3Params) -> Any:
        return id_based_api_source(
            base_url=MOCK_API_URL,
            endpoint_template="/users/{id}",
            ids=[1, 2, 100000],
        )

    def define_transformations(self, records: List[Any], runtime_params: R3Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R3Params) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "ids")


# ---------------------------------------------------------------------------
# job_retry with its default retry_on
# ---------------------------------------------------------------------------


class R3JobRetryDefaults(AbstractPipeline[R3Params]):
    name = "e2e_r3_job_retry_defaults"
    job_retry = JobRetryConfig()

    def define_jobs(self, runtime_params: R3Params) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R3Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R3Params) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "jr")
