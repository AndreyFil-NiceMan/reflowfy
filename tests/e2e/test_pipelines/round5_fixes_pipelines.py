"""E2E pipelines for the round-5 fixes (``tests/e2e/test_round5_fixes.py``).

Each sends to the mock HTTP server (``tests/e2e/destinations/mock_api_server.py``) under a
per-test ``run`` key (``/gaps/{run}/{name}``), so tests never see each other's requests.

- ``e2e_r5_push``: a PushPipeline that declares a parameter (``tag``), stamped on every
  record by a step; ``/run`` must not warn that ``records`` is undeclared.
- ``e2e_r5_dedup``: ``enable_duplicate_records = False``, ``dedup_key = "sku"``; one job
  whose second record has no ``sku``.
- ``e2e_r5_traceback``: a step raises an error quoting ``postgresql://reflow:<pw>@db``,
  ``pw`` derived from ``run`` (``"R5PW" + run`` without dashes), so the password is in the
  stored message and traceback but not in the job's params.
- ``e2e_r5_header_newline``: a header value with a newline then ``hidden``, on an
  ``api_destination`` (``scenario="destination"``) or an ``id_based_api_source``
  (``scenario="source"``); httpx refuses both requests.
- ``e2e_r5_forgets_return``: a batch step that returns None.
- ``e2e_r5_shrink``: two steps; once the first ran (it writes ``r5_first_ran``),
  ``define_transformations`` returns none (``scenario="shrink"``) or only the second
  (``scenario="replace"``).
- ``e2e_r5_health``: a per-record ``api_destination`` whose URL's HEAD answers
  ``head_status`` (the mock's ``/gaps`` HEAD reads it from the query); a client header
  unique to the run keeps its health result out of every other destination's cache.
"""

import os
from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    Param,
    PushPipeline,
    RetryConfig,
    RuntimeParams,
    api_destination,
    id_based_api_source,
    job,
    transformation,
)
from tests.e2e.test_pipelines.framework_gaps_pipelines import (
    FAST_RETRY,
    gap_destination,
    gap_url,
)
from tests.e2e.test_pipelines.each_record import each_record

MOCK_API_URL = os.getenv("MOCK_API_URL", "http://reflofy-e2e-mock-api:8092")
#: A step retry that would retry a request httpx refuses, were it not permanent.
THREE_ATTEMPTS = RetryConfig(max_attempts=3, min_wait_seconds=0.1, max_wait_seconds=1, multiplier=1)


class R5Params(RuntimeParams, total=False):
    run: str
    scenario: Annotated[NotRequired[str], Param(default="ok")]


def r5_password(run: str) -> str:
    """The password ``e2e_r5_traceback`` quotes: not a run parameter, so not in the job."""
    return "R5PW" + run.replace("-", "")


# ---------------------------------------------------------------------------
# A PushPipeline with a declared parameter
# ---------------------------------------------------------------------------


class R5PushParams(RuntimeParams, total=False):
    run: str
    tag: Annotated[NotRequired[str], Param(default="none")]


@transformation("e2e_r5_stamp_tag")
def e2e_r5_stamp_tag(records: List[Dict[str, Any]], runtime_params: R5PushParams) -> List[Any]:
    return [{**r, "tag": runtime_params.get("tag", "none")} for r in records]


class R5Push(PushPipeline[R5PushParams]):
    name = "e2e_r5_push"
    records_per_job = 10

    def define_transformations(self, records: List[Any], runtime_params: R5PushParams) -> Any:
        return [e2e_r5_stamp_tag]

    def define_destination(self, records: List[Any], runtime_params: R5PushParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "push")


# ---------------------------------------------------------------------------
# A missing dedup_key field
# ---------------------------------------------------------------------------


class R5Dedup(AbstractPipeline[R5Params]):
    name = "e2e_r5_dedup"
    enable_duplicate_records = False
    dedup_key = "sku"

    def define_jobs(self, runtime_params: R5Params) -> Any:
        yield job([{"sku": "a"}, {"name": "no sku"}])

    def define_transformations(self, records: List[Any], runtime_params: R5Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R5Params) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "dedup")


# ---------------------------------------------------------------------------
# A URL password in the stored traceback
# ---------------------------------------------------------------------------


@transformation("e2e_r5_traceback_step")
def e2e_r5_traceback_step(records: List[Dict[str, Any]], runtime_params: R5Params) -> List[Any]:
    password = r5_password(runtime_params.get("run", "x"))
    # As a driver quotes the URL it failed to reach.
    raise RuntimeError(f"could not connect to postgresql://reflow:{password}@db:5432/app")


class R5Traceback(AbstractPipeline[R5Params]):
    name = "e2e_r5_traceback"

    def define_jobs(self, runtime_params: R5Params) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R5Params) -> Any:
        return [e2e_r5_traceback_step]

    def define_destination(self, records: List[Any], runtime_params: R5Params) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "tb")


# ---------------------------------------------------------------------------
# A header value with a newline: api_destination, id_based_api_source
# ---------------------------------------------------------------------------


class R5HeaderParams(R5Params, total=False):
    #: Goes into the header after a newline; never in an error or a traceback.
    hidden: Annotated[NotRequired[str], Param(default="")]


class R5HeaderNewline(AbstractPipeline[R5HeaderParams]):
    name = "e2e_r5_header_newline"

    def define_source(self, runtime_params: R5HeaderParams) -> Any:
        headers: Dict[str, str] = {}
        if runtime_params.get("scenario") == "source":
            headers = {"X-Api-Key": f"key\n{runtime_params.get('hidden', '')}"}
        return id_based_api_source(
            base_url=MOCK_API_URL,
            endpoint_template="/users/{id}",
            ids=[1],
            headers=headers,
            health_check_enabled=False,
        )

    def define_transformations(self, records: List[Any], runtime_params: R5HeaderParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R5HeaderParams) -> Any:
        url = gap_url(runtime_params.get("run", "x"), "hdr")
        headers: Dict[str, str] = {}
        if runtime_params.get("scenario") == "destination":
            headers = {"X-Api-Key": f"key\n{runtime_params.get('hidden', '')}"}
        return api_destination(
            url=url,
            body={"records": records},
            headers=headers,
            health_check_enabled=False,
            retry_config=THREE_ATTEMPTS,
        )


# ---------------------------------------------------------------------------
# A batch step that returns None
# ---------------------------------------------------------------------------


@transformation("e2e_r5_forgets_return")
def e2e_r5_forgets_return(records: List[Dict[str, Any]], runtime_params: R5Params) -> None:
    for record in records:
        record["seen"] = True  # changes the records in place, then forgets to return them


class R5ForgetsReturn(AbstractPipeline[R5Params]):
    name = "e2e_r5_forgets_return"

    def define_jobs(self, runtime_params: R5Params) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: R5Params) -> Any:
        return [e2e_r5_forgets_return]

    def define_destination(self, records: List[Any], runtime_params: R5Params) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "none")


# ---------------------------------------------------------------------------
# define_transformations that shrinks after a step ran
# ---------------------------------------------------------------------------


class R5ShrinkParams(R5Params, total=False):
    r5_first_ran: Annotated[bool, Param(internal=True)]  # written by e2e_r5_first


@transformation("e2e_r5_first")
def e2e_r5_first(records: List[Dict[str, Any]], runtime_params: R5ShrinkParams) -> List[Any]:
    runtime_params["r5_first_ran"] = True
    return records


@transformation("e2e_r5_second")
def e2e_r5_second(records: List[Dict[str, Any]], runtime_params: R5ShrinkParams) -> List[Any]:
    return records


class R5Shrink(AbstractPipeline[R5ShrinkParams]):
    name = "e2e_r5_shrink"

    def define_jobs(self, runtime_params: R5ShrinkParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R5ShrinkParams) -> Any:
        if not runtime_params.get("r5_first_ran"):
            return [e2e_r5_first, e2e_r5_second]
        return [] if runtime_params.get("scenario") == "shrink" else [e2e_r5_second]

    def define_destination(self, records: List[Any], runtime_params: R5ShrinkParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "shrink")


# ---------------------------------------------------------------------------
# The destination's health probe answers 501 or 503
# ---------------------------------------------------------------------------


class R5HealthParams(R5Params, total=False):
    head_status: Annotated[NotRequired[int], Param(default=200)]


class R5Health(AbstractPipeline[R5HealthParams]):
    name = "e2e_r5_health"

    def define_jobs(self, runtime_params: R5HealthParams) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: R5HealthParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R5HealthParams) -> Any:
        run = runtime_params.get("run", "x")
        status = runtime_params.get("head_status", 200)
        return each_record(
            api_destination(
                url=f"{gap_url(run, 'health')}?head_status={status}",
                headers={"X-R5-Run": run},  # a client of its own: a health result of its own
                retry_config=FAST_RETRY,
            )
        )
