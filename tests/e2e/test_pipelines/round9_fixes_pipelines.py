"""E2E pipelines for the round-9 fixes (``tests/e2e/test_round9_fixes.py``).

Each sends to the mock HTTP server (``tests/e2e/destinations/mock_api_server.py``) under a
per-test ``run`` key (``/gaps/{run}/{name}``), so tests never see each other's requests.

- ``e2e_r9_query``: one job, one record, a per-record ``api_destination`` with
  ``params={"v": "{version}"}``. By ``scenario`` the record's ``version`` is a dict
  (``dict``), a list holding a list (``nested``) or a string (``ok``); ``get_body`` builds
  an ``api_destination(method="GET", body=...)`` instead. ``job_retry`` is on, so a
  failure that is retried would show.
- ``e2e_r9_fail_once``: one job of one record to ``/gaps/{run}/retry?fail_first=1`` with
  no destination retry: the first run fails (a 503), a retried job succeeds.
- ``e2e_r9_secret_headers``: an ``id_based_api_source`` (the mock users API, ids 1 and 2)
  with a literal ``X-R9-Key`` header beside the public ``Accept`` and ``User-Agent``.
- ``e2e_r9_hook_error``: ``define_destination`` raises a ``ConnectionError``
  (``scenario="connection"``) or a ``SourceError`` (``scenario="source"``); ``job_retry``
  retries once after a second.
- ``e2e_r9_local_steps``: ``define_transformations`` declares a ``@transformation`` and a
  ``BaseTransformation`` subclass inside itself and returns both (two steps, so the hook
  runs again before the second and declares them again); the first stamps ``tag``.
- ``e2e_r9_bad_build``: ``define_destination`` builds an ``api_destination`` with
  ``retry_config=3`` (``scenario="retry_config"``) or a ``kafka_destination`` with
  ``compression_type="brotli"`` (``scenario="compression"``); ``job_retry`` is on.
- ``e2e_r9_optional_unhealthy``: ``fan_out`` of ``/gaps/{run}/main`` and an optional
  ``/gaps/{run}/opt?head_status=503`` (its HEAD answers 503: unhealthy). A client header
  unique to the run keeps its health result out of every other destination's cache.
"""

import os
from typing import Any, Dict, List, cast

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    BaseTransformation,
    JobRetryConfig,
    Param,
    RetryConfig,
    RuntimeParams,
    SourceError,
    api_destination,
    fan_out,
    id_based_api_source,
    job,
    kafka_destination,
    transformation,
)
from tests.e2e.test_pipelines.framework_gaps_pipelines import (
    FAST_RETRY,
    NO_RETRY,
    gap_destination,
    gap_url,
)
from tests.e2e.test_pipelines.each_record import each_record

MOCK_API_URL = os.getenv("MOCK_API_URL", "http://reflofy-e2e-mock-api:8092")
#: One retry a second later: a failure job_retry would retry shows as retry_count 1.
ONE_RETRY = JobRetryConfig(max_retries=1, backoff_seconds=1, multiplier=1)
#: A literal value in a header of a declared secret mapping: hidden in every job row.
LITERAL_HEADER = "r9-literal-header-value"


class R9Params(RuntimeParams, total=False):
    run: str
    scenario: Annotated[NotRequired[str], Param(default="ok")]


# ---------------------------------------------------------------------------
# api_destination: a dict / nested-list query value per record, a GET with a body
# ---------------------------------------------------------------------------


class R9Query(AbstractPipeline[R9Params]):
    name = "e2e_r9_query"
    job_retry = ONE_RETRY

    def define_jobs(self, runtime_params: R9Params) -> Any:
        version: Dict[str, Any] = {
            "dict": {"version": {"major": 1}},
            "nested": {"version": [[1, 2]]},
        }.get(runtime_params.get("scenario", "ok"), {"version": "v1"})
        yield job([{"id": 1, **version}])

    def define_transformations(self, records: List[Any], runtime_params: R9Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R9Params) -> Any:
        url = gap_url(runtime_params.get("run", "x"), "query")
        if runtime_params.get("scenario") == "get_body":
            return api_destination(url=url, method="GET", body={"records": records})
        return each_record(
            api_destination(url=url, params={"v": "{version}"}, retry_config=FAST_RETRY)
        )


class R9FailOnce(AbstractPipeline[R9Params]):
    name = "e2e_r9_fail_once"

    def define_jobs(self, runtime_params: R9Params) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R9Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R9Params) -> Any:
        run = runtime_params.get("run", "x")
        return gap_destination(run, "retry", fail_first=1, retry_config=NO_RETRY)


# ---------------------------------------------------------------------------
# id_based_api_source: every header of the declared secret mapping is hidden
# ---------------------------------------------------------------------------


class R9SecretHeaders(AbstractPipeline[R9Params]):
    name = "e2e_r9_secret_headers"

    def define_source(self, runtime_params: R9Params) -> Any:
        return id_based_api_source(
            base_url=MOCK_API_URL,
            endpoint_template="/users/{id}",
            ids=[1, 2],
            headers={
                "X-R9-Key": LITERAL_HEADER,
                "Accept": "application/json",
                "User-Agent": "reflowfy-e2e-r9",
            },
        )

    def define_transformations(self, records: List[Any], runtime_params: R9Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R9Params) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "src")


# ---------------------------------------------------------------------------
# A hook's error is counted under its own type, not PipelineError
# ---------------------------------------------------------------------------


class R9HookError(AbstractPipeline[R9Params]):
    name = "e2e_r9_hook_error"
    job_retry = ONE_RETRY

    def define_jobs(self, runtime_params: R9Params) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R9Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R9Params) -> Any:
        if runtime_params.get("scenario") == "source":
            raise SourceError("e2e_r9_lookup", "r9 lookup table unavailable", None)
        raise ConnectionError("r9 sink unreachable")


# ---------------------------------------------------------------------------
# Transformations declared inside define_transformations
# ---------------------------------------------------------------------------


class R9LocalParams(R9Params, total=False):
    tag: Annotated[NotRequired[str], Param(default="t0")]


class R9LocalSteps(AbstractPipeline[R9LocalParams]):
    name = "e2e_r9_local_steps"

    def define_jobs(self, runtime_params: R9LocalParams) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: R9LocalParams) -> Any:
        tag = runtime_params.get("tag", "t0")

        @transformation("e2e_r9_local_stamp")
        def stamp(records: List[Dict[str, Any]], params: R9LocalParams) -> List[Dict[str, Any]]:
            return [{**r, "tag": tag} for r in records]

        class E2ER9LocalCount(BaseTransformation):
            name = "e2e_r9_local_count"

            def apply(
                self, records: List[Any], runtime_params: Dict[str, Any]
            ) -> List[Dict[str, Any]]:
                return [{**r, "steps": 2} for r in records]

        return [stamp, E2ER9LocalCount()]

    def define_destination(self, records: List[Any], runtime_params: R9LocalParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "local")


# ---------------------------------------------------------------------------
# retry_config / compression_type refused when the destination is built
# ---------------------------------------------------------------------------


class R9BadBuild(AbstractPipeline[R9Params]):
    name = "e2e_r9_bad_build"
    job_retry = ONE_RETRY

    def define_jobs(self, runtime_params: R9Params) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R9Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R9Params) -> Any:
        run = runtime_params.get("run", "x")
        scenario = runtime_params.get("scenario", "ok")
        if scenario == "retry_config":
            return each_record(
                api_destination(url=gap_url(run, "build"), retry_config=cast(RetryConfig, 3))
            )
        if scenario == "compression":
            return kafka_destination(
                bootstrap_servers="reflofy-e2e-kafka:9092",
                topic="e2e-r9-bad-build",
                compression_type="brotli",
            )
        return gap_destination(run, "build")


# ---------------------------------------------------------------------------
# An optional destination that fails its health check is not sent to
# ---------------------------------------------------------------------------


class R9OptionalUnhealthy(AbstractPipeline[R9Params]):
    name = "e2e_r9_optional_unhealthy"

    def define_jobs(self, runtime_params: R9Params) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: R9Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R9Params) -> Any:
        run = runtime_params.get("run", "x")
        optional = each_record(
            api_destination(
                url=f"{gap_url(run, 'opt')}?head_status=503",
                headers={"X-R9-Run": run},  # a client of its own: a health result of its own
                retry_config=FAST_RETRY,
            )
        )
        return fan_out(gap_destination(run, "main"), optional, optional=[optional])
