"""Pipelines for the round-9 fixes over Kafka and real workers (``test_round9_fixes.py``).

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the workers see it.

    dist_r9_query              one record ``PUT /record/<run>/<id>?v={version}``; by
                               ``scenario`` its ``version`` is a dict (``dict``), a list
                               holding a list (``nested``) or ``"v1"`` (``ok``);
                               ``get_body`` builds ``api_destination(method="GET",
                               body=...)``. ``job_retry`` is on
    dist_r9_fail_once          one record ``PUT /record/<run>/1`` with no destination
                               retry; the test makes the sink refuse it once
                               (``record_fail_once_ids``), so the run fails and a retried
                               job delivers it
    dist_r9_secret_headers     an ``id_based_api_source`` (the sink's users API, ids 1
                               and 2) with a literal ``X-R9-Key`` header beside the public
                               ``Accept`` and ``User-Agent``; the users go to ``<run>``
    dist_r9_hook_error         ``define_destination`` raises a ``ConnectionError``
                               (``scenario="connection"``) or a ``SourceError``
                               (``scenario="source"``); ``job_retry`` retries once
    dist_r9_local_steps        ``define_transformations`` declares a ``@transformation``
                               and a ``BaseTransformation`` subclass inside itself (two
                               steps); records go to ``<run>.<tag>.<steps>``, so the
                               channel shows both steps ran with this run's ``tag``
    dist_r9_bad_build          ``retry_config=3`` (``scenario="retry_config"``) or
                               ``compression_type="brotli"`` (``scenario="compression"``)
                               in ``define_destination``; ``job_retry`` is on
    dist_r9_optional_unhealthy ``fan_out`` of ``PUT /record/<run>/<id>`` and an optional
                               ``POST /ingest/<run>.opt?head_status=503`` (its HEAD
                               answers 503: unhealthy; a header unique to the run keeps its
                               health result its own)

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

from typing import Any, Dict, List, cast

from typing_extensions import Annotated, NotRequired, Required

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
from tests.e2e.test_pipelines.each_record import each_record

SINK = "http://e2e-sink:8080"
QUICK_RETRY = RetryConfig(max_attempts=2, min_wait_seconds=0.1, max_wait_seconds=0.5, multiplier=1)
NO_RETRY = RetryConfig(max_attempts=1)
ONE_RETRY = JobRetryConfig(max_retries=1, backoff_seconds=1, multiplier=1)
LITERAL_HEADER = "dist-r9-literal-header-value"


def _sink(params: Any) -> str:
    return str(params.get("sink_url", SINK))


def _per_record(runtime_params: Any, run: str, /, key: str = "id", **options: Any) -> Any:
    """One ``PUT /record/<run>/<id>`` per record, the record as the body. ``key`` is the
    record's id field (``data.id`` for a source's rows, which come as ``{"data": row}``)."""
    options.setdefault("retry_config", QUICK_RETRY)
    return each_record(
        api_destination(
            url=f"{_sink(runtime_params)}/record/{run}/{{{key}}}",
            method="PUT",
            **options,
        )
    )


class DistR9Params(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    scenario: Annotated[NotRequired[str], Param("What to exercise", default="ok")]


# --------------------------------------------------------------------------------
# api_destination: a dict / nested-list query value per record, a GET with a body
# --------------------------------------------------------------------------------


class DistR9Query(AbstractPipeline[DistR9Params]):
    name = "dist_r9_query"
    job_retry = ONE_RETRY

    def define_jobs(self, runtime_params: DistR9Params) -> Any:
        version: Dict[str, Any] = {
            "dict": {"version": {"major": 1}},
            "nested": {"version": [[1, 2]]},
        }.get(runtime_params.get("scenario", "ok"), {"version": "v1"})
        yield job([{"id": 1, **version}])

    def define_transformations(self, records: List[Any], runtime_params: DistR9Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR9Params) -> Any:
        run = runtime_params["run"]
        if runtime_params.get("scenario") == "get_body":
            url = f"{_sink(runtime_params)}/ingest/{run}"
            return api_destination(url=url, method="GET", body={"records": records})
        return _per_record(runtime_params, run, params={"v": "{version}"})


class DistR9FailOnce(AbstractPipeline[DistR9Params]):
    name = "dist_r9_fail_once"

    def define_jobs(self, runtime_params: DistR9Params) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistR9Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR9Params) -> Any:
        return _per_record(runtime_params, runtime_params["run"], retry_config=NO_RETRY)


# --------------------------------------------------------------------------------
# id_based_api_source: every header of the declared secret mapping is hidden
# --------------------------------------------------------------------------------


class DistR9SecretHeaders(AbstractPipeline[DistR9Params]):
    name = "dist_r9_secret_headers"

    def define_source(self, runtime_params: DistR9Params) -> Any:
        return id_based_api_source(
            base_url=f"{_sink(runtime_params)}/api/{runtime_params['run']}",
            endpoint_template="/users/{id}",
            ids=[1, 2],
            headers={
                "X-R9-Key": LITERAL_HEADER,
                "Accept": "application/json",
                "User-Agent": "reflowfy-dist-r9",
            },
        )

    def define_transformations(self, records: List[Any], runtime_params: DistR9Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR9Params) -> Any:
        return _per_record(runtime_params, runtime_params["run"], key="data.id")


# --------------------------------------------------------------------------------
# A hook's error is counted under its own type, not PipelineError
# --------------------------------------------------------------------------------


class DistR9HookError(AbstractPipeline[DistR9Params]):
    name = "dist_r9_hook_error"
    job_retry = ONE_RETRY

    def define_jobs(self, runtime_params: DistR9Params) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistR9Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR9Params) -> Any:
        if runtime_params.get("scenario") == "source":
            raise SourceError("dist_r9_lookup", "dist r9 lookup table unavailable", None)
        raise ConnectionError("dist r9 sink unreachable")


# --------------------------------------------------------------------------------
# Transformations declared inside define_transformations
# --------------------------------------------------------------------------------


class DistR9LocalParams(DistR9Params, total=False):
    tag: Annotated[NotRequired[str], Param("Stamped by the first step", default="t0")]


class DistR9LocalSteps(AbstractPipeline[DistR9LocalParams]):
    name = "dist_r9_local_steps"

    def define_jobs(self, runtime_params: DistR9LocalParams) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: DistR9LocalParams) -> Any:
        tag = runtime_params.get("tag", "t0")

        @transformation("dist_r9_local_stamp")
        def stamp(records: List[Dict[str, Any]], params: DistR9LocalParams) -> List[Dict[str, Any]]:
            return [{**r, "tag": tag} for r in records]

        class DistR9LocalCount(BaseTransformation):
            name = "dist_r9_local_count"

            def apply(
                self, records: List[Any], runtime_params: Dict[str, Any]
            ) -> List[Dict[str, Any]]:
                return [{**r, "steps": 2} for r in records]

        return [stamp, DistR9LocalCount()]

    def define_destination(self, records: List[Any], runtime_params: DistR9LocalParams) -> Any:
        first: Dict[str, Any] = records[0] if records else {}
        channel = f"{runtime_params['run']}.{first.get('tag')}.{first.get('steps')}"
        return _per_record(runtime_params, channel)


# --------------------------------------------------------------------------------
# retry_config / compression_type refused when the destination is built
# --------------------------------------------------------------------------------


class DistR9BadBuild(AbstractPipeline[DistR9Params]):
    name = "dist_r9_bad_build"
    job_retry = ONE_RETRY

    def define_jobs(self, runtime_params: DistR9Params) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistR9Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR9Params) -> Any:
        run = runtime_params["run"]
        scenario = runtime_params.get("scenario", "ok")
        if scenario == "retry_config":
            return _per_record(runtime_params, run, retry_config=cast(RetryConfig, 3))
        if scenario == "compression":
            return kafka_destination(
                bootstrap_servers="kafka:9092",
                topic="dist-r9-bad-build",
                compression_type="brotli",
            )
        return _per_record(runtime_params, run)


# --------------------------------------------------------------------------------
# An optional destination that fails its health check is not sent to
# --------------------------------------------------------------------------------


class DistR9OptionalUnhealthy(AbstractPipeline[DistR9Params]):
    name = "dist_r9_optional_unhealthy"

    def define_jobs(self, runtime_params: DistR9Params) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: DistR9Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR9Params) -> Any:
        run = runtime_params["run"]
        optional = api_destination(
            url=f"{_sink(runtime_params)}/ingest/{run}.opt?head_status=503",
            body={"records": records},
            headers={"X-R9-Run": run},  # a client of its own: a health result of its own
            retry_config=QUICK_RETRY,
        )
        return fan_out(_per_record(runtime_params, run), optional, optional=[optional])
