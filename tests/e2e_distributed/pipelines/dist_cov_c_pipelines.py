"""Distributed E2E pipelines for the paths of destinations, transformations and the worker
that the other suites leave out: per-record API params and headers, Retry-After, routing
failures, partial dedup, step retries, validated step outputs, bad ``start_pipeline``
calls.

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the workers see it, records are generated (``id = 1..total``) and delivered to the
sink's ledger. ``scenario`` picks what each pipeline does.

    dist_cov_c_api          api_destination: per-record params/headers, raw and empty
                            bodies, 4xx, an unreachable or unhealthy host, bad configs
    dist_cov_c_api_retry    a 503 with Retry-After, honoured by the destination or by
                            job_retry; a nested exception class in job_retry.retry_on
    dist_cov_c_retry_cancel a job_retry job that fails after its execution was cancelled
    dist_cov_c_route        @destination(per_record=True): skips, timeouts, bad returns,
                            a fan_out returned per record, an optional unhealthy target
    dist_cov_c_dedup        content dedup: a partly new job, and a multicast narrowed
    dist_cov_c_steps        per-record timeouts, sync per-record and batch step retries,
                            a retried source, validate_steps on annotated steps,
                            SkipRecord then SkipJob, a broken list return
    dist_cov_c_start        start_pipeline calls the checks refuse
    dist_cov_c_child_push / dist_cov_c_child_plain / dist_cov_c_child_badsource
"""

import asyncio
import threading
from typing import Any, Dict, Iterator, List, Optional, Set, Tuple, Union

# typing_extensions: pydantic (validate_steps) needs it below Python 3.12.
from typing_extensions import Annotated, NotRequired, Required, TypedDict

from reflowfy import (
    AbstractPipeline,
    BaseSource,
    BaseTransformation,
    JobRetryConfig,
    Param,
    PushPipeline,
    RetryConfig,
    RuntimeParams,
    SkipJob,
    SkipRecord,
    api_destination,
    chunk,
    destination,
    fan_out,
    start_pipeline,
    transformation,
)
from reflowfy.destinations.base import DestinationError
from tests.e2e.test_pipelines.each_record import each_record

SINK = "http://e2e-sink:8080"
NO_RETRY = RetryConfig(max_attempts=1)
QUICK = RetryConfig(max_attempts=2, min_wait_seconds=0.1, max_wait_seconds=0.1)
# Nothing listens there: connection refused at once.
UNREACHABLE = "http://e2e-sink:1"


class CovCParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    total: Annotated[NotRequired[int], Param("Records", default=10)]
    per_job: Annotated[NotRequired[int], Param("Records per job", default=5)]
    scenario: Annotated[NotRequired[str], Param("What to exercise", default="")]
    slow_s: Annotated[NotRequired[float], Param("Seconds a job waits before it fails", default=0.0)]


def _sink(params: Any) -> str:
    return str(params.get("sink_url", SINK))


def _records(params: Any) -> List[Dict[str, Any]]:
    return [{"id": i} for i in range(1, int(params.get("total", 10)) + 1)]


def _jobs(params: Any) -> List[List[Dict[str, Any]]]:
    return chunk(_records(params), size=int(params.get("per_job", 5)))


def _ingest(params: Any, channel: str, records: List[Any], **kwargs: Any) -> Any:
    return api_destination(
        url=f"{_sink(params)}/ingest/{channel}",
        body={"records": [{"id": r["id"]} for r in records]},
        **kwargs,
    )


def _record_request(params: Any, channel: str, **kwargs: Any) -> Any:
    return api_destination(url=f"{_sink(params)}/record/{channel}/{{id}}", method="PUT", **kwargs)


def _per_record(params: Any, channel: str, **kwargs: Any) -> Any:
    return each_record(_record_request(params, channel, **kwargs))


# --------------------------------------------------------------------------------
# api_destination
# --------------------------------------------------------------------------------


@transformation("dist_cov_c_api_shape")
def dist_cov_c_api_shape(records: List[Any], runtime_params: Any) -> List[Any]:
    """Nested fields for templates, a list for a repeated query param, a per-record query."""
    shaped = []
    for r in records:
        i = r["id"]
        record: Dict[str, Any] = {
            "id": i,
            "data": {"region": "eu" if i % 2 else "us"},
            "tags": [f"t{i}", "all"],
        }
        if i % 3 == 0:
            record["query"] = {"drop": None, "extra": str(i)}
        elif i % 3 == 1:
            record["query"] = None
        if runtime_params.get("scenario") == "params_field_not_dict":
            record["query"] = "not-a-dict"
        shaped.append(record)
    return shaped


def _parity_headers(record: Dict[str, Any]) -> Optional[Dict[str, str]]:
    if record["id"] % 2:
        return None
    return {"x-cov-parity": "even"}


def _raising_headers(record: Dict[str, Any]) -> Any:
    raise LookupError("no headers")


def _list_headers(record: Dict[str, Any]) -> Any:
    return [("x-a", "b")]


def _int_headers(record: Dict[str, Any]) -> Any:
    return {"x-a": 1}


class DistCovCApi(AbstractPipeline[CovCParams]):
    name = "dist_cov_c_api"

    def define_jobs(self, runtime_params: CovCParams) -> Any:
        return _jobs(runtime_params)

    def define_transformations(self, records: List[Any], runtime_params: CovCParams) -> List[Any]:
        return [dist_cov_c_api_shape()]

    def define_destination(self, records: List[Any], runtime_params: CovCParams) -> Any:
        run, mode, sink = (
            runtime_params["run"],
            runtime_params.get("scenario"),
            _sink(runtime_params),
        )
        record_url = f"{sink}/record/{run}/{{id}}"
        params = {"region": "{data.region}", "tags": "{tags}", "fixed": "f", "drop": "d"}
        if mode == "params_and_headers":
            return each_record(
                api_destination(
                    url=record_url,
                    method="PUT",
                    params=params,
                    params_field="query",
                    headers={"x-cov-region": "{data.region}", "x-cov-static": "s"},
                )
            )
        if mode == "headers_fn":
            return each_record(
                api_destination(url=record_url, method="PUT", headers=_parity_headers)
            )
        if mode == "params_field_not_dict":
            return each_record(api_destination(url=record_url, method="PUT", params_field="query"))
        if mode == "param_missing":
            return each_record(
                api_destination(url=record_url, method="PUT", params={"x": "{nope}"})
            )
        failing_headers = {
            "headers_fn_raises": _raising_headers,
            "headers_fn_not_mapping": _list_headers,
            "headers_fn_bad_value": _int_headers,
        }
        if mode in failing_headers:
            return each_record(
                api_destination(url=record_url, method="PUT", headers=failing_headers[mode])
            )
        if mode == "raw_body":
            return api_destination(url=f"{sink}/ingest/{run}", body="raw text body")
        if mode == "no_body":
            return api_destination(url=f"{sink}/ingest/{run}", health_check_enabled=False)
        if mode == "permanent":
            return _ingest(runtime_params, run, records, retry_config=QUICK)
        if mode == "unreachable":
            return api_destination(
                url=f"{UNREACHABLE}/ingest/{run}",
                body={"records": records},
                health_check_enabled=False,
                retry_config=QUICK,
            )
        if mode == "unhealthy":
            return api_destination(url=f"{UNREACHABLE}/ingest/{run}", body={"records": records})
        # Configurations api_destination refuses when it is built.
        if mode == "fn_without_per_record":
            return api_destination(url=record_url, headers=_parity_headers)
        if mode == "body_and_body_field":
            return each_record(api_destination(url=record_url, body={"a": 1}, body_field="x"))
        if mode == "body_field_without_per_record":
            return api_destination(url=record_url, body_field="data")
        if mode == "params_field_without_per_record":
            return api_destination(url=record_url, params_field="query")
        if mode == "same_fields":
            return each_record(api_destination(url=record_url, params_field="x", body_field="x"))
        raise ValueError(f"unknown scenario {mode!r}")


# --------------------------------------------------------------------------------
# Retry-After, by the destination's own retries or by job_retry
# --------------------------------------------------------------------------------


class CovCErrors:
    """A nested exception class: job_retry loads it by its import path on the worker."""

    class Flaky(Exception):
        pass


@transformation("dist_cov_c_flaky_once")
def dist_cov_c_flaky_once(records: List[Any], runtime_params: Any) -> List[Any]:
    if runtime_params.get("scenario") == "flaky" and not runtime_params.get("retry_count"):
        raise CovCErrors.Flaky("first attempt fails: " + "x" * 400)
    return records


class DistCovCApiRetry(AbstractPipeline[CovCParams]):
    name = "dist_cov_c_api_retry"
    job_retry = JobRetryConfig(
        max_retries=1,
        backoff_seconds=0.1,
        multiplier=1,
        retry_on=(DestinationError, CovCErrors.Flaky),
    )

    def define_jobs(self, runtime_params: CovCParams) -> Any:
        return _jobs(runtime_params)

    def define_transformations(self, records: List[Any], runtime_params: CovCParams) -> List[Any]:
        return [dist_cov_c_flaky_once()]

    def define_destination(self, records: List[Any], runtime_params: CovCParams) -> Any:
        # "destination": the destination retries (and waits Retry-After) itself;
        # otherwise one attempt per job, and job_retry runs the job again.
        own = RetryConfig(max_attempts=2, min_wait_seconds=0.1, max_wait_seconds=10)
        retry = own if runtime_params.get("scenario") == "destination" else NO_RETRY
        return _ingest(runtime_params, runtime_params["run"], records, retry_config=retry)


@transformation("dist_cov_c_slow_fail")
def dist_cov_c_slow_fail(records: List[Any], runtime_params: Any) -> List[Any]:
    import time

    time.sleep(float(runtime_params.get("slow_s", 0.0)))
    raise ConnectionError("upstream went away")


class DistCovCRetryCancel(AbstractPipeline[CovCParams]):
    """Every job waits ``slow_s`` then fails with a retryable error."""

    name = "dist_cov_c_retry_cancel"
    job_retry = JobRetryConfig(max_retries=3, backoff_seconds=0.1, multiplier=1)

    def define_jobs(self, runtime_params: CovCParams) -> Any:
        return _jobs(runtime_params)

    def define_transformations(self, records: List[Any], runtime_params: CovCParams) -> List[Any]:
        return [dist_cov_c_slow_fail()]

    def define_destination(self, records: List[Any], runtime_params: CovCParams) -> Any:
        return _ingest(runtime_params, runtime_params["run"], records)


# --------------------------------------------------------------------------------
# @destination(per_record=True): routing outcomes
# --------------------------------------------------------------------------------


def _route_choice(record: Dict[str, Any], params: Any) -> Any:
    run, mode, i = params["run"], params.get("scenario"), record["id"]
    if mode == "all_skipped":
        raise SkipRecord("nothing wanted")
    if mode == "route":
        if i % 5 == 0:
            raise SkipRecord("multiple of five", extra={"record_id": i})
        if i % 7 == 0:
            raise KeyError("no route")
        return _ingest(params, run, [record])  # one destination: only the body differs
    if mode == "fails":
        if i == 2:
            raise KeyError("no route")
        return _record_request(params, run)
    if mode == "bad_return":
        return "not a destination"
    if mode == "returns_fan_out":
        return fan_out(_record_request(params, run), _record_request(params, f"{run}-copy"))
    if mode == "returns_router":
        return dist_cov_c_router_skip()
    raise ValueError(f"unknown scenario {mode!r}")


@destination("dist_cov_c_router_skip", per_record=True, on_error="skip")
def dist_cov_c_router_skip(record: Dict[str, Any], runtime_params: Any) -> Any:
    return _route_choice(record, runtime_params)


@destination("dist_cov_c_router_fail", per_record=True)
def dist_cov_c_router_fail(record: Dict[str, Any], runtime_params: Any) -> Any:
    return _route_choice(record, runtime_params)


@destination("dist_cov_c_router_async", per_record=True, on_error="skip", timeout=0.5)
async def dist_cov_c_router_async(record: Dict[str, Any], runtime_params: Any) -> Any:
    if record["id"] % 4 == 0:
        await asyncio.sleep(3)  # past the timeout: skipped as TimeoutError
    if record["id"] == 1:
        raise RuntimeError("async lookup failed")
    return _record_request(runtime_params, runtime_params["run"])


class DistCovCRoute(AbstractPipeline[CovCParams]):
    name = "dist_cov_c_route"

    def define_jobs(self, runtime_params: CovCParams) -> Any:
        return _jobs(runtime_params)

    def define_transformations(self, records: List[Any], runtime_params: CovCParams) -> List[Any]:
        return []

    def define_destination(self, records: List[Any], runtime_params: CovCParams) -> Any:
        mode = runtime_params.get("scenario")
        if mode == "async":
            return dist_cov_c_router_async
        if mode == "optional_unhealthy":
            broken = api_destination(url=f"{UNREACHABLE}/ingest/x", body={}, retry_config=NO_RETRY)
            return fan_out(
                _per_record(runtime_params, runtime_params["run"]), broken, optional=[broken]
            )
        if mode in ("route", "all_skipped"):
            return dist_cov_c_router_skip
        return dist_cov_c_router_fail


# --------------------------------------------------------------------------------
# Content dedup: a partly new job (destination resolved again), a multicast narrowed
# --------------------------------------------------------------------------------


@destination("dist_cov_c_dedup_router", per_record=True)
def dist_cov_c_dedup_router(record: Dict[str, Any], runtime_params: Any) -> Any:
    run = runtime_params["run"]
    if runtime_params.get("scenario") == "multi_ab":
        return [_record_request(runtime_params, run), _record_request(runtime_params, f"{run}-b")]
    return _record_request(runtime_params, run)


class DistCovCDedup(AbstractPipeline[CovCParams]):
    name = "dist_cov_c_dedup"
    enable_duplicate_records = False

    def define_jobs(self, runtime_params: CovCParams) -> Any:
        return _jobs(runtime_params)

    def define_transformations(self, records: List[Any], runtime_params: CovCParams) -> List[Any]:
        return []

    def define_destination(self, records: List[Any], runtime_params: CovCParams) -> Any:
        if str(runtime_params.get("scenario", "")).startswith("multi"):
            return dist_cov_c_dedup_router
        run = runtime_params["run"]
        url = f"{_sink(runtime_params)}/ingest/{run}"
        return api_destination(
            url=url,
            body={"records": [{"id": r["id"]} for r in records]},
            dedup_identity={"url": url},
        )


# --------------------------------------------------------------------------------
# Transformations: timeouts, retries, validated outputs, skips, contracts
# --------------------------------------------------------------------------------


class CovCRecord(TypedDict):
    id: int


_seen_lock = threading.Lock()
_seen: Set[Tuple[str, str, int]] = set()


def _first_time(step: str, run: str, key: int) -> bool:
    """True the first time this worker process sees (step, run, key)."""
    with _seen_lock:
        if (step, run, key) in _seen:
            return False
        _seen.add((step, run, key))
        return True


@transformation("dist_cov_c_timeout", per_record=True, timeout=0.5, on_error="skip")
async def dist_cov_c_timeout(record: Dict[str, Any], runtime_params: Any) -> Optional[CovCRecord]:
    if record["id"] % 10 == 3:
        await asyncio.sleep(3)
    return {"id": record["id"]}


@transformation(
    "dist_cov_c_sync_retry",
    per_record=True,
    # ValueError is in the default never_retry, which wins: empty it to retry one.
    retry=RetryConfig(
        max_attempts=3, min_wait_seconds=0, max_wait_seconds=0, retry_on=ValueError, never_retry=[]
    ),
)
def dist_cov_c_sync_retry(record: Dict[str, Any], runtime_params: Any) -> List[CovCRecord]:
    if _first_time("sync", runtime_params["run"], record["id"]):
        raise ValueError("first call of each record fails")
    return [{"id": record["id"]}]


@transformation(
    "dist_cov_c_batch_retry",
    retry=RetryConfig(
        max_attempts=2, min_wait_seconds=0, max_wait_seconds=0, retry_on=[ConnectionError]
    ),
)
def dist_cov_c_batch_retry(records, runtime_params):  # type: ignore[no-untyped-def]
    # No return annotation: validate_steps has nothing to check here.
    if records and _first_time("batch", runtime_params["run"], records[0]["id"]):
        raise ConnectionError("first call of each job fails")
    return [{"id": r["id"]} for r in records]


@transformation("dist_cov_c_any_return")
def dist_cov_c_any_return(records: List[Any], runtime_params: Any) -> Any:
    return records


@transformation("dist_cov_c_union_return", per_record=True)
async def dist_cov_c_union_return(
    record: Dict[str, Any], runtime_params: Any
) -> Union[CovCRecord, List[CovCRecord], None]:
    return {"id": record["id"]}


@transformation("dist_cov_c_unresolvable")
def dist_cov_c_unresolvable(records: List[Any], runtime_params: Any) -> "List[CovCNoSuchType]":  # type: ignore[name-defined]  # noqa: F821
    return records


class DistCovCChecked(BaseTransformation):
    """Declares its output type as a class attribute; ``break_it`` drops the id."""

    name = "dist_cov_c_checked"
    output_type = CovCRecord

    def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        if runtime_params.get("scenario") == "bad_output":
            return [{"name": str(r["id"])} for r in records]
        return records


@transformation("dist_cov_c_skip_then_drop", per_record=True, concurrency=1)
async def dist_cov_c_skip_then_drop(record: Dict[str, Any], runtime_params: Any) -> Dict[str, Any]:
    position = (record["id"] - 1) % int(runtime_params.get("per_job", 5))
    if position == 0:
        raise SkipRecord("first of its job")
    if position == 2:
        raise SkipJob("enough of this job", extra={"cov_c_job": "dropped"})
    return record


@transformation("dist_cov_c_bad_list", per_record=True)
async def dist_cov_c_bad_list(record: Dict[str, Any], runtime_params: Any) -> Any:
    return [record, "not a record"]


class DistCovCSource(BaseSource):
    """Ids ``first..last``; each slice's first fetch on a worker fails (a step retry)."""

    retry = RetryConfig(
        max_attempts=3, min_wait_seconds=0, max_wait_seconds=0, retry_on=(ConnectionError,)
    )

    def __init__(self, first: int, last: int, run: str, per_job: int = 5):
        super().__init__({"first": first, "last": last, "run": run, "per_job": per_job})

    def split(self, runtime_params: Dict[str, Any]) -> Iterator["DistCovCSource"]:
        c = self.config
        for start in range(c["first"], c["last"] + 1, c["per_job"]):
            yield DistCovCSource(
                start, min(start + c["per_job"] - 1, c["last"]), c["run"], c["per_job"]
            )

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> List[Any]:
        if _first_time("source", self.config["run"], self.config["first"]):
            raise ConnectionError("first fetch of each slice fails")
        return [{"id": i} for i in range(self.config["first"], self.config["last"] + 1)]

    def health_check(self) -> bool:
        return True


class DistCovCSteps(AbstractPipeline[CovCParams]):
    name = "dist_cov_c_steps"
    validate_steps = True

    def define_source(self, runtime_params: CovCParams) -> Any:
        return DistCovCSource(
            1,
            int(runtime_params.get("total", 10)),
            runtime_params["run"],
            int(runtime_params.get("per_job", 5)),
        )

    def define_transformations(self, records: List[Any], runtime_params: CovCParams) -> List[Any]:
        mode = runtime_params.get("scenario")
        if mode == "skip_then_drop":
            return [dist_cov_c_skip_then_drop()]
        if mode == "bad_list":
            return [dist_cov_c_bad_list()]
        if mode == "bad_output":
            return [DistCovCChecked()]
        return [
            dist_cov_c_timeout(),
            dist_cov_c_sync_retry(),
            dist_cov_c_batch_retry(),
            dist_cov_c_any_return(),
            dist_cov_c_union_return(),
            dist_cov_c_unresolvable(),
            DistCovCChecked(),
        ]

    def define_destination(self, records: List[Any], runtime_params: CovCParams) -> Any:
        return _ingest(runtime_params, runtime_params["run"], records)


# --------------------------------------------------------------------------------
# start_pipeline calls the checks refuse
# --------------------------------------------------------------------------------


class CovCChildParams(RuntimeParams, total=False):
    run: Required[str]


class DistCovCChildPush(PushPipeline[CovCChildParams]):
    name = "dist_cov_c_child_push"

    def define_transformations(
        self, records: List[Any], runtime_params: CovCChildParams
    ) -> List[Any]:
        # Needs a real run: listing the pipeline's steps without one (GET /pipelines)
        # cannot, and the listing says nothing rather than failing.
        assert runtime_params["run"]
        return []

    def define_destination(self, records: List[Any], runtime_params: CovCChildParams) -> Any:
        return _ingest(runtime_params, runtime_params["run"], records)


class DistCovCChildPlain(AbstractPipeline[CovCChildParams]):
    name = "dist_cov_c_child_plain"

    def define_jobs(self, runtime_params: CovCChildParams) -> Any:
        return [[{"id": 1}]]

    def define_transformations(
        self, records: List[Any], runtime_params: CovCChildParams
    ) -> List[Any]:
        return []

    def define_destination(self, records: List[Any], runtime_params: CovCChildParams) -> Any:
        return _ingest(runtime_params, runtime_params["run"], records)


class DistCovCChildBadSource(PushPipeline[CovCChildParams]):
    """``define_source`` returns neither a source nor a list: planning fails."""

    name = "dist_cov_c_child_badsource"

    def define_source(self, runtime_params: CovCChildParams) -> Any:
        return 42

    def define_transformations(
        self, records: List[Any], runtime_params: CovCChildParams
    ) -> List[Any]:
        return []

    def define_destination(self, records: List[Any], runtime_params: CovCChildParams) -> Any:
        return _ingest(runtime_params, runtime_params["run"], records)


@transformation("dist_cov_c_bad_start")
def dist_cov_c_bad_start(records: List[Any], runtime_params: Any) -> List[Any]:
    run, mode = runtime_params["run"], runtime_params.get("scenario")
    child = {"run": f"{run}-child"}
    if mode == "param_not_json":
        start_pipeline("dist_cov_c_child_plain", params={**child, "when": {1, 2}})
    elif mode == "push_without_records":
        start_pipeline("dist_cov_c_child_push", params=child)
    elif mode == "plain_with_records":
        start_pipeline("dist_cov_c_child_plain", records=[{"id": 1}], params=child)
    elif mode == "records_in_params":
        start_pipeline(
            "dist_cov_c_child_push", records=[{"id": 1}], params={**child, "records": [{"id": 1}]}
        )
    elif mode == "invalid_params":
        start_pipeline("dist_cov_c_child_plain", params={})
    elif mode == "empty_records":
        start_pipeline("dist_cov_c_child_push", records=[], params=child)
    elif mode == "record_not_json":
        start_pipeline("dist_cov_c_child_push", records=[{"id": 1}, {"id": {1}}], params=child)
    return records


class DistCovCStart(AbstractPipeline[CovCParams]):
    name = "dist_cov_c_start"

    def define_jobs(self, runtime_params: CovCParams) -> Any:
        return _jobs(runtime_params)

    def define_transformations(self, records: List[Any], runtime_params: CovCParams) -> List[Any]:
        return [dist_cov_c_bad_start()]

    def define_destination(self, records: List[Any], runtime_params: CovCParams) -> Any:
        return _ingest(runtime_params, runtime_params["run"], records)
