"""Pipelines for the review fixes, part A, over Kafka and real workers
(``test_review_fixes_a.py``).

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the workers see it (the tests also write this file into a ``reflowfy test``
project, with the sink as the test host sees it). It imports only ``reflowfy``.

    dist_rva_params_field  one job of two records, ``PUT /record/<run>/<id>`` per record
                           with ``params_field="query"``: ``scenario="top"`` puts ``query``
                           at the top of each record (sent as query parameters, taken off
                           the body); ``scenario="nested"`` wraps the records as
                           ``{"data": row}``, so no record has it (logged
                           ``api_params_field_unmatched``)
    dist_rva_async_inner   a sync ``@transformation`` calling an ``AsyncTransformation``'s
                           sync ``apply`` (``run_coroutine_sync`` in the step's thread);
                           the async step raises ``ValueError``
    dist_rva_dry           one job of two records, the second without ``tenant`` unless
                           ``complete="yes"``, each ``PUT /record/<run>.<tenant>/<id>``:
                           a per-record ``api_destination`` (``to="api"``) or the same
                           from a ``@destination(per_record=True)`` (``to="routed"``)
    dist_rva_batch_skip    a batch ``@transformation`` raising ``SkipRecord``
"""

from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    AsyncTransformation,
    BaseDestination,
    Param,
    RecordDestination,
    RetryConfig,
    RuntimeParams,
    SkipRecord,
    api_destination,
    destination,
    job,
    transformation,
)


@destination("each_review_a", per_record=True)
def _to_one(record: Any, runtime_params: Any, *, one: BaseDestination) -> BaseDestination:
    return one


def each_record(one: BaseDestination) -> RecordDestination:
    """As tests/e2e/test_pipelines/each_record.py, which the project this file is copied to lacks."""
    return _to_one(one=one)


SINK = "http://e2e-sink:8080"
QUICK_RETRY = RetryConfig(max_attempts=2, min_wait_seconds=0.1, max_wait_seconds=0.5, multiplier=1)
NO_RETRY = RetryConfig(max_attempts=1)


def _sink(params: Any) -> str:
    return str(params.get("sink_url", SINK))


class DistRvaParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    scenario: Annotated[NotRequired[str], Param("What to exercise", default="top")]


# --------------------------------------------------------------------------------
# api_destination(params_field=...) that no record of the job has
# --------------------------------------------------------------------------------


class DistRvaParamsField(AbstractPipeline[DistRvaParams]):
    name = "dist_rva_params_field"

    def define_jobs(self, runtime_params: DistRvaParams) -> Any:
        rows: List[Dict[str, Any]] = [
            {"id": 1, "query": {"tag": "a"}},
            {"id": 2, "query": {"tag": "b"}},
        ]
        if runtime_params.get("scenario") == "nested":
            yield job([{"data": row} for row in rows])
        else:
            yield job(rows)

    def define_transformations(self, records: List[Any], runtime_params: DistRvaParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistRvaParams) -> Any:
        key = "data.id" if runtime_params.get("scenario") == "nested" else "id"
        return each_record(
            api_destination(
                url=f"{_sink(runtime_params)}/record/{runtime_params['run']}/{{{key}}}",
                method="PUT",
                params_field="query",
                retry_config=QUICK_RETRY,
            )
        )


# --------------------------------------------------------------------------------
# A job error raised through run_coroutine_sync carries no loop-probe context
# --------------------------------------------------------------------------------


class DistRvaInnerAsync(AsyncTransformation):
    name = "dist_rva_inner_async"

    async def apply_async(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        raise ValueError("dist rva inner async step failed")


@transformation("dist_rva_calls_async")
def dist_rva_calls_async(records: List[Any], runtime_params: DistRvaParams) -> List[Any]:
    # A sync step runs in a worker thread with no event loop: the async step's sync
    # apply goes through run_coroutine_sync's no-loop branch.
    return DistRvaInnerAsync().apply(records, dict(runtime_params))


class DistRvaAsyncInner(AbstractPipeline[DistRvaParams]):
    name = "dist_rva_async_inner"

    def define_jobs(self, runtime_params: DistRvaParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistRvaParams) -> Any:
        return [dist_rva_calls_async]

    def define_destination(self, records: List[Any], runtime_params: DistRvaParams) -> Any:
        return each_record(
            api_destination(
                url=f"{_sink(runtime_params)}/record/{runtime_params['run']}/{{id}}",
                method="PUT",
                retry_config=NO_RETRY,
            )
        )


# --------------------------------------------------------------------------------
# The send fails where reflowfy test --dry-run does
# --------------------------------------------------------------------------------


class DistRvaDryParams(DistRvaParams, total=False):
    to: Annotated[NotRequired[str], Param("api or routed", default="api")]
    complete: Annotated[NotRequired[str], Param("yes: every record has tenant", default="no")]


def _tenant_request(runtime_params: Any) -> Any:
    """One ``PUT /record/<run>.<tenant>/<id>`` per record: the channel names the tenant."""
    return api_destination(
        url=f"{_sink(runtime_params)}/record/{runtime_params['run']}.{{tenant}}/{{id}}",
        method="PUT",
        retry_config=NO_RETRY,
    )


def _by_tenant(runtime_params: Any) -> Any:
    return each_record(_tenant_request(runtime_params))


@destination(per_record=True)
def dist_rva_route(record: Dict[str, Any], runtime_params: Any) -> Any:
    return _tenant_request(runtime_params)


class DistRvaDry(AbstractPipeline[DistRvaDryParams]):
    name = "dist_rva_dry"

    def define_jobs(self, runtime_params: DistRvaDryParams) -> Any:
        second: Dict[str, Any] = {"id": 2}
        if runtime_params.get("complete") == "yes":
            second["tenant"] = "b"
        yield job([{"id": 1, "tenant": "a"}, second])

    def define_transformations(self, records: List[Any], runtime_params: DistRvaDryParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistRvaDryParams) -> Any:
        if runtime_params.get("to") == "routed":
            return dist_rva_route
        return _by_tenant(runtime_params)


# --------------------------------------------------------------------------------
# SkipRecord raised from a batch step
# --------------------------------------------------------------------------------


@transformation("dist_rva_batch_skip_step")
def dist_rva_batch_skip_step(records: List[Any], runtime_params: DistRvaParams) -> List[Any]:
    raise SkipRecord("dist rva not wanted")


class DistRvaBatchSkip(AbstractPipeline[DistRvaParams]):
    name = "dist_rva_batch_skip"

    def define_jobs(self, runtime_params: DistRvaParams) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: DistRvaParams) -> Any:
        return [dist_rva_batch_skip_step]

    def define_destination(self, records: List[Any], runtime_params: DistRvaParams) -> Any:
        return each_record(
            api_destination(
                url=f"{_sink(runtime_params)}/record/{runtime_params['run']}/{{id}}",
                method="PUT",
                retry_config=NO_RETRY,
            )
        )
