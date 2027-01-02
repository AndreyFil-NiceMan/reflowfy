"""Pipelines for review 32, part D, over Kafka and real workers (``test_review32_d.py``).

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the workers see it. It imports only ``reflowfy``. Each sends one
``PUT /record/<run>/<id>`` per record (``id`` = ``data.id``).

    dist_r32d_typed_fail      ``record_type`` a ``TypedRecord`` subclass,
                              ``on_invalid_record = "fail"``; the second order's
                              ``data.id`` is a string (``RecordValidationError``)
    dist_r32d_step_subclass   ``validate_steps = True``; the step returns
                              ``List[DistR32dTaxed]``, its ``data.id`` a string with
                              ``scenario="broken"`` (``StepOutputError``)
    dist_r32d_hook_clash      ``define_transformations`` declares
                              ``@transformation("dist_r32d_hook_step")`` itself;
                              ``scenario="clash"`` also declares another function under that
                              name (refused: the job fails)
"""

from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired, Required, TypedDict

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    RecordDestination,
    RetryConfig,
    RuntimeParams,
    TypedRecord,
    api_destination,
    destination,
    job,
    transformation,
)


@destination("each_review32_d", per_record=True)
def _to_one(record: Any, runtime_params: Any, *, one: BaseDestination) -> BaseDestination:
    return one


def each_record(one: BaseDestination) -> RecordDestination:
    """As tests/e2e/test_pipelines/each_record.py, which the project this file is copied to lacks."""
    return _to_one(one=one)


SINK = "http://e2e-sink:8080"
QUICK_RETRY = RetryConfig(max_attempts=2, min_wait_seconds=0.1, max_wait_seconds=0.5, multiplier=1)


class DistR32dParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    scenario: Annotated[NotRequired[str], Param("What to exercise", default="ok")]


def _per_record(params: Any, key: str) -> Any:
    return each_record(
        api_destination(
            url=f"{params.get('sink_url', SINK)}/record/{params['run']}/{{{key}}}",
            method="PUT",
            retry_config=QUICK_RETRY,
        )
    )


class DistR32dOrder(TypedDict):
    id: int
    amount: float


class DistR32dTaxed(TypedRecord[DistR32dOrder]):
    tax: NotRequired[float]


# --------------------------------------------------------------------------------
# record_type a TypedRecord subclass, on_invalid_record="fail"
# --------------------------------------------------------------------------------


class DistR32dTypedFail(AbstractPipeline[DistR32dParams]):
    name = "dist_r32d_typed_fail"
    record_type = DistR32dTaxed
    on_invalid_record = "fail"

    def define_jobs(self, runtime_params: DistR32dParams) -> Any:
        orders: List[Any] = [
            {"data": {"id": 1, "amount": 10.0}},
            {"data": {"id": "two", "amount": 1.0}},  # id is a str: does not match the type
        ]
        yield job(orders)

    def define_transformations(self, records: List[Any], runtime_params: DistR32dParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR32dParams) -> Any:
        return _per_record(runtime_params, "data.id")


# --------------------------------------------------------------------------------
# validate_steps: a step returning a TypedRecord subclass
# --------------------------------------------------------------------------------


@transformation("dist_r32d_tax")
def dist_r32d_tax(
    records: List[DistR32dTaxed], runtime_params: DistR32dParams
) -> List[DistR32dTaxed]:
    out: List[Any] = []
    for record in records:
        data: Dict[str, Any] = dict(record["data"])
        if runtime_params.get("scenario") == "broken":
            data["id"] = str(data["id"])  # breaks DistR32dOrder.id: int
        out.append({"data": data, "tax": round(float(data["amount"]) * 0.2, 2)})
    return out


class DistR32dStepSubclass(AbstractPipeline[DistR32dParams]):
    name = "dist_r32d_step_subclass"
    validate_steps = True

    def define_jobs(self, runtime_params: DistR32dParams) -> Any:
        yield job([{"data": {"id": 1, "amount": 10.0}}, {"data": {"id": 2, "amount": 5.0}}])

    def define_transformations(self, records: List[Any], runtime_params: DistR32dParams) -> Any:
        return [dist_r32d_tax]

    def define_destination(self, records: List[Any], runtime_params: DistR32dParams) -> Any:
        return _per_record(runtime_params, "data.id")


# --------------------------------------------------------------------------------
# A transformation declared inside the hook; another function under its name
# --------------------------------------------------------------------------------


class DistR32dHookClash(AbstractPipeline[DistR32dParams]):
    name = "dist_r32d_hook_clash"

    def define_jobs(self, runtime_params: DistR32dParams) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: DistR32dParams) -> Any:
        factor = 3

        @transformation("dist_r32d_hook_step")
        def dist_r32d_hook_step(
            records: List[Dict[str, Any]], runtime_params: DistR32dParams
        ) -> List[Dict[str, Any]]:
            return [{**r, "value": r["id"] * factor} for r in records]

        steps: List[Any] = [dist_r32d_hook_step]
        if runtime_params.get("scenario") == "clash":

            @transformation("dist_r32d_hook_step")
            def dist_r32d_other_step(
                records: List[Dict[str, Any]], runtime_params: DistR32dParams
            ) -> List[Dict[str, Any]]:
                return records

            steps.append(dist_r32d_other_step)
        return steps

    def define_destination(self, records: List[Any], runtime_params: DistR32dParams) -> Any:
        return _per_record(runtime_params, "id")
