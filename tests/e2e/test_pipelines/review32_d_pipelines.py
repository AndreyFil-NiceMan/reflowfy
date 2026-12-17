"""E2E pipelines for review 32, part D (``tests/e2e/test_review32_d.py``).

Each sends to the mock API's ``/gaps/{run}/{name}`` under a per-test ``run`` key.

- ``e2e_r32d_typed_fail``: ``record_type`` is a ``TypedRecord`` subclass
  (``R32dTaxed(TypedRecord[R32dOrder])``) with ``on_invalid_record = "fail"``; the second
  order's ``data.id`` is a string, so the job fails with ``RecordValidationError`` (a
  subclass used to check nothing: the job completed and sent both).
- ``e2e_r32d_step_subclass``: ``validate_steps = True``; the step is annotated
  ``-> List[R32dTaxed]``. ``scenario="broken"`` returns orders whose ``data.id`` is a
  string, which the check refuses (``StepOutputError``); the default returns them as
  declared and they arrive.
- ``e2e_r32d_hook_clash``: ``define_transformations`` declares
  ``@transformation("e2e_r32d_hook_step")`` itself (it runs again before every step: the
  same declaration registers again); ``scenario="clash"`` also declares another function
  under that name, which is refused, so the job fails.
"""

from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired, TypedDict

from reflowfy import AbstractPipeline, Param, RuntimeParams, TypedRecord, job, transformation
from tests.e2e.test_pipelines.framework_gaps_pipelines import gap_destination


class R32dOrder(TypedDict):
    id: int
    amount: float


class R32dTaxed(TypedRecord[R32dOrder]):
    tax: NotRequired[float]


class R32dParams(RuntimeParams, total=False):
    run: str
    scenario: Annotated[NotRequired[str], Param(default="ok")]


# ---------------------------------------------------------------------------
# record_type a TypedRecord subclass, on_invalid_record="fail"
# ---------------------------------------------------------------------------


class R32dTypedFail(AbstractPipeline[R32dParams]):
    name = "e2e_r32d_typed_fail"
    record_type = R32dTaxed
    on_invalid_record = "fail"

    def define_jobs(self, runtime_params: R32dParams) -> Any:
        orders: List[Any] = [
            {"data": {"id": 1, "amount": 10.0}},
            {"data": {"id": "two", "amount": 1.0}},  # id is a str: does not match R32dOrder
        ]
        yield job(orders)

    def define_transformations(self, records: List[Any], runtime_params: R32dParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32dParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "typed_fail")


# ---------------------------------------------------------------------------
# validate_steps: a step whose return type is a TypedRecord subclass
# ---------------------------------------------------------------------------


@transformation("e2e_r32d_tax")
def e2e_r32d_tax(records: List[R32dTaxed], runtime_params: R32dParams) -> List[R32dTaxed]:
    out: List[Any] = []
    for record in records:
        data: Dict[str, Any] = dict(record["data"])
        if runtime_params.get("scenario") == "broken":
            data["id"] = str(data["id"])  # breaks R32dOrder.id: int
        out.append({"data": data, "tax": round(float(data["amount"]) * 0.2, 2)})
    return out


class R32dStepSubclass(AbstractPipeline[R32dParams]):
    name = "e2e_r32d_step_subclass"
    validate_steps = True

    def define_jobs(self, runtime_params: R32dParams) -> Any:
        yield job([{"data": {"id": 1, "amount": 10.0}}, {"data": {"id": 2, "amount": 5.0}}])

    def define_transformations(self, records: List[Any], runtime_params: R32dParams) -> Any:
        return [e2e_r32d_tax]

    def define_destination(self, records: List[Any], runtime_params: R32dParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "step_subclass")


# ---------------------------------------------------------------------------
# A transformation declared inside the hook; another function under its name
# ---------------------------------------------------------------------------


class R32dHookClash(AbstractPipeline[R32dParams]):
    name = "e2e_r32d_hook_clash"

    def define_jobs(self, runtime_params: R32dParams) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: R32dParams) -> Any:
        factor = 3

        @transformation("e2e_r32d_hook_step")
        def e2e_r32d_hook_step(
            records: List[Dict[str, Any]], runtime_params: R32dParams
        ) -> List[Dict[str, Any]]:
            return [{**r, "value": r["id"] * factor} for r in records]

        steps: List[Any] = [e2e_r32d_hook_step]
        if runtime_params.get("scenario") == "clash":

            @transformation("e2e_r32d_hook_step")
            def e2e_r32d_other_step(
                records: List[Dict[str, Any]], runtime_params: R32dParams
            ) -> List[Dict[str, Any]]:
                return records

            steps.append(e2e_r32d_other_step)
        return steps

    def define_destination(self, records: List[Any], runtime_params: R32dParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "hook_clash")
