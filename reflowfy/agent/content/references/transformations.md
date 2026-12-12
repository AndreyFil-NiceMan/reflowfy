# Transformations

`define_transformations(records, runtime_params)` returns the ordered steps for a job. List decorated functions bare (`[add_tax, multiply(factor=2)]`). The list is re-resolved before every step, and a re-resolution may only append: dropping or renaming a step that already ran fails the job.

## Forms of a step

| Form | Signature | Behavior |
| --- | --- | --- |
| `@transformation` | `f(records, runtime_params, **options) -> records` | Batch, once per job. A sync function runs in a thread. |
| `@transformation` on `async def` | same | Awaited on the job's loop. |
| `@transformation(per_record=True)` on `async def` | `f(record, runtime_params, **options) -> record \| list \| None` | Each record awaited, `concurrency` at a time (default 16). Order kept. |
| `@transformation(per_record=True)` on `def` | same | Records in order, in one thread. |
| `BaseTransformation` subclass | `apply(records, runtime_params)` | Only when the step needs its own constructor state. |
| `AsyncTransformation` subclass | `async def apply_async(...)` | Async batch step with state. |
| `RecordTransformation` subclass | `async def apply_record(...)`, plus `setup()` / `teardown()` | One shared client per job, for example an `httpx.AsyncClient`. |

Prefer the decorator: annotate `runtime_params` with your own params TypedDict and the type checker validates the body.

## Decorator knobs (keyword-only)

| Knob | Applies to | Effect |
| --- | --- | --- |
| `name` | all | Name in logs, metrics, reports. Must be unique. Defaults to the function name. |
| `per_record` | all | Switch granularity. |
| `concurrency` | per-record `async def` | Records in flight. |
| `timeout` | per-record `async def` | Seconds per call, becomes `TimeoutError`. `TypeError` on a sync `def`. |
| `on_error` | per-record | `"fail"` (default) or `"skip"` (drop the record, reason is the exception type). |
| `retry` | all | A `RetryConfig` for in-job retries of this step. |

A knob that cannot apply raises `TypeError` when the function is decorated.

## Options

Parameters after `(records, runtime_params)` are options given when the step is built: `def multiply(records, params, *, factor)` is used as `multiply(factor=2)`. An unknown or missing option raises `TypeError` inside `define_transformations`.

## Per-record return contract

Return one dict, a list of dicts (one in, many out; `[]` drops it), or `None` (silent drop). A tuple, string, scalar, or a list holding a non-dict fails the job with `RecordContractError`, and `on_error="skip"` does not hide it.

```python
# example: runs as-is
from reflowfy import (
    AbstractPipeline,
    RuntimeParams,
    SkipRecord,
    console_destination,
    mock_source,
    transformation,
)
from reflowfy.testing import run_pipeline


@transformation("transforms_ref_scale", per_record=True)
def scale(record, runtime_params, *, factor):
    if record["data"]["n"] < 0:
        raise SkipRecord("negative")  # short fixed reason: reasons are counted as metrics
    return {"data": {"n": record["data"]["n"] * factor}}


class ScalePipeline(AbstractPipeline[RuntimeParams]):
    name = "transforms_ref_scale_pipeline"

    def define_source(self, runtime_params):
        return mock_source(data=[{"n": 1}, {"n": -1}, {"n": 3}])

    def define_transformations(self, records, runtime_params):
        return [scale(factor=10)]

    def define_destination(self, records, runtime_params):
        return console_destination()


result = run_pipeline("transforms_ref_scale_pipeline")
assert [r["data"]["n"] for r in result.sent] == [10, 30]
```

## One shared client for a per-record async step

A decorated `async def` builds whatever it needs per record. For an HTTP client shared by all the step's records, subclass `RecordTransformation`: `setup()` and `teardown()` run once around them, and `concurrency`, `timeout` and `on_error` are class attributes.

```python
import httpx

from reflowfy import RecordTransformation, SkipRecord


class RiskScore(RecordTransformation):
    name = "risk_score"
    concurrency = 8   # records in flight
    timeout = 5.0     # seconds per record
    on_error = "skip"  # a failed or timed-out lookup drops that record

    async def setup(self, runtime_params):
        self.client = httpx.AsyncClient(base_url="https://risk.example.com")

    async def teardown(self):
        await self.client.aclose()

    async def apply_record(self, record, runtime_params):
        response = await self.client.get("/v1/score", params={"customer_id": record["id"]})
        response.raise_for_status()
        score = response.json()["score"]
        if score < 0.5:
            raise SkipRecord("score below 0.5")
        return {**record, "score": score}
```

`on_error="skip"` hides your own bugs too (a `KeyError` from a wrong record shape becomes a skip with reason `KeyError`). Assert `result.skip_reasons` in the test.

## Controlling flow

| Raise | Effect |
| --- | --- |
| `SkipRecord("why", extra={...})` | Drop that record. Only in per-record steps. `extra` goes to one log line, never to stats or metric labels. |
| `SkipJob("why", extra={...})` | Drop the whole job: nothing written, not a failure. Allowed in `fetch`, any step, `define_transformations`, `define_destination`. Recorded as `completed` with 0 records and counted as `skipped`. |
| any other exception | Fails the job. It is wrapped in `TransformationError` naming the step and, for per-record steps, the exact record index. |

Reasons are counted (max 20 distinct per step, 200 characters each), so use short fixed phrases. Never put a record value in a reason.

## Conditional steps

`should_apply_transformation(transformation, runtime_params, records)` on the pipeline runs before each step. Returning `False` keeps the step's position but skips it (reported as mode `skipped`). If it raises, the job fails naming the step.

## Record validation (opt-in)

- `record_type = TypedRecord[Order]` checks records right after fetch (pydantic, strict, validate only: records are never rewritten). Constraints work: `amount: Annotated[float, Field(ge=0)]`, `currency: Literal["EUR", "USD"]`. With `on_invalid_record = "skip"` a bad record is dropped with a reason like `invalid data.amount: greater_than_equal` or `invalid data.currency: literal_error` (field path and pydantic error type, never the value); `skip_reasons` counts them and the CLI prints them as "skipped by SkipRecord" too.
- **Known defect, work around it:** a record type made by subclassing (`class TaxedOrder(TypedRecord[Order])`) leaves `data` unchecked, so a record without `data.amount` passes `record_type` and `validate_steps`. Write the shape out instead: `class TaxedOrder(TypedDict): data: Order; tax: NotRequired[float]`, and test that a bad record is rejected.
- `on_invalid_record = "fail"` raises `RecordValidationError`; `"skip"` drops the record with a reason such as `invalid data.amount: missing`.
- `validate_steps = True` checks each step's output against its return annotation (`-> List[X]`, `-> X | None`, or an `output_type` class attribute). A mismatch always fails the job with `StepOutputError`.

## Notes

- Steps run in order. The concurrent records of one step share `runtime_params`: read it, do not write it.
- Do not keep async clients at module level (each job may use a new event loop). Use `RecordTransformation.setup()`.
- Retries and rate limits for remote calls inside a step are yours to write; the framework only caps concurrency and the per-record timeout.
- Starting another pipeline from a step: see chaining.
- `reflowfy new transformation <name>` scaffolds one.
