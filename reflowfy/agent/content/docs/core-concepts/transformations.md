# Transformations

> Online: https://reflowfy.dev/core-concepts/transformations

A transformation is a processing step applied to records between the source and the destination. A pipeline's `define_transformations()` returns an ordered list of steps; each step receives the output of the previous one, and the last step's output is what the destination sends.

This page covers batch steps (the whole job's records at once). For steps that run once per record, async steps, options and conditional steps, see [Per-record and async transformations](./per-record-and-async.md). For dropping records or whole jobs, see [Skipping records and jobs](./skipping.md).

## Defining a transformation

Decorate a function with `@transformation`. It receives the job's `records` and `runtime_params`, and returns the new list of records:

```python
# transformations/enrich_records.py
from reflowfy import Records, RuntimeParams, transformation


@transformation
def enrich_records(records: Records, runtime_params: RuntimeParams) -> Records:
    execution_id = runtime_params.get("execution_id", "")
    return [{**record, "_execution_id": execution_id, "_processed": True} for record in records]
```

The decorator can be used bare (`@transformation`) or called (`@transformation("enrich_v2")`, or `@transformation(name="enrich_v2")`). The step's **name** defaults to the function's name and is what appears in logs, metrics and `reflowfy test` output. It must be unique: defining two transformations with the same name raises a `ValueError` when the second one is defined.

## Using transformations in a pipeline

List the decorated functions in `define_transformations()`. A step without options can be listed bare or called; both are the same:

```python
from reflowfy import AbstractPipeline, RuntimeParams, Records, Transformations

from transformations.enrich_records import enrich_records
from transformations.tag_category import tag_category


class MyPipeline(AbstractPipeline[RuntimeParams]):
    name = "my_pipeline"

    # define_source / define_destination omitted

    def define_transformations(self, records: Records, runtime_params: RuntimeParams) -> Transformations:
        return [enrich_records, tag_category()]
```

Steps run in the order returned. If a step returns an empty list, the following steps receive an empty list and nothing is sent.

## Chaining and conditional steps

`define_transformations()` is ordinary Python, so you can build the list from parameters:

```python
from typing import Annotated

from typing_extensions import NotRequired

from reflowfy import AbstractPipeline, Param, Records, RuntimeParams, Transformations

from transformations.enrich_records import enrich_records
from transformations.tag_category import tag_category


class MyParams(RuntimeParams, total=False):
    tag_categories: Annotated[NotRequired[bool], Param(default=False)]


class MyPipeline(AbstractPipeline[MyParams]):
    name = "my_conditional_pipeline"

    def define_transformations(self, records: Records, runtime_params: MyParams) -> Transformations:
        steps: Transformations = [enrich_records]
        if runtime_params.get("tag_categories"):
            steps = [*steps, tag_category]
        return steps
```

:::note The list may only grow
The framework calls `define_transformations()` again before every step (so a step can depend on what earlier steps produced). A later call may **append** steps, but dropping or renaming a step that already ran fails the job with a `TransformationError`. To decide per step whether it runs, use [`should_apply_transformation`](./per-record-and-async.md#conditional-steps-should_apply_transformation) instead of removing it from the list.
:::

## Options

Parameters after `(records, runtime_params)` are **options**: values given when the step is built and passed to every call. Make them keyword-only:

```python
@transformation
def multiply(records: Records, runtime_params: RuntimeParams, *, field: str, factor: int) -> Records:
    return [{**r, field: r[field] * factor} for r in records]


def define_transformations(self, records, runtime_params):
    return [multiply(field="amount", factor=2)]
```

Options are checked against the function's signature when the step is built, so an unknown or missing option raises `TypeError` inside `define_transformations()`, naming the transformation, rather than failing mid-job.

## Async batch steps

A batch transformation may be `async def`. It is awaited on the job's event loop; a regular `def` runs in a worker thread so the loop stays free:

```python
import httpx

from reflowfy import Records, RuntimeParams, transformation


@transformation
async def attach_rates(records: Records, runtime_params: RuntimeParams) -> Records:
    async with httpx.AsyncClient() as client:
        rates = (await client.get("https://rates.example.com/latest")).json()
    return [{**r, "rate": rates[r["currency"]]} for r in records]
```

Async and sync steps can be mixed freely in one list. See [Per-record and async transformations](./per-record-and-async.md) for steps that call a service once per record, concurrently.

## Typed params: prefer the decorator

Annotate `runtime_params` with your pipeline's own params `TypedDict` and the type checker validates the function body, including typos in key names:

```python
from typing import Annotated, Literal

from typing_extensions import NotRequired

from reflowfy import Param, Records, RuntimeParams, transformation


class ElasticTestParams(RuntimeParams, total=False):
    filter_status: Annotated[NotRequired[Literal["active", "inactive"]], Param(default="active")]


@transformation
def keep_status(records: Records, runtime_params: ElasticTestParams) -> Records:
    status = runtime_params.get("filter_status", "active")   # a typo here is a type error
    return [r for r in records if r.get("status") == status]
```

A `BaseTransformation` subclass cannot do this: its `apply` must keep `Dict[str, Any]` for `runtime_params` (narrowing a parameter type in an override is rejected by mypy and pyright). Prefer `@transformation` whenever a step should be checked against a pipeline's params.

## Class-based transformations

Subclass `BaseTransformation` only when the step needs its own constructor state:

```python
from typing import Any, Dict, List

from reflowfy import BaseTransformation


class FilterByStatus(BaseTransformation):
    name = "filter_by_status"

    def __init__(self, allowed_status: str) -> None:
        self.allowed_status = allowed_status

    def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        return [r for r in records if r.get("status") == self.allowed_status]


# in define_transformations:
#     return [FilterByStatus(allowed_status="active")]
```

For an async batch step with state, subclass `AsyncTransformation` and implement `async def apply_async(self, records, runtime_params)`. For a per-record step that shares one client across records, subclass `RecordTransformation` (see [Per-record and async transformations](./per-record-and-async.md#one-shared-client-recordtransformation)).

| Form | Implement | Runs |
|---|---|---|
| `@transformation` on `def` | the function | Once per job, in a thread |
| `@transformation` on `async def` | the function | Once per job, awaited |
| `BaseTransformation` subclass | `apply(records, runtime_params)` | Once per job, in a thread |
| `AsyncTransformation` subclass | `async apply_async(records, runtime_params)` | Once per job, awaited |
| `@transformation(per_record=True)` / `RecordTransformation` | see [per-record](./per-record-and-async.md) | Once per record |

## Runtime context in transformations

`runtime_params` holds the user's parameters plus keys Reflowfy adds for the job. All framework keys are optional, so read them with `.get()`:

| Key | Description |
|---|---|
| `execution_id` | Unique ID of this pipeline run |
| `batch_id` | Batch ID shared by all jobs of the execution |
| `pipeline_name` | Name of the running pipeline |
| `created_at` | ISO 8601 timestamp of when the execution was created |
| `batch_number` / `total_batches` | The checkpoint batch this job was planned in (1-based) and how many there are |
| `retry_count` / `is_retry` | Automatic retries this job has already used, and whether this run is one (see [Retries](../operations/retries.md)) |
| `pushed_records` | [PushPipeline](./pipelines/push-pipeline.md) only: this job's share of the pushed records |

A batch step may write a value into `runtime_params` for later steps of the same job to read. If you use a params `TypedDict`, declare that key in it too:

```python
class CountParams(RuntimeParams, total=False):
    step1_count: int


@transformation
def step1(records: Records, runtime_params: CountParams) -> Records:
    runtime_params["step1_count"] = len(records)
    return records


@transformation
def step2(records: Records, runtime_params: CountParams) -> Records:
    count = runtime_params.get("step1_count", 0)
    return [{**r, "_total": count} for r in records]
```

Do not write to `runtime_params` from a per-record step: its records run concurrently and share the same dict.

## Failures and retries

Any exception from a step fails the job with a `TransformationError` naming the step (and, for a per-record step, the index of the record that failed). Two exceptions have special meaning: `SkipRecord` and `SkipJob`; see [Skipping records and jobs](./skipping.md).

To retry a flaky step inside the job before failing it, pass a `RetryConfig`:

```python
from reflowfy import RetryConfig, transformation


@transformation(retry=RetryConfig(max_attempts=3))
async def call_service(records, runtime_params):
    ...
```

A batch step is called again with the same batch; a per-record step retries only the record that failed. By default only timeouts, connection errors and source/destination errors are retried, never bugs such as `KeyError` or `ValueError`. A `BaseTransformation` subclass sets a `retry` class attribute instead. See [Retries](../operations/retries.md) for the full options and for job-level retries.

## A complete example

A batch step with an option and a per-record step that drops a record with a reason, run through
the test harness with no services:

```python
# example: runs as-is
from reflowfy import (
    AbstractPipeline,
    Records,
    RuntimeParams,
    SkipRecord,
    console_destination,
    mock_source,
    transformation,
)
from reflowfy.testing import run_pipeline


@transformation("doc_scale", per_record=True)
def scale(record, runtime_params, *, factor):
    if record["data"]["n"] < 0:
        raise SkipRecord("negative")  # a short fixed reason: reasons are counted
    return {"data": {"n": record["data"]["n"] * factor}}


@transformation("doc_add_total")
def add_total(records: Records, runtime_params: RuntimeParams) -> Records:
    total = sum(r["data"]["n"] for r in records)
    return [{**r, "total": total} for r in records]


class ScalePipeline(AbstractPipeline[RuntimeParams]):
    name = "doc_scale_pipeline"

    def define_source(self, runtime_params):
        return mock_source(data=[{"n": 1}, {"n": -1}, {"n": 3}])

    def define_transformations(self, records, runtime_params):
        return [scale(factor=10), add_total]

    def define_destination(self, records, runtime_params):
        return console_destination()


result = run_pipeline("doc_scale_pipeline")
assert [r["data"]["n"] for r in result.sent] == [10, 30]
assert result.sent[0]["total"] == 40
assert result.skip_reasons == {"negative": 1}
assert [s.mode for s in result.steps] == ["per_record", "sync"]
```

## Scaffolding

```bash
reflowfy new transformation enrich_records
```

creates a starter transformation in your project's `transformations/` folder.
