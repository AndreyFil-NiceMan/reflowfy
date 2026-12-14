# Per-record and Async Transformations

> Online: https://reflowfy.dev/core-concepts/per-record-and-async

A batch transformation (see [Transformations](./transformations.md)) is called once per job with all its records. A **per-record** transformation is called once per record. It is the natural fit for lookups and enrichment: call a service for each record, drop the records you don't want, or turn one record into several. With `async def`, many records are processed concurrently.

## Per-record steps

Add `per_record=True`. The function receives one `record` and returns the new record:

```python
from reflowfy import Record, RuntimeParams, transformation


@transformation(per_record=True)
def add_tax(record: Record, runtime_params: RuntimeParams) -> Record | None:
    if record["amount"] <= 0:
        return None                       # drop the record
    return {**record, "tax": record["amount"] * 0.2}
```

### What a per-record step may return

| Return | Effect |
|---|---|
| a record (`dict`) | Replaces the input record |
| a `list` of records | Replaces the input record, in place, with these records (one in, many out). `[]` drops it |
| `None` | Drops the record silently, like a filter |

Anything else (a tuple, a string, a number, a list holding a non-dict) fails the job with a `RecordContractError`, for example `record 3: RecordContractError: returned tuple; a per-record step returns a record, a list of records, or None`. This is treated as a bug in the step, so `on_error="skip"` does not hide it.

Output order follows input order, whatever the concurrency.

Exploding one record into several:

```python
from typing import List

from reflowfy import Record, RuntimeParams, transformation


@transformation(per_record=True)
def explode_items(order: Record, runtime_params: RuntimeParams) -> List[Record]:
    return [{"order_id": order["id"], **item} for item in order["items"]]
```

To drop a record **with a reason** that is logged and counted, raise `SkipRecord`; see [Skipping records and jobs](./skipping.md).

## `def` vs `async def`

| Function | How records run |
|---|---|
| per-record `def` | One after another, in order, in a single worker thread |
| per-record `async def` | `concurrency` records awaited at a time (default 16, or the `TRANSFORM_CONCURRENCY` environment variable), each optionally bounded by `timeout` |

A plain `def` is right for CPU work and simple logic. Use `async def` when each record waits on I/O (an HTTP call, a database lookup):

```python
import httpx

from reflowfy import Record, RuntimeParams, SkipRecord, transformation


@transformation(per_record=True, concurrency=32, timeout=10)
async def enrich_user(record: Record, runtime_params: RuntimeParams) -> Record:
    async with httpx.AsyncClient(base_url="https://users.example.com") as client:
        response = await client.get(f"/users/{record['user_id']}")
    user = response.json()
    if not user["active"]:
        raise SkipRecord("user inactive")
    return {**record, "user": user}
```

Building an HTTP client per record is slow (tens of milliseconds of CPU each). For one client shared by all the records of the step, use a [`RecordTransformation` subclass](#one-shared-client-recordtransformation).

Do not keep async clients at module level: each job may run on a new event loop.

## Decorator knobs

All knobs are keyword-only.

| Knob | Applies to | Default | Effect |
|---|---|---|---|
| `name` | all steps | the function's name | Name in logs, metrics and `reflowfy test`. Must be unique. Also accepted as the first positional argument: `@transformation("enrich_v2")` |
| `per_record` | all steps | `False` | Call the function once per record instead of once per job |
| `concurrency` | per-record `async def` | `TRANSFORM_CONCURRENCY` (16) | Records in flight at once. Must be at least 1 |
| `timeout` | per-record `async def` | none | Seconds allowed per record call. A timeout raises `TimeoutError("timed out after Ns")`, which then follows `on_error` |
| `on_error` | per-record steps | `"fail"` | `"fail"`: a record whose call raised fails the job, naming its index. `"skip"`: that record is dropped, with the exception's type name as the skip reason |
| `retry` | all steps | none | A `RetryConfig` to retry a failing call inside the job; see [Retries](../operations/retries.md) |

A knob that cannot apply raises `TypeError` when the function is decorated:

- `concurrency`, `timeout` or `on_error` on a batch step (without `per_record=True`);
- `concurrency` or `timeout` on a per-record **`def`**: its records run one at a time in a thread, where a running call cannot be interrupted.

Values out of range (`concurrency=0`, `timeout=0`, `on_error="ignore"`) raise `ValueError`.

### `on_error="skip"`

```python
@transformation(per_record=True, timeout=5, on_error="skip")
async def geocode(record, runtime_params):
    ...
```

A record whose call raised, or timed out, is dropped and counted with its exception type as the reason (`TimeoutError`, `HTTPStatusError`, ...), never the message, since a message can carry record values. Be aware this also hides your own bugs: a `KeyError` from an unexpected record shape becomes a skip with reason `KeyError`. Check the skip reasons in your tests (see [Testing pipelines](../testing/testing-pipelines.md)).

`SkipRecord` and `SkipJob` keep their meaning whatever `on_error` says.

## Options

Parameters after `(record, runtime_params)` (or `(records, runtime_params)` for a batch step) are **options**, given as keyword arguments when the step is built and passed to every call:

```python
@transformation(per_record=True)
def scale(record, runtime_params, *, field: str, factor: int):
    return {**record, field: record[field] * factor}


def define_transformations(self, records, runtime_params):
    return [scale(field="amount", factor=10)]
```

Options are bound against the function's signature right there, so a typo or a missing option raises `TypeError` inside `define_transformations()`, naming the transformation. A step without options can be listed bare (`add_tax`) or called (`add_tax()`).

## One shared client: `RecordTransformation`

Subclass `RecordTransformation` when the records of a step should share a resource such as an HTTP client. `setup()` runs once before the step's records, `teardown()` once after them (even on failure). `concurrency`, `timeout` and `on_error` are class attributes:

```python
import httpx

from reflowfy import RecordTransformation, SkipRecord


class RiskScore(RecordTransformation):
    name = "risk_score"
    concurrency = 8       # records in flight
    timeout = 5.0         # seconds per record
    on_error = "skip"     # a failed or timed-out lookup drops that record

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


# in define_transformations:
#     return [RiskScore()]
```

Build the step **inside** `define_transformations` (`return [RiskScore()]`), as above: that call happens per job, so each job's `setup()` writes to its own instance. A step kept in a module-level variable is one instance shared by every job the process runs at once, and their clients overwrite each other.

`apply_record` follows the same [return contract](#what-a-per-record-step-may-return) as the decorator. For a synchronous per-record class, subclass `SyncRecordTransformation` and implement `apply_record_sync(record, runtime_params)` (it may not set `concurrency` or `timeout`).

For an async **batch** step with state, subclass `AsyncTransformation` and implement `async def apply_async(self, records, runtime_params)`.

## Shared `runtime_params`: read, don't write

The concurrent records of one step share the same `runtime_params` dict. Read from it; do not write to it from a per-record step. Steps themselves still run one after another, so a batch step can pass a value to later steps (see [Transformations](./transformations.md#runtime-context-in-transformations)).

Retries and rate limits for the remote calls a step makes are yours to write (or use `retry=`); the framework only caps the concurrency and the per-record timeout.

## Async pipeline hooks

`define_transformations`, `define_destination` and `should_apply_transformation` may also be `async def`; they are awaited on the job's loop. The other pipeline hooks (`define_source`, `define_jobs`, `define_parameters`, `define_rate_limit` and the lifecycle hooks) must be regular functions: defining one as `async def` raises `TypeError` when the class is defined.

## Conditional steps: `should_apply_transformation`

Override `should_apply_transformation(transformation, runtime_params, records)` on the pipeline to decide, before each step runs, whether it applies. It sees the records as they are at that point:

```python
from reflowfy import AbstractPipeline, RuntimeParams


class OrdersPipeline(AbstractPipeline[RuntimeParams]):
    name = "orders"

    def should_apply_transformation(self, transformation, runtime_params, records):
        if transformation.name == "geocode":
            return any("address" in r for r in records)
        return True
```

A declined step:

- keeps its place in the list and is not offered again, but does not run (and its output is not validated);
- is reported with mode `skipped`: `reflowfy test` prints `– geocode  not applied (should_apply_transformation declined it)`, and the worker logs `transform_declined`;
- does not change the job's outcome.

If the hook raises, the job fails with a `TransformationError` naming the step; raising `SkipJob` drops the job. The default applies every step.

This is the right tool for skipping a step at runtime. Removing a step that already ran from `define_transformations()`'s list fails the job (the list may only grow, see [Transformations](./transformations.md#chaining-and-conditional-steps)).

## Seeing what ran

`reflowfy test <pipeline> -v` shows each step with its duration and mode (`sync`, `async`, `per_record` with its concurrency, or `skipped`); `--json` includes `mode` per step. Per-step durations are also stored in the job's stats. See [Observability](../operations/observability.md).
