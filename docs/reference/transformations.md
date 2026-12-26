# Transformations

Steps run in the order `define_transformations` returns them. The runner re-resolves the list before every step, so a step may add later ones, but a re-resolution may only append: dropping or renaming a step that already ran fails the job with `TransformationError`. A list may hold decorated classes bare (`[add_tax, mul(factor=2)]`).

## Ways to write a step

| Form | Signature | Behavior |
| --- | --- | --- |
| `@transformation` (batch) | `f(records, runtime_params, **options) -> records` | Runs once per job. Sync functions run in a thread. |
| `@transformation` on `async def` | same | Awaited on the job's loop. |
| `@transformation(per_record=True)` on `async def` | `f(record, runtime_params, **options) -> record \| list \| None` | Every record awaited, `concurrency` at a time (default `TRANSFORM_CONCURRENCY`, 16). Order kept. |
| `@transformation(per_record=True)` on `def` | same | `SyncRecordTransformation`: records in order in one thread. |
| `BaseTransformation` subclass | `apply(records, runtime_params)` | For a step with its own constructor state. |
| `AsyncTransformation` subclass | `async def apply_async(...)` | Async batch step with state. |
| `RecordTransformation` subclass | `async def apply_record(...)`, plus `setup()` and `teardown()` | One shared client per job (an `httpx.AsyncClient` costs about 40 ms to build). |

The decorator works bare or called, and the name defaults to the function name (it is the metric label and must be unique).

## Decorator knobs (keyword-only)

| Knob | Applies to | Effect |
| --- | --- | --- |
| `name` | all | Step name in logs, metrics, `reflowfy test`. |
| `per_record` | all | Switches granularity. |
| `concurrency` | per-record `async def` | Records in flight. |
| `timeout` | `async def` | Seconds per record, or for the whole batch; becomes `TimeoutError`. Cannot stop code that blocks (logged as `step_blocks_event_loop`). Raises `TypeError` on a sync `def`. |
| `on_error` | per-record | `"fail"` (default) fails the job. `"skip"` drops the record, reason is the exception type name. `"keep"` sets it aside and sends the others ([runs.md](runs.md)). |
| `retry` | all | A `RetryConfig` for in-job retries of this step. |

Knobs that cannot apply raise `TypeError` at decoration, not mid-job.

## Options

Parameters after `(records, runtime_params)` are options given when the step is built: `def multiply(records, params, *, factor)` is used as `multiply(factor=2)`. An unknown or missing option raises `TypeError` inside `define_transformations`. Options are kept on the instance as `.options`.

## The per-record return contract

A per-record step returns one dict, a list of dicts (one in, many out; `[]` drops it), or `None` (silent drop). Anything else (tuple, string, scalar, a list holding a non-dict) fails the job with `RecordContractError`, and no `on_error` hides that.

## Controlling flow from inside a step

| Raise | Effect |
| --- | --- |
| `SkipRecord("why", extra={...})` | Drops that record with a counted reason. `extra` goes to a `record_skipped` log line only, never to stats or labels. Only valid in per-record steps. |
| `SkipJob("why", extra={...})` | Drops the whole job: no write, no failure. Allowed in `fetch`, any transformation, `define_transformations` and `define_destination`. Recorded as `completed` with 0 records and counted as `skipped`. |
| `TransformationError` | Fails the job. A bare exception is wrapped with the step name and the exact `culprit_index`. |

## Conditional steps

`should_apply_transformation(transformation, runtime_params, records)` on the pipeline runs before each step. Returning `False` keeps the step's position but does not run it; it is reported as mode `skipped`. If the hook raises, the job fails naming the step.

## Record validation (opt-in)

- `record_type = TypedRecord[Order]` checks records right after fetch, using pydantic in strict validate-only mode (records are never rewritten).
- `on_invalid_record = "fail"` raises `RecordValidationError`; `"skip"` drops with a reason like `invalid data.amount: missing`.
- `validate_steps = True` checks every step's output against its return annotation (`-> List[X]`, `-> X | None`, or an `output_type` class attribute). A mismatch always fails the job with `StepOutputError`.

## Other details

- Steps are sequential. Concurrent records of one step share `runtime_params`: read it, do not write it.
- `reflowfy new transformation <name>` scaffolds one.
- Starting another pipeline from a step is covered in [combining-pipelines.md](combining-pipelines.md).
