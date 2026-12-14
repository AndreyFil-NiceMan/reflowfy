# Skipping Records and Jobs

> Online: https://reflowfy.dev/core-concepts/skipping

Not every record should be sent, and sometimes a whole job has nothing to do. Reflowfy gives you three ways to drop work without failing:

| How | Drops | Reason kept? | Where |
|---|---|---|---|
| Return `None` (or `[]`) | one record | no (a silent filter) | per-record transformation |
| `raise SkipRecord("why")` | one record | yes: logged, stored on the job, counted | per-record transformation (or per-record destination) |
| `on_error="skip"` | one record whose call raised | yes: the exception's type name | per-record transformation (or per-record destination) |
| `raise SkipJob("why")` | the whole job | yes: logged, stored on the job, counted | source `fetch`, any transformation, `define_transformations`, `define_destination` |

A skip is never a failure: the job still completes. What makes it different from an ordinary success is that it shows up in logs, job stats and metrics (see [Where skips show](#where-skips-show)).

## Filtering silently: return `None`

In a per-record step, returning `None` (or an empty list) drops the record with no reason recorded, like a filter:

```python
from reflowfy import Record, RuntimeParams, transformation


@transformation(per_record=True)
def only_paid(record: Record, runtime_params: RuntimeParams) -> Record | None:
    return record if record["status"] == "paid" else None
```

In a batch step, just leave the record out of the list you return. Use this for expected filtering you don't need to explain.

## Dropping a record with a reason: `SkipRecord`

Raise `SkipRecord` inside a per-record transformation to drop that one record and keep why. The rest of the job carries on:

```python
from reflowfy import Record, RuntimeParams, SkipRecord, transformation


@transformation(per_record=True)
async def enrich_user(record: Record, runtime_params: RuntimeParams) -> Record:
    user = await fetch_user(record["user_id"])   # your own lookup
    if not user["active"]:
        raise SkipRecord("user inactive")
    return {**record, "user": user}
```

`SkipRecord` only works in a **per-record** step (`@transformation(per_record=True)` or a `RecordTransformation`), because only there is there a single record to drop. Raised from a batch step it fails the job with a message saying so: filter the record out of the list instead, or raise `SkipJob`.

A [per-record destination](../destinations/per-record-destinations.md) can raise `SkipRecord` too, when it has no destination for a record.

### Keep reasons short and fixed

Reasons are **counted** (in job stats and metrics), so they must group: write `"user inactive"`, not `f"user {user_id} inactive"`. Never put a record value in a reason. Limits per step:

- at most **20 distinct reasons**; further ones are counted under `(other reasons)`;
- at most **200 characters** per reason (longer ones are cut).

### Per-record values: `extra=`

To log *which* record was skipped, pass the values as `extra=` instead of building them into the reason:

```python
raise SkipRecord("user inactive", extra={"user_id": record["user_id"]})
```

A `SkipRecord` with `extra` writes one `record_skipped` info log line for that record, with the step name, the record's index, the reason and your fields (inside the job's log context, so `execution_id`, `job_id` and `pipeline_name` are already there). The fields go to logs only, never to job stats or metric labels, so an ID is fine; don't put credentials or whole records there. Without `extra`, skips are only summarized per step (no per-record log volume).

## Skipping records that fail: `on_error="skip"`

```python
@transformation(per_record=True, timeout=5, on_error="skip")
async def geocode(record, runtime_params):
    ...
```

A record whose call raised, or timed out, is dropped through the same path as `SkipRecord`, with the exception's **type name** as the reason (`TimeoutError`, `HTTPStatusError`, ...). The message is not used, since it can carry record values. This also turns your own bugs into skips (a `KeyError` becomes reason `KeyError`), so check skip reasons in tests. It also hides outages from [job retries](../operations/retries.md): when a dependency is down every record is skipped, the job completes, and `job_retry` never sees a failure. Use `on_error="skip"` for errors that belong to one record (a 404 for that id); for a dependency that can be down, let the job fail (`"fail"`, the default) and retry it. A step returning the wrong type still fails the job. See [Per-record and async transformations](./per-record-and-async.md#on_errorskip).

## Dropping a whole job: `SkipJob`

Raise `SkipJob` to drop the current job: nothing is written to the destination and nothing fails. You can raise it from:

- a source's `fetch`;
- any transformation (batch or per-record);
- `define_transformations`;
- `define_destination`.

```python
from reflowfy import Records, RuntimeParams, SkipJob


def define_destination(self, records: Records, runtime_params: RuntimeParams):
    ready = [r for r in records if r["status"] == "ready"]
    if not ready:
        raise SkipJob("nothing ready yet")
    ...
```

The job is recorded as `completed` with 0 records (there is no separate "skipped" job state), the same as a job whose fetch returned nothing, but the reason is kept and the drop is counted as `skipped`. `SkipJob` is never retried by step or job retries.

`define_source` and `define_jobs` run while the execution is being planned, before any job exists, so `SkipJob` does not apply there.

`SkipJob` takes `extra=` too, for values that belong on the log line rather than in the reason:

```python
raise SkipJob("tenant disabled", extra={"tenant": runtime_params.get("tenant")})
```

The extras are added to the job's `job_dropped` log line only (not stats, not metrics).

**Dropping a job whose records were all skipped.** Steps run even when an earlier one left no records, so a last batch step can decide:

```python
@transformation("orders_require_records")
def require_records(records: Records, runtime_params: RuntimeParams) -> Records:
    if not records:
        raise SkipJob("every record was skipped")
    return records
```

Put it last in `define_transformations`. A job whose fetch returned nothing never reaches it: no step runs on an empty fetch, and the job completes with 0 records and no reason.

Records skipped by earlier steps are still reported when a later step drops the job: the job's stats carry both the record skip reasons and the job's `skip_reason`.

## Where skips show

| Where | Record skips (`SkipRecord`, `on_error="skip"`) | Job drops (`SkipJob`) |
|---|---|---|
| Worker logs | `<step> skipped N records ('reason' xN, ...)` (event `records_skipped`); plus one `record_skipped` line per record when `extra=` is given | `Job dropped by pipeline (<reason>)` (event `job_dropped`), with any `extra` fields |
| Job `stats` (in the job row, via the API) | `records_skipped`, `record_skip_reasons` (`{reason: count}`) | `skip_reason` |
| Metrics | `reflowfy_records_skipped_total{pipeline, transformation}` | `reflowfy_jobs_processed_total{status="skipped"}` |
| `reflowfy test` | each step lists `skipped N: <reason>`; the summary says `N skipped by SkipRecord`; `--json` has `records_skipped` and `skip_reasons` per step | `Job dropped by pipeline (SkipJob): <reason>`; `--json` has `jobs_dropped` |

Field names a user key in `extra=` would clash with (for example `message`, or a field the framework already sets) are moved to `labels.<key>` rather than failing the log call.

See [Observability](../operations/observability.md) for logging setup, metrics and job stats, and [Testing pipelines](../testing/testing-pipelines.md) for asserting skip reasons in tests.

## Invalid records

A pipeline with `record_type` set and `on_invalid_record = "skip"` drops records that do not match the type through the same path, with reasons like `invalid data.amount: missing`. See [Typed records](./pipelines/typed-records.md).
