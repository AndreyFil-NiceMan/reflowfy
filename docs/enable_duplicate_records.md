# Record Deduplication: `enable_duplicate_records`

## Overview

By default every record a job produces is sent to its destination, even if the same record was
already sent by an earlier job or an earlier run.

`enable_duplicate_records` changes that:

| Value | Behavior |
|-------|----------|
| `True` *(default)* | Every record is sent, every time |
| `False` | Each record is sent **at most once per destination** — a record another job already sent is dropped before the send |

Deduplication happens **on the worker, per record, right before the send**. It works across
executions: re-running a pipeline over the same data sends nothing new.

(This setting was called `enable_duplicate_jobs` until 2026-12; it has deduplicated records, not
jobs, since the worker-side rewrite.)

---

## Setting It on the Pipeline

```python
from reflowfy import AbstractPipeline, RuntimeParams

class LoadUsers(AbstractPipeline[RuntimeParams]):
    name = "load_users"
    enable_duplicate_records = False   # each record sent at most once
```

It is also an `__init__` keyword argument.

## Overriding Per Request

`POST /run` on the manager accepts `enable_duplicate_records`; the request value wins over the
pipeline's attribute:

```bash
curl -X POST http://localhost:8001/run \
  -H "Content-Type: application/json" \
  -d '{"pipeline_name": "load_users", "enable_duplicate_records": true}'
```

---

## How It Works

With `enable_duplicate_records = False` the manager sets `dedup_check` on every job it dispatches.
The worker, after the transformations and before the send:

1. Hashes every record it is about to write (`execution/content_dedup.py`
   `compute_record_hash`):
   - the pipeline name,
   - the record's identity — the whole record **as sent** (after transformations), or the
     `dedup_key` you declare,
   - the destination's identity — its class and config, minus credentials,
   - the params the plan attached to the job with `job(...)`, minus the slice keys.
2. Claims those hashes in bulk in the `processed_records` table.
3. Drops the records whose hash another job already holds, and sends the rest.

| Outcome | Job state | Stats |
|---------|-----------|-------|
| All records new | `completed` | — |
| Some records new | `completed` | `records_deduplicated: N` |
| No record new | `deduplicated` | `records_deduplicated: N` |

A claim held by the **same** job counts as won (a job re-run after its worker died is not a
duplicate of itself). A failed job releases its claims, so its retry can send the records.
Claims expire after `CONTENT_DEDUP_RETENTION_HOURS` (default 24).

### `dedup_key`: what identifies a record

The record is hashed as sent, so a transformation that stamps `processed_at` makes every record
new. Name what identifies a record instead:

```python
class OrdersById(AbstractPipeline[RuntimeParams]):
    name = "orders_by_id"
    enable_duplicate_records = False
    dedup_key = "order_id"   # a field, or staticmethod(lambda record, params: ...)
```

The field is looked up in the record, then under `data`, where a source puts what it fetched. A
record without it fails the job, and fails `reflowfy test` and `run_pipeline` too.

A key that leaves a field out means a change to that field is **not** re-sent until the claim
expires. `dedup_key` with `enable_duplicate_records = True` raises.

### Traps

- Per-job params count: jobs tagged differently (`job(rows, slice="a")`) never dedup against
  each other.
- An `api_destination` whose `body` carries the records makes the body part of every hash; give it
  `dedup_identity=`.

---

## Observability

- Log: `Job <id>: N of M records already processed — dropped` (`records_deduplicated`), or
  `job_deduplicated` when nothing was new.
- Job stats: `records_deduplicated`.
- Metrics: `reflowfy_records_deduplicated_total{pipeline}`; a fully deduplicated job counts as
  `reflowfy_jobs_processed_total{status="deduplicated"}`.

---

## Not to Be Confused With

Within one execution, a job is never run twice whatever this setting says: the worker claims a
job before running it, and a redelivered Kafka message for a job already running or finished is
skipped (`status="redelivered"`).

---

## Tests

Unit: `tests/unit/test_record_dedup_worker.py`. E2E: `tests/e2e/test_record_dedup.py`,
`tests/e2e/test_worker_content_dedup.py`, `tests/e2e/test_deduplication.py`.
