# Content Deduplication

> Online: https://reflowfy.dev/operations/deduplication

By default every record a job produces is sent to its destination, even if the same record was already sent by an earlier job or an earlier run. Set `enable_duplicate_records = False` and each record is sent **at most once per destination**: a record another job already sent is dropped right before the send.

Deduplication happens on the worker, per record, and works **across executions**: re-running a pipeline over the same data sends nothing new.

| Value | Behavior |
|-------|----------|
| `True` *(default)* | Every record is sent, every time. |
| `False` | A record already sent to the same destination by any job is dropped. |

## Turning it on

```python
from reflowfy import AbstractPipeline, RuntimeParams


class LoadUsers(AbstractPipeline[RuntimeParams]):
    name = "load_users"
    enable_duplicate_records = False
```

It is also an `__init__` keyword argument, and one run can override it through the manager's run request:

```bash
curl -X POST http://localhost:8001/run \
  -H "Content-Type: application/json" \
  -d '{"pipeline_name": "load_users", "enable_duplicate_records": true}'
```

## How it works

After the transformations and right before the send, the worker hashes every record it is about to write. The hash covers:

- the pipeline name;
- the record's identity: the whole record **as sent** (after transformations), or the `dedup_key` you declare;
- the destination's identity: its class and config, **minus credentials** (rotating a password does not make every record new);
- the params the plan attached to the job with `job(records, **params)`.

The worker claims those hashes in PostgreSQL in bulk. Records whose hash another job already holds are dropped; the rest are sent.

| Outcome | Job state | Job stats |
|---------|-----------|-----------|
| All records new | `completed` | |
| Some records new | `completed` | `records_deduplicated: N` |
| No record new | `deduplicated` | `records_deduplicated: N` |

Details worth knowing:

- A claim held by the **same** job counts as won: a job re-run after its worker died is not a duplicate of itself.
- A job that fails releases its claims, so its retry can send the records.
- A job whose transformations dropped every record is not a duplicate; it simply sends nothing.
- When records were dropped, `define_destination` is called again with only the records that remain, so a destination built from the records (an `api_destination` body, for example) matches what is sent. A [per-record destination or a `fan_out`](../destinations/per-record-destinations.md) is not re-resolved; each record is deduplicated against each of its own destinations, so one record sent to two topics is two independent writes.

## `dedup_key`: what identifies a record

Because the hash covers the record as sent, a transformation that stamps `processed_at` makes every record new work. Name what identifies a record instead.

A field of the record:

```python
class OrdersById(AbstractPipeline[RuntimeParams]):
    name = "orders_by_id"
    enable_duplicate_records = False
    dedup_key = "order_id"
```

A callable `(record, runtime_params)`, wrapped in `staticmethod` in the class body. Use the params when part of the identity lives only there:

```python
class TenantParams(RuntimeParams, total=False):
    tenant: str


class OrdersPerTenant(AbstractPipeline[TenantParams]):
    name = "orders_per_tenant"
    enable_duplicate_records = False
    dedup_key = staticmethod(lambda record, params: (params.get("tenant"), record["order_id"]))
```

Rules:

- `dedup_key = "order_id"` reads `record["order_id"]` at the top level. Records from a built-in source look like `{"data": {...}}`, so use the callable form for a nested field: `staticmethod(lambda record, params: record["data"]["order_id"])`.
- A record missing the key field **fails the job** (`KeyError`) rather than being sent unchecked.
- A key that leaves a field out means a change to that field is **not** re-sent until the claim expires.
- `dedup_key` with `enable_duplicate_records = True` raises when the pipeline is constructed.

## Traps

- **Per-job params count.** Jobs tagged differently (`job(rows, slice="a")` vs `job(rows, slice="b")`) never deduplicate against each other. A `PushPipeline`'s `pushed_records`/`records` are left out of the hash.
- **An `api_destination` whose body carries the records.** In the default one-request-per-job mode the body is part of the destination's config, so every hash changes with the batch. Give it `dedup_identity=` (any JSON value naming the real target), or use `per_record=True`:

  ```python
  def define_destination(self, records, runtime_params):
      return api_destination(
          url="https://crm.example.com/bulk",
          body={"items": [r["data"] for r in records]},
          dedup_identity="crm-bulk",
      )
  ```

- **Retries re-send without it.** A retried job (`job_retry` or `/retry-failed`) runs from the start. With dedup off, records it had already written are written again.

## Retention

Claims are kept for `CONTENT_DEDUP_RETENTION_HOURS` (default `24`), then purged by a sweeper on the manager in chunks of `CONTENT_DEDUP_PURGE_CHUNK_SIZE` rows (default `10000`) per transaction, every `CONTENT_DEDUP_SWEEP_INTERVAL_SECONDS` (default `3600`). After a claim expires the same record is sent again: deduplication means "not twice within the retention window", not "never". For a longer window raise `CONTENT_DEDUP_RETENTION_HOURS` (set it on the manager, which purges; it is the same for every pipeline). For "never", make the destination idempotent as well (a Kafka key plus a compacted topic, an upsert by id). Plan for about 0.6 to 0.7 GB of PostgreSQL storage per 4 million records sent within the retention window.

## Observability

- Log: `Job <id>: N of M records already processed — dropped` (event `records_deduplicated`), or `job_deduplicated` when nothing was new.
- Job stats: `records_deduplicated`.
- Metrics: `reflowfy_records_deduplicated_total{pipeline}`; a fully deduplicated job counts as `reflowfy_jobs_processed_total{status="deduplicated"}`.
- Run stats: `deduplicated_jobs` in `/executions/{id}/stats`.

## Not to be confused with

Within one execution a job is never run twice, whatever this setting says: the worker claims a job before running it, and a redelivered Kafka message for a job already claimed is skipped (counted as `redelivered`). See [Executions](./executions.md#worker-claims-and-redelivery). Content deduplication is about the **same records** produced by **different jobs**, in the same run or another one.
