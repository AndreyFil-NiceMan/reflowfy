# Reliability and run control

## Three layers of retry

| Layer | Set with | Scope |
| --- | --- | --- |
| Step retry | `RetryConfig(max_attempts, min_wait_seconds, max_wait_seconds, multiplier, retry_on, never_retry)` via `source(retry=)`, `@transformation(retry=)`, `retry_config=` on destinations | One call inside the job, immediately. Off for sources and transformations; destinations default to 3 attempts. |
| Job retry | `job_retry = JobRetryConfig(max_retries=2, backoff_seconds=30, multiplier=2, max_backoff_seconds=600, retry_on=..., never_retry=...)` | A failed job goes back to `pending` after a backoff, decided by the worker. Off by default. |
| Lease recovery | environment variables | A job whose worker disappeared is re-run after its lease expires. Always on. |

- Errors are matched along the cause chain. `never_retry` wins. `SkipJob` and `SkipRecord` are never retried.
- To make a step retryable raise the right type: `SourceError(source_type, message, original_error)` takes all three arguments (`SourceError("orders_api", "HTTP 503", exc)`), `DestinationError(message)`. Plain `RuntimeError`/`ValueError` are not retried.
- Wait before retry n is `multiplier * 2**(n-1)` seconds clamped to `[min_wait_seconds, max_wait_seconds]`, so `min_wait_seconds=0.05` alone still waits 1 s (multiplier defaults to 1). In tests set `multiplier=0.05, min_wait_seconds=0.05`.
- The default `retry_on` does not include `httpx.HTTPStatusError`, which is what `response.raise_for_status()` raises: a step that calls it on a 503 is not retried. Set `retry_on=[httpx.HTTPStatusError, httpx.TransportError]` yourself, or raise a `SourceError` or `DestinationError` from the step.
- Default never-retry: `RecordValidationError`, `StepOutputError`, `PermanentDestinationError`, `KeyError`, `TypeError`, `ValueError` (so `TemplateError`). Bad data and bugs fail the same way every time.
- A retried job runs from the start and re-sends what it had written, unless dedup is on. A retried job sees `runtime_params["retry_count"]` and `is_retry`.

```python
from reflowfy import AbstractPipeline, JobRetryConfig, RuntimeParams


class Flaky(AbstractPipeline[RuntimeParams]):
    name = "flaky"
    job_retry = JobRetryConfig(max_retries=3, backoff_seconds=10)
```

## Content deduplication

Set `enable_duplicate_records = False`. Each record about to be sent is hashed (pipeline, record identity, destination identity without credentials, per-job params) and claimed. A record another job already claimed is dropped. A job with nothing new ends `deduplicated`.

- The hash covers the record as sent, after transformations. A step that stamps `processed_at` makes every record new: set `dedup_key = "order_id"` or `staticmethod(lambda record, params: (params.get("tenant"), record["order_id"]))`.
- `dedup_key = "order_id"` reads `record["order_id"]` from the top level. Records from a built-in source are `{"data": {...}}`, so use the callable form: `staticmethod(lambda record, params: record["data"]["order_id"])`.
- A missing key field fails the job. A key that leaves a field out means changes to that field are not resent until the claim expires (24 h by default).
- Per-job params count: jobs tagged differently with `job(rows, slice="a")` never dedup against each other.
- An `api_destination` whose body carries the records needs `dedup_identity=`.

## Rate limiting

One token bucket per execution. Order of precedence: the `rate_limit` in the `/run` call, the rate stored on the execution, `define_rate_limit(params)`, the `rate_limit` attribute. Nothing set means unlimited.

`rate_limit` counts jobs, paced by the manager. `record_rate_limit` counts records: every worker of the run takes from one shared bucket right before it sends, so six workers together keep the rate. Same precedence (`/run` `record_rate_limit`, `define_record_rate_limit(params)`, the attribute; `0` means none). Both may be set.

- A record's step retries inside one send are free: only its first attempt costs a token. A job run again (`job_retry`, a lease re-run, `/retry-failed`) pays again.
- Change either rate while the run goes on: `PATCH /executions/{id}/rate-limit` with `rate_limit` and/or `record_rate_limit` (a field left out keeps its rate; `0` or `null` lifts it). It applies within about a second to every job and record sent from then on, jobs already queued for workers included; a job that started sending with no record limit at all finishes unpaced. Lifting the record limit also lets a batch `api_destination` send again. It is saved on the run, so a resume keeps it. A finished run answers 409.
- Kafka and the console send in paced slices; a per-record `api_destination` pays per request; a destination of your own takes its job's records' worth, then sends; `pipeline_destination` takes none.
- A batch `api_destination` (one request per job) fails the job under a record limit: use `per_record=True`.
- Cancelling the run stops a job waiting for tokens; it ends `cancelled` and counts as `reflowfy_jobs_processed_total{status="record_rate_stopped"}`.
- Keep jobs short enough to send within the worker's `KAFKA_MAX_POLL_INTERVAL_MS` at that rate (the worker warns `record_rate_job_too_long`).
- A job's `stats` show `record_rate_tokens`, `record_rate_sends` (paced sends: 1 for a batch, one per slice or request), `record_rate_carried` (tokens from an earlier job's leftovers on the worker) and `record_rate_wait_seconds`; `reflowfy_record_rate_wait_seconds_total{pipeline}` counts the wait.

## Controlling a run

| Action | Call | Effect |
| --- | --- | --- |
| Start | `POST /pipelines/<name>/run` (manager: `POST /run`) | Body is the parameters; optional `mode` (`local` or `distributed`), `rate_limit` and `record_rate_limit`. Returns an execution id. |
| Change rates | `PATCH /executions/{id}/rate-limit` | `rate_limit` and/or `record_rate_limit`, within about a second (see Rate limiting). |
| Pause | `POST /executions/{id}/pause` | Stops sending; jobs in flight finish. |
| Resume | `POST /executions/{id}/resume` | Starts a new dispatch loop. |
| Cancel | `POST /executions/{id}/cancel` | Unstarted jobs become `cancelled`; running jobs finish. A finished run answers 409. |
| Retry failed | `POST /executions/{id}/retry-failed?error_contains=` | Requeues failed jobs and reopens the run. |
| Force state | `PATCH /executions/{id}/state` | Only `failed` or `cancelled`, from a non-terminal state. |
| Inspect | `GET /executions/{id}/stats`, `/jobs`, `/errors` | Counts, job rows, errors. |

Job states: `pending`, `dispatched`, `running`, `completed`, `failed`, `deduplicated`, `cancelled`. A job dropped by `SkipJob` is `completed` with 0 records, counted as `skipped`.

## What keeps a run alive (no code needed)

- The dispatch loop keeps up to `MAX_IN_FLIGHT_JOBS` (1000) jobs in flight, has no batch timeout, retries database errors with backoff and warns after 10 minutes without progress.
- Only one manager drives an execution (a heartbeated lease); another takes over after `DRIVER_LEASE_SECONDS` (60).
- A run whose manager died while planning is marked `failed`; start a new run.
- A stalled worker cannot overwrite a job another worker now owns.
- On SIGTERM a worker finishes its job, commits and leaves the group.

## Lifecycle hooks

`on_execution_complete`, `on_execution_failed`, `on_execution_cancelled` get `(summary, runtime_params)`. At most once per run, in a daemon thread with a 60 s limit; an error is stored in `hook_error` and never changes the run's state.

## Credentials and access

- `secret("ENV_NAME")` for source credentials. Stored rows returned by the API hide credential-named keys and URL passwords.
- Setting `REFLOWFY_API_TOKEN` on the API and manager makes every route except `/health` and `/metrics` require `Authorization: Bearer <token>`.
