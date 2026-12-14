# Retries

> Online: https://reflowfy.dev/operations/retries

Reflowfy retries at three levels. Each one answers a different failure, and they stack: a step retry happens inside a job, a job retry re-runs a failed job later, and lease recovery re-runs a job whose worker disappeared.

| Layer | Set with | What it retries | Default |
|-------|----------|-----------------|---------|
| **Step retry** | `RetryConfig` on a source, transformation or destination | One failed call, right away, inside the job | Off for sources and transformations; destinations retry 3 attempts |
| **Job retry** | `job_retry = JobRetryConfig(...)` on the pipeline | A job that failed with an error, after a backoff | Off |
| **Lease recovery** | `JOB_MAX_ATTEMPTS` and the `JOB_*` lease variables | A job whose worker vanished (no heartbeat) | Always on |

Bad data and bugs are never retried by default: they fail the same way every time.

## Step retries: `RetryConfig`

One `RetryConfig` shape serves sources, transformations and destinations. A step retry re-runs only the failing call, immediately, without leaving the job.

```python
from reflowfy import RetryConfig

retry = RetryConfig(
    max_attempts=4,         # calls in all, the first included (1 = no retry)
    min_wait_seconds=1,
    max_wait_seconds=60,    # also caps a server's Retry-After
    multiplier=2,
    retry_on=None,          # None = the step's defaults (below)
    never_retry=None,       # None = the step's defaults; wins over retry_on
)
```

| Option | Default | Description |
|--------|---------|-------------|
| `max_attempts` | `3` | Total calls, the first one included. |
| `min_wait_seconds` | `1.0` | Shortest wait between attempts. |
| `max_wait_seconds` | `60.0` | Longest wait; also caps a `Retry-After`. |
| `multiplier` | `2.0` | The wait before retry `n` is `multiplier * 2 ** (n - 1)` seconds, clamped to the two bounds (2 s, 4 s, 8 s, ... with the defaults). |
| `retry_on` | step defaults | Exception classes that are retried (a tuple, a list or one class). |
| `never_retry` | step defaults | Exception classes never retried, even when they match `retry_on`. |

The bounds clamp the computed wait, so lowering `min_wait_seconds` alone does not shorten it: `min_wait_seconds=0.05` still waits 2 s before the first retry. In tests, lower both: `RetryConfig(max_attempts=3, multiplier=0.05, min_wait_seconds=0.05)`.

An error carrying a `retry_after` (for example an HTTP `Retry-After` on a 429 or 503 from `api_destination`) waits that long instead, up to `max_wait_seconds`.

### Where to set it

```python
from reflowfy import RetryConfig, api_destination, elastic_source, transformation

# A source: retries fetch (and reading a generator it returns).
source = elastic_source(
    url="http://es:9200",
    index="orders",
    base_query={"query": {"match_all": {}}},
    retry=RetryConfig(max_attempts=3),
)
# Any source, built-in or custom:
source = source.with_retry(RetryConfig(max_attempts=5))


# A transformation: a batch step retries on the batch it received;
# a per-record step retries only the failing record.
@transformation(per_record=True, retry=RetryConfig(max_attempts=3), on_error="skip")
async def enrich(record, runtime_params):
    ...


# A destination: retry_config= (defaults to 3 attempts).
dest = api_destination(url="https://hooks.example.com/ingest", retry_config=RetryConfig(max_attempts=5))
```

`sql_source`, `s3_source` and `id_based_api_source` take `retry=` too. A custom `BaseSource` or `BaseTransformation` subclass can set a `retry` class attribute. For a per-record step, each attempt gets the full `timeout`, and `on_error` applies only after the last attempt.

### What is retried by default

For **sources and transformations**:

- `retry_on`: `SourceError`, `DestinationError`, `TimeoutError`, `ConnectionError`, `socket.gaierror`, `httpx.TransportError`.
- `never_retry`: `RecordValidationError`, `StepOutputError`, `PermanentDestinationError`, `KeyError`, `TypeError`, `ValueError`.

For **destinations**: `DestinationError`, except `PermanentDestinationError` (an HTTP 4xx other than 408/425/429).

Errors are matched along the cause chain (`raise ... from exc`), and `never_retry` always wins. `SkipJob` and `SkipRecord` are never retried.

:::caution
`httpx.HTTPStatusError`, which `response.raise_for_status()` raises, is **not** in the default `retry_on`. A step that calls it on a 503 is not retried. Either add it yourself (`retry_on=(httpx.HTTPStatusError, httpx.TransportError)`) or raise a `SourceError` / `DestinationError` from the step.
:::

`SourceError` takes three arguments, the source's name, a message and the original error: `SourceError("orders_api", "HTTP 503", exc)`. `DestinationError` takes the destination's name and a message, then optionally the original error and a `retry_after` in seconds: `DestinationError("crm", "HTTP 503", exc)`. Plain `RuntimeError` or `ValueError` from your code is not retried.

```python
import httpx
from reflowfy import SourceError

try:
    response = client.get(url)
    response.raise_for_status()
except httpx.HTTPStatusError as exc:
    raise SourceError("orders_api", f"HTTP {exc.response.status_code}", exc) from exc
```

## Job retries: `job_retry`

Set `job_retry` on a pipeline and a job that **fails with an error** goes back to `pending` and runs again after a backoff. Without it (the default), a failed job stays failed until you call [`/retry-failed`](./executions.md#controlling-a-run).

```python
from reflowfy import AbstractPipeline, JobRetryConfig, RuntimeParams


class FlakyImport(AbstractPipeline[RuntimeParams]):
    name = "flaky_import"
    job_retry = JobRetryConfig(
        max_retries=3,
        backoff_seconds=30,
        multiplier=2,
        max_backoff_seconds=600,
    )
```

It is also accepted as an `__init__` keyword argument.

| Option | Default | Description |
|--------|---------|-------------|
| `max_retries` | `2` | Retries after the first failure (2 = up to 3 runs in all). |
| `backoff_seconds` | `30.0` | Wait before the first retry. |
| `multiplier` | `2.0` | Each further retry waits this many times longer (must be `>= 1`). |
| `max_backoff_seconds` | `600.0` | Longest wait. A `retry_after` on the error is honoured up to this cap. |
| `retry_on` | same as step defaults | Errors that are retried. |
| `never_retry` | same as step defaults | Errors never retried; wins over `retry_on`. |

How it works:

- The worker decides: when the error (or anything in its cause chain) matches `retry_on`, not `never_retry`, and retries are left, the job goes back to `pending` with a "not before" time. Otherwise it is `failed` as before.
- The execution cannot end while a retry is waiting.
- No retry is scheduled once the execution is cancelled or failed.
- A failed health check counts as a `DestinationError`, so it is retried.
- A retried job **runs from the start** and re-sends what it had already written, unless the pipeline uses [`enable_duplicate_records = False`](./deduplication.md).
- `reflowfy test` runs each job once; job retries happen only on the manager/worker path (local and distributed modes).

A retried job's hooks and steps can tell it is a retry:

```python
from reflowfy import get_logger

logger = get_logger(__name__)


def define_destination(self, records, runtime_params):
    if runtime_params.get("is_retry"):
        logger.info("retry %d of this job", runtime_params.get("retry_count", 0))
    ...
```

`retry_count` is the number of job retries used so far, and `is_retry` is `True` from the first retry on.

## Lease recovery: `JOB_MAX_ATTEMPTS`

A job whose worker **disappeared** (killed, out of memory, network partition) never reports a result. The manager notices that its heartbeat stopped after `JOB_RUNNING_LEASE_SECONDS` (default 300) and puts it back to `pending`. After `JOB_MAX_ATTEMPTS` (default 3) such claims, the job is `failed`, counted as `lease_expired`. See [Leases and heartbeats](./executions.md#leases-and-heartbeats).

`JOB_MAX_ATTEMPTS` and `job_retry.max_retries` are independent: the first caps re-runs of a job whose worker vanished, the second caps re-runs of a job that failed with an error. Each scheduled job retry resets the attempt count, so it gets the full lease budget again.

## Observability

| Signal | Step retry | Job retry |
|--------|------------|-----------|
| Log | `step_retry` (step, attempt, max attempts, error type, wait); `info`, or `debug` for per-record steps | `job_retry_scheduled` (`Job failed (X), retry 1/2 in 30s`), `job_retry_exhausted` |
| Job `stats` | `step_retries: {step: n}` (only when non-zero) | `retry_count`, `error_history` (type and short message, last 5), `retry_scheduled`, `retry_in_seconds` |
| Metric | `reflowfy_step_retries_total{pipeline, step}`; `step` is `source:<Class>`, the transformation name, or `destination:<Class>` | `reflowfy_jobs_processed_total{status="retry_scheduled"}` |
| Run stats | | `jobs_retry_scheduled` in `/executions/{id}/stats` |

A job that succeeds after retries keeps `retry_count` and `error_history` in its stats, so it does not look like a first-time success. A job is counted in `reflowfy_jobs_failed_total` only on its final failure.

## Choosing

- **A flaky remote call** (timeouts, 503s): a step retry on that source, step or destination. Cheapest: nothing is re-fetched or re-sent.
- **An outage that lasts minutes**: `job_retry` with a backoff long enough to ride it out.
- **A whole batch of failures after an incident**: `POST /executions/{id}/retry-failed`, optionally with `?error_contains=`.
- **Crashed workers**: nothing to do; lease recovery handles it.
