---
paths:
  - "reflowfy/core/retry.py"
  - "reflowfy/core/job_retry.py"
  - "reflowfy/worker/**"
  - "reflowfy/reflow_manager/job_manager.py"
---

# The three retries, and retrying by hand

## Retries

**Automatic retries (`job_retry`, opt-in).** A pipeline with `job_retry =
JobRetryConfig(max_retries=2, backoff_seconds=30, multiplier=2, max_backoff_seconds=600,
retry_on=..., never_retry=...)` (`core/job_retry.py`; also an `__init__` kwarg) has its failed jobs
retried; `None` (default) changes nothing. The manager puts `config.to_dict()` (exception classes as
import paths) in every job's `metadata["job_retry"]` and **the worker decides**
(`WorkerExecutor._finish_failed_job`): the error — or anything in its `__cause__`/`original_error`
chain — matches `retry_on` and not `never_retry` (which wins), and fewer than `max_retries` retries
were scheduled (counted in the job's previous `stats`) → the job goes back to `pending` with
`jobs.next_attempt_at = now + backoff` (exponential, capped; an error's `retry_after` is honoured up
to the cap), `attempts` reset to 0, the error kept; otherwise `failed` as before. Defaults:
`retry_on` = `SourceError`, `DestinationError`, `TimeoutError`, `ConnectionError`,
`socket.gaierror`, `httpx.TransportError`; `never_retry` = `RecordValidationError`,
`StepOutputError`, `PermanentDestinationError`, `KeyError`, `TypeError`, `ValueError` (so
`TemplateError`) — bad data and bugs fail the same way every time. A failed health check is a
`DestinationUnhealthy` (a `DestinationError`). A retry is not scheduled once the execution is
cancelled/failed (the update is guarded on the execution's state). The drive loop only fetches
pending jobs whose `next_attempt_at` has passed, and the execution cannot end while one waits (it is
still `pending`); `mark_job_dispatched(sent_after=…)` leaves a retry scheduled after the send
pending, and the worker's claim refuses a pending job whose backoff has not passed (an old message
delivered again). Content-dedup claims are released on every failure, so the retry re-claims its
records; a retried job runs from the start and re-sends what it had written unless
`enable_duplicate_records = False`. Retries live on the manager/worker path (local and distributed);
`reflowfy test` runs a job once. A retried job's hooks see `runtime_params["retry_count"]` = the
retries used and `is_retry` True (`WorkerExecutor._set_retry_params`, from what the claim returned;
the manager plans every job as a first attempt). Observability: `Job failed (X), retry 1/2 in 30s`
(`job_retry_scheduled`) / `… not retried: …` (`job_retry_exhausted`), `retry_count` +
`error_history` (type + 200-char message, last 5) and `retry_scheduled`/`retry_in_seconds` in the
job's `stats` (only for a `job_retry` pipeline; a job that succeeds after retries keeps
`retry_count`/`error_history`, so it does not look like a first-time success),
`reflowfy_jobs_processed_total{status="retry_scheduled"}` (and not `jobs_failed_total` until the
final failure), `jobs_retry_scheduled` in `/executions/{id}/stats`. Tests:
`tests/unit/test_job_retry.py`, `test_job_retry_worker.py`.

**`job_retry` vs `JOB_MAX_ATTEMPTS`.** Two different things, side by side: `JOB_MAX_ATTEMPTS` caps
how often a job whose **worker disappeared** (no heartbeat, never reported) is re-run by the lease
sweep; `job_retry.max_retries` caps how often a job that **failed with an error** is re-run. Each
scheduled retry resets `attempts`, so it gets the full lease budget again.

**Step retries (`RetryConfig`, `core/retry.py`).** The third retry, inside the job and right away:
one `RetryConfig(max_attempts=3, min_wait_seconds=1, max_wait_seconds=60, multiplier=2,
retry_on=None, never_retry=None)` for all three steps — `elastic_source(..., retry=)` (also
`sql_source`/`s3_source`/`id_based_api_source`, `source.with_retry(cfg)` on any source, or a `retry`
class attribute on a custom one), `@transformation(..., retry=)` (or a `retry` class attribute on a
`BaseTransformation` subclass, checked by `TransformationMeta`), and the destinations' existing
`retry_config=` (default stays 3 attempts; it moved off tenacity onto the shared engine,
`destinations.base.RetryConfig` re-exports it). Off by default for sources and transformations. Wait
before retry n is `multiplier * 2**(n-1)` clamped to the bounds (tenacity's `wait_exponential`); an
error's `retry_after` replaces it, clamped to the same bounds. `retry_on`/`never_retry` left `None`
mean the step's defaults: `step_defaults()` = `job_retry`'s (`SourceError`, `DestinationError`,
timeouts, connection errors; never `KeyError`/`TypeError`/`ValueError`/validation),
`destination_defaults()` = `DestinationError` minus `PermanentDestinationError`; matched along the
cause chain, `never_retry` wins, `SkipJob`/`SkipRecord` never. Where: `job_runner.fetch_records`
retries fetch *and* materialize (a generator fails while read); `transformation_runner` retries a
batch step (sync or async) on a copy of the batch it got (`retry.input_per_attempt`, per-record
steps too: a failed attempt may have changed it in place); a per-record step retries only the
failing record in `_apply_with_retries` of `RecordTransformation` / `SyncRecordTransformation` (each
attempt gets the full `timeout`; `on_error` applies after the last);
`BaseDestination.send_with_retry`; a per-record `api_destination` retries each request on its own. A
source's retry rides beside `config` in the job descriptor (`"retry": cfg.to_dict()`, exception
classes by import path; `SourceFactory.from_descriptor` rebuilds it — the worker uses it), and
`plan_slices` copies it onto slices that `split()` built without one. Exhausted, the error goes on
as before — to `job_retry` if the pipeline has one. Observability: `step_retry` log per retry (step,
attempt, max_attempts, error_type, retry_in_seconds — type, never the message; `debug` for
per-record steps, else `info`), `step_retries: {step: n}` in the job's `stats` (only when non-zero,
filled live by `count_retries(stats.step_retries)` around the job in `execute_job`: a `ContextVar`
shared by the job's tasks and threads), `reflowfy_step_retries_total{pipeline, step}` with step =
`source:<Class>`, the transformation's name, or `destination:<Class>`. Tests:
`tests/unit/test_step_retry.py`.

**Retrying failures by hand.** Without `job_retry` nothing retries a `failed` job by itself (the DLQ
is not a failure sink). `POST /executions/{id}/retry-failed[?error_contains=text][&error_type=T]`
(`error_type` as `/errors?group=error_type` groups them; empty: the jobs stored without a type)
requeues the execution's failed jobs (attempts reset, error cleared), reopens the execution and
restarts its loop; a retried job runs from scratch, so one that failed after a partial write sends
those records again unless the run used `enable_duplicate_records=false`. `GET
/executions/{id}/jobs/{job_id}` is one job's row, as the compact list has it. A paused execution
answers 409; a running one just picks the requeued jobs up. The route requeues and reopens (CAS from
terminal) in one commit, starting a loop only when the reopen won.
