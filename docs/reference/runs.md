# Runs: retries, control, states, end-of-run hooks

## Three layers of retry

| Layer | Configured with | Scope | Default |
| --- | --- | --- | --- |
| Step retry | `RetryConfig(max_attempts, min_wait_seconds, max_wait_seconds, multiplier, retry_on, never_retry)` | One call inside the job, right away. On `elastic_source(retry=)` (and the other sources), `source.with_retry(cfg)`, `@transformation(retry=)`, and destinations' `retry_config=`. | Off for sources and transformations; destinations default to 3 attempts. |
| Job retry | `job_retry = JobRetryConfig(max_retries, backoff_seconds, multiplier, max_backoff_seconds, retry_on, never_retry)` | A whole failed job goes back to `pending` after a backoff. Decided by the worker. | Off. |
| Lease recovery | `JOB_RUNNING_LEASE_SECONDS`, `JOB_DISPATCH_LEASE_SECONDS`, `JOB_MAX_ATTEMPTS` | A job whose worker disappeared. | Always on. |

- Error matching follows the cause chain. `never_retry` always wins. `SkipJob` and `SkipRecord` are never retried.
- Default never-retry set: `RecordValidationError`, `StepOutputError`, `PermanentDestinationError`, `KeyError`, `TypeError`, `ValueError` (so `TemplateError`).
- A retried job sees `runtime_params["retry_count"]` and `is_retry`. A retry re-sends what the first run had written unless dedup is on.

## Run control

| Action | Endpoint | Effect |
| --- | --- | --- |
| Start | `POST /run` (or `/pipelines/<name>/run`) | Body is the parameters; optional `mode` (`local` or `distributed`) and `rate_limit`. Returns an execution id. |
| Pause | `POST /executions/{id}/pause` | Stops sending; in-flight jobs finish. |
| Resume | `POST /executions/{id}/resume` | Starts a new dispatch loop. |
| Cancel | `POST /executions/{id}/cancel` | Marks unstarted jobs `cancelled`; running jobs finish. A finished run answers 409. |
| Retry failed | `POST /executions/{id}/retry-failed?error_contains=` | Requeues failed jobs, reopens the run, restarts its loop. `idle_periods` of the run says when it lay ended before each retry, how it had ended (state, jobs completed and failed), and what ran again (failed jobs, failed records, error type; more retried while the retry runs is added to it); that time is no part of its duration in lists and the console. |
| Retry failed records | `POST /executions/{id}/retry-failed-records` | Runs only the records set aside again, in new jobs of the same run, 1000 a call. 409 while paused or planned, or when all that wait failed again in a retry that has not sent anything yet (a run that ended before that retry did opens again, so that it can finish). When the run ends before a retry sent any, its records wait again. The contents of those that went well are deleted as the run ends. |
| Force state | `PATCH /executions/{id}/state` | Only `failed` or `cancelled`, from a non-terminal state. Everything else answers 422. |

## What keeps a run alive

- **Dispatch loop:** keeps up to `MAX_IN_FLIGHT_JOBS` (default 1000) jobs in flight, no batch timeout, retries database errors with backoff, warns every 10 minutes without progress.
- **Driver lease:** one loop per execution, heartbeated; another manager takes over after `DRIVER_LEASE_SECONDS` (60).
- **Planning crash recovery:** a run whose manager died mid-plan is marked `failed` with a clear message; plans cannot be continued.
- **Worker claim fencing:** a claim token guards every worker write, so a stalled worker cannot overwrite a job another worker now owns (`job_claim_lost`, status `superseded`).
- **Graceful drain:** on SIGTERM a worker finishes the job in hand, commits, and leaves the group.
- **Compare-and-set transitions:** execution state changes cannot overwrite each other.
- **Pause during planning:** planning finishes, nothing dispatches until resume.

## Records set aside

With `@transformation(per_record=True, on_error="keep")` a job sends its good records, completes, and stores the ones the step failed on as they were fetched. The run counts them (`records_failed`) and lists them at `GET /executions/{id}/failed-records`, without their contents. Running them again runs every step. The job fails instead when all its records failed, more than 100 did, they take over 1 MiB, the run holds 10,000 or 100 MiB of them, those of all runs take `FAILED_RECORDS_MAX_MB` (1024), one is not JSON, `define_transformations` did not list the step from the start, or an earlier batch step made new records, or changed them or `runtime_params`.

## Job states

`pending`, `dispatched`, `running`, `completed`, `failed`, `deduplicated`, `cancelled`. A job dropped by `SkipJob` is `completed` with 0 records, counted as `skipped`.

## Lifecycle hooks

`on_execution_complete`, `on_execution_failed`, `on_execution_cancelled` receive an `ExecutionSummary` (job counts for completed, failed, deduplicated, cancelled and skipped; records in, out, skipped, deduplicated and failed; retries; duration; error message; up to five failed jobs' errors; `parent_execution_id`) and the run's params with defaults.

- At most once per execution; a sweeper recovers hooks a dead manager never fired.
- Run in a daemon thread with a `HOOK_TIMEOUT_SECONDS` (60) limit. A hook exception or timeout is stored in `hook_error` and never changes the execution state.
- `reflowfy test` never fires them.
