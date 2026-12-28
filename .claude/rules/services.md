---
paths:
  - "reflowfy/reflow_manager/**"
  - "reflowfy/worker/**"
  - "reflowfy/store/**"
---

# The manager, the workers and what they share

- **`reflowfy/reflow_manager/`** — the orchestrator. `manager.py` (`ReflowManager`) is a slim
  coordinator composing `execution.py` (execution records), `job_manager.py` (job + checkpoint
  tracking), `rate_limiter.py` (token bucket), `dispatcher.py`/`local_dispatcher.py` (Kafka vs
  in-process), and `PipelineRunner`, one class per concern stacked by inheritance:
  `pipeline_runner.py` (Phase 1: runs the source, builds and saves jobs; `build_job_payload`,
  `_PlanLease`) on `recovery.py` (`resume_execution`, `_recover_plan`) on `drive_loop.py` (Phase 2:
  the dispatch loop, its lease and every tunable — `MAX_IN_FLIGHT_JOBS`, `DRIVER_LEASE_SECONDS`, … —
  read as `drive_loop.X` so one patch reaches all three). `resolve_rate_limit` lives in
  `rate_limiter.py`. `app.py` is the FastAPI service exposing `/run`, plus routers for DLQ, stats,
  and schedules. `start.py` is the one way an execution starts (`check_runnable`, then
  `drive_execution` in the background, which marks a crashed run `failed`), on a daemon thread of
  the run's own (`on_thread_of_its_own`; `/resume`, `/retry-failed` and startup recovery too) —
  never a request's `BackgroundTask` or the loop's default executor, which uvicorn's graceful
  shutdown and the interpreter's exit wait for: a SIGTERM waited for every run in flight. Stopping,
  the manager hands its runs over (`start.stop_runs` from `_shutdown`, up to
  `RUN_STOP_TIMEOUT_SECONDS`, 20, in a thread; logs `runs_handed_over` / `runs_still_going`; the
  charts give the manager `terminationGracePeriodSeconds: 120` and the scaffolded compose
  `stop_grace_period: 2m` for it and the hooks' wait; a loop standing by for another manager's lease
  or backing off a database/Kafka outage waits on the stop itself,
  `drive_loop._wait_unless_stopping`, and a handed-over run's `_drive_execution` returns None, no
  counts): `drive_loop.STOPPING` stops every loop as a pause does (`dispatch_handed_over`), the job
  in hand finishes and the execution stays `running` with its lease released, for the next manager.
  `supervisor.py` (distributed mode, every 30 s) takes over a planned run whose dispatch lease went
  stale (`executions.distributed_plan`), on a thread of `on_thread_of_its_own` like any run, and is
  stopped before the hand-over (logs `dispatch_recovered`,
  `reflowfy_dispatch_recoveries_total{result}`; `docs/postgres-resilience.md`) (left to the
  interpreter's exit, a loop kept going and its next local job failed with "cannot schedule new
  futures after shutdown"): `/run`, `lifecycle.run_pipeline`, the cron scheduler and the DLQ all use
  it. The two schedulers use `stage_execution` (check, then add the execution row to the poll's own
  transaction, uncommitted) and, after the poll commits, `start_in_background`: the execution and
  the DLQ job marked `completed` / the schedule's advanced `next_run_at` are one commit, so a crash
  or failed commit can no longer start a run while the row still looks due (a second run next poll).
  A row saved but never started is a `pending` execution with no plan, which startup recovery fails.
  The schema is the SQLAlchemy models plus the column migrations in `database.py`; an index for a
  table that already holds data goes in `database.INDEXES` (one of `Job` declared in `models.py`
  too: `test_db_hardening.py` compares them), built after the migrations on a thread of its own
  (`start_index_builder`; the manager serves meanwhile) by `_create_missing_indexes`: `CREATE INDEX
  CONCURRENTLY` on autocommit connections (a plain `CREATE INDEX` blocks every write to the table
  while it builds), with no lock timeout (it waits for every older transaction, and blocks only DDL
  meanwhile), one process at a time under a session advisory lock (`INDEX_BUILD_LOCK`, waited for
  with `pg_try_advisory_lock` every 5 s, idle between tries: a session blocked in `pg_advisory_lock`
  holds a snapshot that the holder's concurrent build waits for, a deadlock Postgres cannot see),
  only when missing or INVALID (a build that died, dropped first); a failed build logs
  `index_build_skipped` and waits for a later start (`index_built` with `rebuilt`,
  `duration_seconds`).

- **`reflowfy/store/`** — persistence shared by the manager, the worker and content dedup:
  `models.py`, `db_settings.py` (`database_url()`, keepalive settings), `states.py`
  (`JobState`/`ExecutionState`/`DLQStatus`/`ScheduleEnabled` string constants with their groups —
  write a state through them, never as a literal; `ExecutionState.FROM` — the states each execution
  state may be entered from — and `jobs_dispatched(counts)`) and `leases.py` (`JobLeases`: the
  worker heartbeat and the manager's job leases, read together; both services log
  `job_lease_too_short` at startup when the running lease is under 3 heartbeats).

- **One clock, retention.** Times compared with the database's are written by it: `utc_now()`, and
  `utc_in(seconds)` for leases and `next_attempt_at` (a worker running ahead delayed every retry). A
  requeued job gets `next_attempt_at = now`, never NULL, or the mark of its old send takes it for
  sent. Every `completed_at` (jobs: the worker's outcome, cancel, the lease sweep,
  `fail_unsendable`; executions: any terminal transition, and `started_at`) and
  `pipeline_starts.updated_at` (default/onupdate, index `idx_pipeline_starts_updated_at`) and
  `error_history[].at` (from the job's claim, `JobStats.earlier`; none for a job that was not
  claimed) are written as `store/db_clock.utc_now()` — the database's `timezone('UTC',
  statement_timestamp())` — never a process's clock, so a worker running behind cannot stamp its
  jobs out of order. Write any new history timestamp the same way, and compare against
  `database_now(db)`, not `datetime.now()` (the console's per-minute and hourly buckets in
  `job_history.py` and the `/stats` `since` bound, the retention sweep, and `/system/health` judging
  the workers' `worker_processes` beats, which `worker/presence.py` stamps with `utc_now()`, do).
  The retention sweep (`content_dedup_scheduler.purge_expired_executions`; at most 100 executions
  and 10 000 jobs per commit, their execution rows locked `SKIP LOCKED`) keeps a run with a failed
  job `FAILED_EXECUTION_RETENTION_HOURS` (168, never less than `EXECUTION_RETENTION_HOURS`; 0 =
  forever) so `/retry-failed` still has its jobs, and deletes a purged run's `pipeline_starts` rows;
  a run whose child request is still `pending` waits until the poller settles it (purged with its
  parent, the row would never be named again; logged `executions_kept_for_child_runs`). Log
  `executions_purged` (`failed_executions_purged`, `pipeline_starts_purged`).

- **`reflowfy/worker/`** — `consumer.py` (`KafkaJobConsumer`) pulls jobs off Kafka; `executor.py`
  (`WorkerExecutor`) runs a job end to end on top of `job_store.py` (`JobStore`: the claim,
  heartbeat, outcome and retry writes, all fenced by the claim token; the content-dedup claims are
  `record_claims.py`, `RecordClaims`) and records `job_stats.py` (`JobStats`). `presence.py`
  (`WorkerPresence`, a task on the consumer's loop) writes the process's own `worker_processes` row
  (`store/models.py` `WorkerProcess`): registered after connecting (rows not beaten for 24 h
  deleted), then every `WORKER_HEARTBEAT_SECONDS` (10) its partitions, job in hand and its
  deliveries by outcome (`job_outcomes`, the `reflowfy_jobs_processed_total` labels, told by
  `WorkerExecutor.on_outcome`), `stopped_at` once drained; a failed write logs
  `worker_heartbeat_failed` once per outage and never stops the worker. The manager's `GET
  /system/health` (`reflow_manager/system_health.py`, forwarded by the API) reads them: manager,
  postgres (connections of `max_connections`), kafka in distributed mode (the workers' group lag per
  partition, `core/kafka_lag.py` — the one lag implementation, which the Kafka destination's lag
  check sums), workers (online / stale after three missed beats of the worker's own interval /
  stopped; degraded while a partition is held by no online worker), each `ok`/`degraded`/`down`, the
  worst on top; a probe that raises logs `system_health_probe_failed`. The console's System page
  reads it. Unit tests stub the presence writes (`tests/unit/conftest.py`;
  `@pytest.mark.real_presence` opts out).

## Worker job message (v2 schema)

The manager dispatches a JSON message per planned slice on Kafka topic `reflow.jobs` (or in-process
via `LocalDispatcher`). It carries `schema_version` (currently `2`), `execution_id`, `job_id`,
`pipeline_name`, a self-contained `source: {type, config}` descriptor (the narrowed slice from
`BaseSource.split()`, reconstructible via `SourceFactory.create`), and `metadata` (execution
context: runtime params, batch/retry info) — **no records, transformations, or destination travel on
the wire**. The worker rebuilds the source from the descriptor, calls `source.fetch()` to pull just
that slice, then resolves transformations and the destination dynamically by looking up
`pipeline_name` in the (auto-discovered) `pipeline_registry` and calling
`pipeline.define_transformations`/`define_destination` against the real fetched records.
`KafkaJobConsumer` rejects messages of any other `schema_version`, except 3.

**A job too large for Kafka travels by reference** (`store/job_reference.py`). When the producer
(`max_request_size`, 1 MiB) or the broker (the topic's `max.message.bytes`) refuses a message for
its size, `KafkaDispatcher._send` sends it again as `schema_version` 3: everything but `source`,
`job_params` and `metadata.runtime_params`, so what is added at send time (`total_batches`,
`record_budget`) still travels. The consumer reads the rest from `jobs.job_payload`
(`JobStore.load_payload`, which waits out a database outage like the claim) and goes on as with any
message. Only a refused reference fails the job (`job_unsendable`), and only while no worker has started it
and it is not cancelled (`fail_unsendable`).

**Upgrade the workers before the manager**: a worker from before logs `message_bad_schema` and skips
a version 3 message without claiming its job, which is sent again after `JOB_DISPATCH_LEASE_SECONDS`
(3600). Logs `job_payload_by_reference` (info for a run's first such job, then debug;
`message_bytes`), `payload_load_ms` on `job_received`, `job_payload_missing` (no row: skipped,
counted as `invalid`). Map: `docs/features/breaking-points.toml`; tests
`tests/unit/test_large_job_messages.py`.

Full design: `docs/superpowers/specs/2026-06-24-worker-side-sourcing-design.md`.

## Execution modes

`EXECUTION_MODE` env var selects `local` (in-process via `LocalDispatcher`, used by the default
docker-compose) or `distributed` (Kafka via `KafkaDispatcher`). Same pipeline code runs in both.

## Lifecycle hooks

Optional pipeline methods `on_execution_complete(summary, params)`, `on_execution_failed(...)`,
`on_execution_cancelled(...)`, called **once per execution end** on the manager (never by `reflowfy
test`). `summary` is an `ExecutionSummary` (`core/execution_summary.py`): job counts
(completed/failed/deduplicated/cancelled/skipped), records in/out/skipped/deduplicated, retries,
duration, the execution's `error_message`, up to five failed jobs' errors, `parent_execution_id`.
`params` are the execution's runtime params with defaults applied (a PushPipeline's `records`
included: an execution of a pipeline that defines a hook keeps them in `pushed_records` for it).

- **Where.** `ExecutionManager.end_execution` is the one place every terminal transition goes
  through (drive-loop completion/failure, `/cancel`, `PATCH …/state`, planning-crash recovery, a run
  that raised, a pipeline gone on resume); it calls the registered terminal listeners after the
  commit. The service installs `lifecycle.on_terminal` at startup (`lifecycle.install()`); nothing
  else registers it, so unit tests and the CLI fire nothing (`tests/unit/conftest.py` uninstalls
  after each test). Cancel passes `notify=False` and notifies after cancelling the jobs, so the
  summary counts them.
- **At most once.** `on_terminal` starts a thread (`run_terminal_work`: drop the rate bucket, then
  `fire_execution_hooks`), which claims with `UPDATE executions SET hooks_fired_at = now WHERE
  execution_id = :id AND hooks_fired_at IS NULL AND state IN (terminal)` — of any number of callers
  (two pods, a cancel racing the loop's end) one gets the row, and never while the execution is
  open. It is at most once rather than exactly once: the claim is taken before the hook runs.
  `hooks_finished_at` is set when the hook returns (or there was none). `lifecycle.HookSweeper`
  (every `HOOK_SWEEP_INTERVAL_SECONDS`, 300; started with the manager) covers a manager that died:
  an ended execution never claimed (older than 60 s, within `HOOK_SWEEP_WINDOW_HOURS`, 24) is fired
  then (`hook_recovered`), and one claimed but not finished after `HOOK_TIMEOUT_SECONDS` + 60 s gets
  `hook_error` "…stopped while this hook was running; it was not run again" (`hook_lost`) — not
  re-run, since it may have done its work (a chained run must not start twice). The migration that
  adds `hooks_finished_at` backfills it from `hooks_fired_at`, so older rows are not reported.
  `/retry-failed` (`reopen_execution`) clears `hooks_fired_at`/`hooks_finished_at`/`hook_error`, so
  the retried run's end fires them again.
- **Isolation.** The hook runs in its own daemon thread, waited on for `HOOK_TIMEOUT_SECONDS` (60);
  an exception (even `SystemExit`) or a timeout is logged (`hook_failed`) and stored in
  `executions.hook_error` and **never changes the execution state**. No DB transaction is held while
  it runs. Shutdown waits for hooks in flight (`wait_for_hooks`).
- **Chaining.** `run_pipeline(name, …)` (`from reflowfy import run_pipeline`, loaded lazily; it
  lives in `lifecycle.py`): `lifecycle.run_pipeline(name, params, parent_execution_id=None,
  rate_limit=None, execution_id=None, mode=None)` validates like `/run`, creates the execution and
  plans/dispatches it in its own thread, returning the id at once. Called from a hook it uses the
  hook's database and records the hook's execution as `parent_execution_id`
  (`current_execution_id()`).
- **Observability.** `hook_fired` / `hook_failed` / `execution_chained` log events; `hooks:
  {fired_at, finished_at, error}` and `parent_execution_id` in `/executions/{id}/stats`;
  `hooks_fired_at`/`hooks_finished_at`/`hook_error`/`parent_execution_id` in the execution's
  `to_dict`. No new metric (a hook outcome per execution is not a rate). Tests:
  `tests/unit/test_lifecycle_hooks.py`.
