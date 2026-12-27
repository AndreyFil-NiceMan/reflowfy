---
paths:
  - "reflowfy/reflow_manager/*dispatcher.py"
  - "reflowfy/reflow_manager/drive_loop.py"
  - "reflowfy/reflow_manager/execution.py"
  - "reflowfy/reflow_manager/job_manager.py"
  - "reflowfy/reflow_manager/lease_keeper.py"
  - "reflowfy/reflow_manager/manager.py"
  - "reflowfy/reflow_manager/pipeline_runner.py"
  - "reflowfy/reflow_manager/recovery.py"
  - "reflowfy/reflow_manager/start.py"
  - "reflowfy/reflow_manager/supervisor.py"
  - "reflowfy/worker/**"
  - "reflowfy/store/**"
---

# Dispatch, claims, leases, redelivery, stopping a run

## Dispatch loop, leases and redelivery

Phase 1 (planning): jobs are streamed into Postgres in groups of `CHECKPOINT_BATCH_SIZE`, written
earlier once their payloads reach `PLAN_FLUSH_BYTES` (4 MiB; one INSERT costs Postgres about three
times its size in memory, so 1000 jobs carrying 200 records of 2 KB took 1.2 GB on one connection:
`docs/perf/postgres-memory.md`; `plan_bytes` in the `plan_complete` log), each tagged with a
`batch_number` that `/executions/{id}/stats` reports as "checkpoints" (a deduplicated job counts as
done).

**Batches no longer gate dispatch.** Phase 2 (`PipelineRunner._drive_execution`) is one continuous
loop per execution:

- keeps up to `MAX_IN_FLIGHT_JOBS` (env, default 1000) jobs `dispatched`/`running`, topping the
  window up as jobs finish; per job: rate-limit token → send; the jobs sent are marked `dispatched`
  in groups (`mark_jobs_dispatched`, one commit each: after `DISPATCH_MARK_JOBS` = 100 sends, at the
  first send after `DISPATCH_MARK_SECONDS` = 1 s, and always before the send call returns — even
  when it raised), so only what was sent is marked and a send that fails mid-chunk leaves the rest
  `pending` to retry (it used to strand them as `dispatched`). A job sent but not yet marked stays
  `pending` until the next mark (with a low rate limit, until the next send or the end of the call);
  a manager dying then re-sends it, which the worker's claim makes harmless. It was one commit per
  job (three round trips), most of the manager's statements on a large run. Each message gets
  `metadata.total_batches` at send time (`_with_total_batches`; the count is read once per
  execution, `JobManager.count_batches`): it used to be written into every saved job after planning
  (`jsonb_set` over the whole plan, a second write of every pushed record);
- checks the execution state about once a second: `paused` stops sending (in-flight jobs finish),
  and `POST /executions/{id}/resume` starts a new loop. One loop per execution, by a lease on the
  execution row (`executions.driver_id` / `driver_heartbeat_at`): the owner heartbeats about once a
  second, others stand by and take over once it is older than `DRIVER_LEASE_SECONDS` (default 60) —
  the drive loop claims only while the execution is `running` (conditions given to `claim_driver`;
  a loop standing by used to take a cancelled run's stale lease and only then see the cancel) — and
  a loop that finds itself replaced stops. At startup a manager frees leases left by an earlier
  process on its own hostname (a container restart), so recovery is immediate there; a replacement
  pod with a new name waits out the lease. Not a Postgres advisory lock: a force-killed pod's
  session lock lingers on its zombie connection until TCP keepalive (hours) and blocked every
  resume;
- has **no batch timeout**: slow or stopped workers never fail the execution; it warns every 10 min
  with no progress instead;
- retries database errors with backoff (5 s doubling to 60 s) instead of exiting — the job rows are
  the state, so a Postgres restart just pauses dispatch. What counts as one is `TRANSIENT_DB_ERRORS`
  (`store/db_errors.py`: `DBAPIError`, a full pool's `TimeoutError`, `PendingRollbackError`), shared
  by every place that decides it; an error in the middle of sending rolls the session back and
  leaves the sent jobs `pending` (`sent_jobs_unmarked`; the worker's claim makes the second message
  harmless);
- runs in one event loop, so the Kafka producer is created once per execution;
- waits between passes by `_drain_wait` while jobs are in flight: half the time the window lasts at
  the pace jobs finish, from 0.1 s (and never under ten times what the pass took) to
  `CHECKPOINT_POLL_INTERVAL` (2 s). A flat 2 s ended a 0.1 s run after 2 s and left a pool of over
  500 jobs/s idle. A run with a record rate, or with nothing in flight (local mode, retries not
  due), keeps the 2 s and its own waits.

**The execution row is read for its state, not its params.** `executions.runtime_params` is a
deferred column (`store/models.py`), and the planner and drive loop check the state about once a
second. They used to load the row for it (`get_execution`), when it held a PushPipeline's whole
pushed list (40 MB for 200k records), so Postgres served and the manager JSON-decoded the whole push
each time (dozens of times per run; at 200k records the planner and loop spent most of their time on
it). Now `ExecutionManager.get_state` reads one column, `store_job_counts`/`set_total_jobs` are
single UPDATEs, and `runtime_params` loads only where it is read (recovery, lifecycle hooks, the
routes).

**A push run's records are not stored on the execution** (`execution.split_pushed_records`, in
`create_execution`): the jobs carry them and the planner gets them in memory from whoever started
the run. The row keeps `records_count`, which every route shows as `runtime_params.records =
{"count": n}` (`Execution.public_params`), and the list itself in the deferred `pushed_records`
column only when the pipeline defines an end-of-run hook (`pipeline.has_end_hook()`), whose
`params["records"]` it fills. Rows from before keep their records in `runtime_params` and are shown
as stored. A resumed run uses the rate its plan persisted, None = unlimited, without calling
`define_rate_limit` again (only a run planned before the rate was persisted, neither `mode` nor
`records_count` set, resolves it again), and keeps the mode it was planned for (`executions.mode`,
not the manager's). A resume that raises ends the run `failed`, unless another loop holds its lease
(`start.fail_unless_driven`) or the database failed (left for the next recovery). In local mode the
jobs of a dead loop are requeued by the loop that now holds the lease, never by `/resume` (the job
in hand ran twice), and the lease is renewed while a local job runs (`lease_keeper.LeaseKeeper`).
Planning CPU: `literal_secret_fields` skips the redact-and-compare for a field with no
credential-named key and no `://` string below it (it ran over every record of every job), and
`encode_secret_refs`/`to_json_safe` pass plain scalars without a call each.
`scripts/bench_large_push.py` measures a run against a real Postgres (statements, `runtime_params`
loads, TOAST MB read, WAL); results in `docs/perf/large-push-run.md`. Tests:
`tests/unit/test_large_run_db_load.py`; E2E `tests/e2e/test_large_push.py`; distributed
`test_push_pipelines.py::TestPlanning::test_a_large_push_arrives_once_and_every_job_knows_the_batch_count`.

**A source with no data (`executions.no_data`).** A plan with no jobs (ES count 0, a SQL query with
no rows (with or without `id_column`), no S3 key, `define_jobs` yielding nothing or only `job([])`)
no longer starts a dispatch loop: after `plan_complete` the planner calls `_finish_empty_plan`, one
CAS `UPDATE` to `completed` with `no_data = true` (a cancel that landed first wins; a run paused
before planning stays `paused` and its `/resume` loop finishes it the same way). If that write hits
a database error (`empty_plan_settle_deferred`) the planner falls through to the drive loop, which
retries database errors and settles 0 jobs as `no_data` too. `no_data` is written on every terminal
transition and cleared by `reopen_execution`, so after `/retry-failed` it describes the latest end.
The drive loop's `_finalize_execution_state` also sets `no_data` when the run completes and no job
fetched a record (`JobManager.any_records_fetched`: one EXISTS on `stats.records_input`; a job with
no stats, or dropped by `SkipJob` — `skip_reason` stored — counts as having data; an error there
settles it as an ordinary success, `no_data_check_error`). Before, an empty run ended `completed`
and looked exactly like a success. Observability: `execution_no_data` (no jobs) /
`execution_no_records` (empty jobs) info logs, `execution_finished` with `no_data`,
`reflowfy_executions_no_data_total{pipeline, reason="no_jobs"|"no_records"}` (a new counter: no
existing one records execution outcomes), `no_data` in `/executions/{id}/stats`, the API's
`/executions/{id}/status`, `Execution.to_dict` and `ExecutionSummary` (so `on_execution_complete`
can branch). `reflowfy test` prints `⚠️ Source returned no data…` instead of `Test complete`, logs
`preview_no_data` and adds `no_data` to `--json`. Map: `docs/features/no-data-execution.toml`; tests
`tests/unit/test_pipeline_runner_drive.py` (empty plan, races, finalize), E2E
`tests/e2e/test_no_data.py` (`e2e_no_data`), distributed `tests/e2e_distributed/test_no_data.py`
(`dist_no_data`).

**Planning crashes.** Phase 1 holds a heartbeated lease on the execution (a thread refreshes
`driver_heartbeat_at` every 10 s while planning blocks, e.g. enumerating 2M ES docs) and sets
`executions.plan_complete` only after the last job is saved. A manager killed mid-plan leaves
`plan_complete = false`, which used to look like "no unfinished jobs" and ended `completed` having
processed nothing (or dispatched a fragment of the plan). Recovery (`PipelineRunner._recover_plan`,
also for `pending` executions) waits while the planning lease is fresh — a rollout's old pod may
still be planning — and once the lease is gone and the execution is older than
`DRIVER_LEASE_SECONDS` it marks the execution `failed` with "The manager stopped while planning this
execution… run it again". A plan cannot be continued (the source's position is not saved), so the
fix is a new run. `plan_complete` is `NOT NULL DEFAULT FALSE`. The supervisor (`supervisor.py`,
every 30 s, in both modes) does the same without a restart for a run whose planning lease is stale
in two sweeps in a row (`plan_abandoned`); a `pending` run that no planner has claimed is left to
startup recovery. Planning holds no pooled connection while the source or a pipeline hook runs
(`_release_connection` before each step of the plan): idle transactions of slow plans used up the
pool.

**A run that raises.** `start.fail_run` writes `failed`, retrying database errors until it is saved
(`execution_mark_failed_retry`), and settles the jobs first: those of a finished plan that no worker
started become `failed` with the run's error (`jobs_failed_with_run`), so `/retry-failed` runs
exactly them; those of an unfinished plan are `cancelled`.

**Dead database sessions.** Every Reflowfy connection asks the server to probe it with TCP
keepalives (`store/db_settings.py`: idle 30 s, 10 s × 3 probes, so a killed process's session is
dropped in about a minute instead of the two-hour default). Without it a force-killed manager's
`idle in transaction` session kept its locks, and the replacement's startup `ALTER TABLE … ADD
COLUMN IF NOT EXISTS` queued behind it and never finished. Migrations now skip columns that exist
(no lock taken) and give up after `lock_timeout` 5 s on the rest. `DB_SESSION_KEEPALIVES=false`
turns the settings off (PgBouncer rejects startup options).

**One DATABASE_URL, two drivers**: the options after its `?` have libpq's names, which psycopg2
takes and asyncpg refuses as arguments, so an asyncpg engine is always made from
`async_engine_settings(url)` (`sslmode`… go to asyncpg as a DSN, `connect_timeout` as `timeout`,
`sslrootcert=system` as an SSL context, asyncpg's own names as they are, what it has no match for is
left out and logged once, `database_options_ignored`); the e2e stacks' own addresses carry such
options.

Job states: `pending → dispatched → running → completed | failed | deduplicated` (or `running →
pending` again when `job_retry` schedules a retry, see below). The **worker claims** a job before
running it (`WorkerExecutor._claim_job`: `pending|dispatched → running`, `attempts + 1`). Any other
delivery of that job — Kafka redelivery after a rebalance/scale-down/crash, or a lease re-send —
sees it `running`/finished and is skipped, committed, logged and counted as
`reflowfy_jobs_processed_total{status="redelivered"}`. A job with no row runs anyway. While
PostgreSQL is unreachable the claim, and later the outcome's write, wait for it
(`JobStore._retry_db_operation`, log `worker_db_wait`): the job used to run unclaimed, its outcome
was refused and it was sent again an hour later. A worker asked to stop waits at most 10 s more; a
job it could not claim is not run and its message not committed (`ClaimAbandoned`, log
`job_claim_abandoned`). Any other database error at the claim still fails open.

**What decides on a run and its jobs together locks the execution row first**
(`JobManager.lock_execution`): `/retry-failed` (`ReflowManager.retry_failed`: requeue and reopen,
one commit) and the loop's settling of the run. `cancel_unstarted_jobs(only_if_ended=True)` takes no
lock (see "Stopping an execution"): each of its statements stops once the run is open again. A value
PostgreSQL refuses (`PERMANENT_DB_ERRORS`, a `DataError`) is never waited out: it ends the run, or
is a 422 at `/run`. A dedup claim is released only by the delivery that still holds the job
(`release_record_hashes(claim_token=)`). Map: `docs/features/service-faults.toml`.

**Text Postgres refuses.** A NUL or a lone surrogate in a job's `stats` or an error message made the
row unwritable, or unreadable by every later `->`. `stats` go through `store/storable.py`
`storable`, error columns are `StorableText` (a NUL is dropped, a lone surrogate becomes `?`); write
any new column of user text the same way.

**The claim fences the worker's writes.** It also writes a fresh token to `jobs.claimed_by` (kept on
`JobStats.claim_token`), and the heartbeat, the final outcome and a `job_retry` write all require
`state = 'running' AND claimed_by = <token>` (`WorkerExecutor._owned`); right before the send the
worker checks it still owns the job (`_still_owns`, fails open). They used to match `job_id` alone,
so a worker that stalled past its lease (GC pause, partition) overwrote a job that the sweep had
requeued and another worker claimed, failed out of attempts, or that was cancelled after the requeue
— and its heartbeat kept the new owner's lease alive. A delivery that lost its job sends nothing
more, writes nothing, logs `job_claim_lost` and counts as
`reflowfy_jobs_processed_total{status="superseded"}` (not `jobs_failed_total`); its stats are not
stored (the row is the owner's). Dedup claims are not released then: they are keyed by `job_id`,
which the owner shares. Tests: `tests/unit/test_state_transitions.py`.

**Execution transitions are compare-and-set.** `ExecutionManager.update_execution_state` writes
`UPDATE … WHERE state IN ExecutionState.FROM[to]` and returns None (log
`execution_transition_refused`, no terminal listener) when it loses; nothing leaves a terminal state
except `reopen_execution` (terminal → `running`, also CAS). The planner moves `pending → running`
only (`from_states=`), and the drive loop settles the execution only while no job is
pending/dispatched/running (`unless_jobs_unfinished`). These used to read, then write
unconditionally: a `/cancel` that landed while the execution was still `pending` was overwritten by
the planner and the run went ahead in full (with the cancel hook already fired), a pause racing the
end turned `completed` into `paused`, the loop's final state could overwrite a cancel, and
`/retry-failed` racing the loop's end left it `running` with no loop. Map of every state machine and
what is still open: `docs/state-machines.md`.

**Pipeline code cannot take the worker with it.** Run it through `core/async_utils` (`call_hook`,
`run_in_thread`, `await_user_code`), never `asyncio.to_thread`: a `StopIteration` leaving a thread
is never delivered on Python 3.11/3.12 (the job hung for ever), and `sys.exit()` or a
`CancelledError` of the code's own ended the worker, then the next one to take the job. Each becomes
a `UserCodeError` (a `RuntimeError`), an ordinary failure counted under the original's type;
`WorkerExecutor._run_job` runs the job in a task of its own, so only a cancel of the worker's task
is a stop, and the second SIGTERM raises `ForcedExit`. `storable` (`store/storable.py`) takes NUL
characters and lone surrogates out of errors and stats (PostgreSQL refused the write of the failure
itself). Dedup hashing and the parked plan's JSON run in threads, item by item (`encode_json`; the
engine reads a JSON column over 4 MB as text for `decode_json`).

**`JOB_TIMEOUT_SECONDS`** (worker; 0 = off, the default; chart `worker.jobTimeoutSeconds`;
`worker/job_timeout.py`). A job past it is cancelled and fails with `JobTimeoutError` (a
`TimeoutError`: `job_retry` decides as usual), its message committed. Waiting for record-rate tokens
or for PostgreSQL does not count (`not_counted`). An `async` step ends there and the worker goes on;
a thread cannot be stopped, so if one (the loop's, or a `fetch_async` one) is still busy 5 s later
the process leaves the group and exits 1, to be restarted. Logs `job_timed_out` (with the lines the
threads are at) and `worker_stuck_exit`. Off, a fetch that never returns still holds its worker for
ever. Map: `docs/features/breaking-points.toml`.

On SIGTERM the worker **drains**: it stops taking messages, lets the job in progress finish and
commit, then leaves the consumer group (`KafkaJobConsumer.request_stop`, which wakes a loop that
waits out a connection backoff; a second signal exits at once). A job longer than the pod's
`terminationGracePeriodSeconds` (120 s in the chart) is still killed mid-way and re-run once its
heartbeat lease expires, re-sending what it had already written.

**Leases** (swept by the drive loop every `JOB_LEASE_SWEEP_SECONDS`, default 60): a worker refreshes
a running job's `updated_at` every `JOB_HEARTBEAT_SECONDS` (default 30), so `running` with no
heartbeat for `JOB_RUNNING_LEASE_SECONDS` (default 300) → back to `pending`, or `failed` after
`JOB_MAX_ATTEMPTS` (default 3) claims, counted as `status="lease_expired"`; `dispatched` but never
claimed after `JOB_DISPATCH_LEASE_SECONDS` (default 3600) → re-sent. A long job is never mistaken
for a dead one; a killed worker is noticed after about 5 minutes. The chart gives workers
`terminationGracePeriodSeconds: 120` to finish the job in hand on SIGTERM. A worker killed without
leaving the consumer group holds its partitions until the broker's session timeout
(`KAFKA_SESSION_TIMEOUT_MS`, default 10 000; `KAFKA_HEARTBEAT_INTERVAL_MS` 3000), then they move to
the other workers; the distributed test stack sets 6 s and short leases
(`scripts/e2e-distributed.override.yml`). In local mode the loop runs the jobs itself: a
`LeaseKeeper` thread renews its driver lease during a long job, and jobs left by an earlier loop are
requeued only once this loop holds the lease (before, `/pause` then `/resume` during a job stalled
the run for an hour and sent it twice).

**Stopping an execution.** `POST /executions/{id}/cancel` moves a pending, running or paused
execution to `cancelled` (terminal), marks every job no worker has started — `pending` or
`dispatched` — `cancelled`, and the dispatch loop and the planner stop within about a second (a
blocking source call, e.g. the enumeration before the first slice, finishes first). Messages already
in Kafka are skipped: the worker's claim (`pending|dispatched → running`) fails for a cancelled job,
so it is committed and counted as `reflowfy_jobs_processed_total{status="cancelled"}`. Jobs already
`running` cannot be interrupted and finish, so a little more may be delivered after the call
returns. Stats show `jobs_cancelled`. Every `failed` end cancels the unstarted jobs too
(`end_execution`), and planning cancels those it saved after the last check; `CANCEL_BATCH_SIZE`
(5000) jobs per commit, each batch with its own time.

**The execution row is never locked while jobs are cancelled** (each statement checks the run's
state itself): a worker writes its job, then the execution's counts, so the other order deadlocks. A
finished execution answers 409.

`PATCH /executions/{id}/state` is an administrative override and accepts only `failed` (force-fail a
stuck run, with `error_message`) and `cancelled`, from a non-terminal state. Every other state has
an owner and answers 422 with a pointer to it: `completed` is set by the system once all jobs
finished, `paused`/`running` by `/pause` and `/resume` (which also restart the loop), a retry by
`/retry-failed`. It used to set any string and any transition, e.g. `running → completed` while a
loop was dispatching, or `completed → running` with nothing driving it.

**Pause during planning** cannot stop the planner half way — its position in the source lives in the
manager's memory — so it means: planning finishes, nothing is dispatched until `/resume`. That holds
for a pause before planning starts too: the planner's `pending → running` loses, it plans anyway and
the execution stays `paused`; a cancel or force-fail before then ends planning before it begins
(`plan_aborted`).

**Routes and runs never share threads.** Every manager router uses `route_class=DBRoute`
(`database.py`): a route that takes a session must be a plain `def` (an `async def` one is a
`TypeError` at import; only `/health` and the record-budget route are async), and its connection
goes back in the handler's own thread, before FastAPI needs another thread to encode the answer. A
run (`/run`, `/resume`, `/retry-failed`, startup recovery) is driven on a daemon thread of its own
(`start.on_thread_of_its_own`), never in `BackgroundTasks` or the loop's executor; the number of
open runs is bounded only by the 5+5 connections their loops share. In local mode at most
`LOCAL_RUNS_EXECUTING` (40) of them run jobs at once. Once uvicorn returns, `app.main` flushes the
logs and leaves with `os._exit`: Python's own shutdown refuses new threads while a run that
outlasted the hand-over goes on in its own, which ended a local run's job in hand `failed`. The API
forwards `/run` through `run_in_threadpool`. `GET /executions/{id}/errors` returns at most
`MAX_ERRORS` (1000) rows (`limit`/`offset`; log `execution_errors_capped`), `/errors/page` the rest
by cursor; the API forwards both. Map: `docs/features/breaking-points.toml`; tests
`tests/unit/test_manager_never_locks_up.py`.

**Listing executions.** (Count jobs with `counts_by_execution`, and never `expire_all()` between
loading rows and reading them: it cost one query a row.) `GET
/executions?pipeline=&state=&limit=50&offset=0` (manager `app.py`, forwarded by the API's
`execution_routes.py`): newest first, rows are `Execution.summary_dict()` (`to_dict` minus the
deferred `runtime_params`) through `redact_row`. An execution that ends `failed` because jobs failed
carries `error_message` `"N of M jobs failed; see /executions/<id>/errors"` (or `"Only X of M jobs
finished…"`), set by `DriveLoop._finalize_execution_state`. Request bodies of the manager and API
(`/run`, DLQ, state, rate-limit, schedule pause) are `extra="forbid"`: a misspelt field is a 422.
The API's run route's `mode` defaults to None (the manager's `EXECUTION_MODE`), and the 202 reports
the manager's mode. Both services run uvicorn with `observability/access_log.uvicorn_log_config()`,
whose filter masks credential-named query values and URL passwords in the access log; the OpenAPI
document declares `bearerAuth` (`core/api_auth._declare_bearer_scheme`). `?latest=true` keeps only
the newest run of each pipeline (the console's "last run" of every pipeline).

**Values no store can hold are a 422, on both services** (`core/request_checks.py`
`install_request_checks`: a NUL in the address, a value PostgreSQL refuses (`DataError`), NaN and
Infinity; log `request_refused` with the route template and the reason, never the value). Each was a
500 of the manager, which the API reports as "The manager is unavailable". A new rate or delay field
takes `allow_inf_nan=False` or bounds. `POST /dlq/pipelines/{name}/dispatch` answers 400 with the
reason when an entry's run cannot start (`dlq_dispatch_rejected`).

**Why a run was started, and what a DLQ job starts it with** (map:
`docs/features/run-controls.toml`). `executions.reason` is optional free text, at most 500
characters, trimmed (`core/run_reason.py` `RunReason`, the one rule): `reason` in the manager's
`/run` and in `/dlq/schedule`, but the query parameter `run_reason` on a pipeline's own run route (a
pipeline may declare a parameter called `reason`; `run_reason` is in `RESERVED_ROUTE_PARAMS`). It is
a person's words: never logged (`has_reason` instead; `access_log.py` masks it in the query string,
and `tracing.hide_query_values` does the same to the request spans; URL passwords are masked before
it is stored) and not copied to ClickHouse (a new column there means a schema version, and upgraded
deployments would copy nothing until `analytics init`). `dlq_jobs` (and its archive) also keep
`rate_limit` / `record_rate_limit`, the run's own (null = the pipeline's, 0 = none): due jobs share
a run only when params **and** both limits match, and their distinct reasons are joined
(`merge_reasons`). Planning resolves the job rate from the one saved on the execution, as it did the
record rate: it used to write the pipeline's own over it, so the `rate_limit` of `start_pipeline` /
`pipeline_destination` was ignored. The API sends `reason` only when given (an older manager refuses
unknown fields). Console: `ui/src/lib/runForm.ts` is the one form logic of the run panel and the
DLQ's side panel (`components/QueueRun.tsx`); it never sends a masked `***` or a pushed-records
count back.
