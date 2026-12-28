---
paths:
  - "reflowfy/**/*rate*.py"
  - "reflowfy/store/token_bucket.py"
  - "reflowfy/worker/park*.py"
  - "reflowfy/worker/executor.py"
  - "reflowfy/reflow_manager/drive_loop.py"
  - "reflowfy/execution/job_runner.py"
---

# Rate limits, the record rate, parked jobs

## Rate limits

**Rate limit.** `rate_limiter.resolve_rate_limit`: the rate persisted on the execution (the `/run`
`rate_limit` override is saved there when the run is created) > `pipeline.define_rate_limit(params)` >
the `rate_limit` attribute (`define_rate_limit` returning None falls through). Nothing set =
**unlimited**: there is no global default. The result is persisted on the execution
(`executions.rate_limit`) at planning and reused when a restarted manager resumes it. The token
bucket is **per execution** (`rate_limit_state` row keyed `execution_bucket_key(pipeline,
execution_id)` = `<pipeline>:<execution_id>`), so concurrent runs of one pipeline don't overwrite
each other's rate; an unlimited execution writes no row, and the row is deleted when the execution
ends (drive loop `finally`, and the terminal listener).

**Tokens are taken in groups** (`RateLimiter.acquire_token(jobs=)`): with the one it needs, the loop
takes those already accrued, up to the jobs left in the send and `AHEAD_SECONDS` (0.1) of the rate,
and uses them from memory for at most `HOLD_SECONDS` (1 s, what a bucket holds, so dropping older
ones loses nothing); never waited for, so nothing goes ahead of the rate. One transaction a job held
every limited run to about 100 jobs/s (map: `docs/features/grouped-job-tokens.toml`;
`tests/unit/test_rate_limiter_state.py`). Tests: `tests/unit/test_rate_limit_resolution.py`.

**Record rate (`record_rate_limit`, records per minute).** Same precedence (`/run`
`record_rate_limit`, persisted on the execution at creation; `define_record_rate_limit(params)`; the
attribute; 0 = none), resolved at planning into `executions.record_rate_limit` and every job's
`metadata["record_rate_limit"]`. The drive loop creates the bucket
`<pipeline>:<execution_id>:records` (`store/token_bucket.py`; both buckets refill by the database's
clock, `bucket_now`, so pods whose clocks differ share one rate) when it starts; it is deleted with
the job bucket (drive loop `finally`, and the terminal listener only while the execution is still
terminal).

**The workers take from it**, right before the send: `execution/record_rate.py` `JobPacer` (leases
about a second of tokens, at most 100; sleeps what is missing, ≤5 s at a time; waits out DB errors;
what a job leaves unused stays with the worker, `HeldTokens` on `WorkerExecutor._held_tokens`, for
the run's next job for at most `HOLD_SECONDS` = 1 s, then goes back to the bucket with
`token_bucket.give_back` — also on `WorkerExecutor.close` — so short jobs mostly skip the database:
a limited job went from 5 statements to 3.2, `docs/perf/worker-rate-lookup.md`) is installed by the
worker with `core/record_rate.record_rate_scope`. How a destination pays is
`BaseDestination.record_pacing`: `batch` (default: the job's records, then one send), `slices`
(Kafka, console: slices of the lease, each retried alone), `per_request` (per-record API:
`pay_once`, retries free), `none` (`PipelineDestination`), `refuse` (batch API:
`RecordRateNotSupported`, a `ValueError`). A missing bucket mid-job (the run was cancelled/failed)
raises `RecordRateStopped`: the job stops sending and ends `cancelled`, counted as
`reflowfy_jobs_processed_total{status="record_rate_stopped"}` (apart from `cancelled`, a job
cancelled before it ran). Observability: `record_rate_paced` / `record_rate_stopped` /
`record_rate_job_too_long` / `record_rate_db_error` / `record_rate_give_back_failed` logs,
`record_rate_limit`/`record_rate_tokens`/`record_rate_sends` (paced sends: 1 for a batch, one per
slice or request)/`record_rate_carried` (tokens from an earlier job's
leftovers)/`record_rate_wait_seconds` in the job's stats,
`reflowfy_record_rate_wait_seconds_total{pipeline}`. Only a request's first attempt within one send
pays (`first_attempts`/`pay_once`); a job run again pays again.

**A limited run keeps few jobs in flight** (`drive_loop.in_flight_cap`, since 2026-12-20): its jobs
wait for tokens inside the worker, which runs one message at a time, so a full `MAX_IN_FLIGHT_JOBS`
window held every worker asleep while other executions' jobs queued behind them on the shared topic.
The loop keeps about `RECORD_RATE_BACKLOG_SECONDS` (5) of the rate in flight, in jobs of the size
its finished jobs had (tokens per job via `JobManager.record_rate_totals`, read on every pass until
the first limited job finished, then every `RECORD_RATE_SIZE_SECONDS` = 30 s), at least
`RECORD_RATE_JOBS_IN_FLIGHT` (2) per 6000 records/min (`LEASE_MAX` a second per pacer), at most
`MAX_IN_FLIGHT_JOBS`; the rate is read every pass (PATCH moves it, 0 = full window). Per execution:
many limited runs together can still fill the pool. Logs `record_rate_in_flight_capped` (cap, rate,
records_per_job) / `record_rate_in_flight_uncapped` when it changes; `record_rate_paced` carries the
limit, sends, carried tokens, send time and records/min; `lifecycle._report_record_rate` logs
`record_rate_summary` (jobs limited/waited/stopped, records, wait seconds) at every end of a limited
run (`record_rate_summary_error` on failure), and `/executions/{id}/stats` has `record_rate` (None
without a limit). Map: `docs/features/record-rate-in-flight.toml`.

**A long limited job parks between slices** (`worker/parking.py`, since 2026-12-20): a worker runs
one message at a time, so 1000 records in one job at 1/min held a worker ~17 h (and a Kafka
partition behind it, and every rebalance of the group). A job whose records take longer than
`RECORD_RATE_PARK_SECONDS` (30, worker env, the manager's for local runs; 0 = never; not a number: the worker and the manager do not
start; 10 on the e2e and distributed stacks) at the run's rate: the first delivery saves the plan (`jobs.parked_records`, deferred: transformed records,
the runtime params the steps left, the start requests so far) **before** it sends, sends one slice
(`slice_size`: that many seconds of tokens, at least one record, a fan-out counts per destination),
and parks: `pending`, `attempts` 0, `parked_sent` = position, `next_attempt_at` = next token − 2 s
(`resume_delay`). The claim returns `parked_sent` (`RETURNING`), so any delivery, a stale copy of
the message too, resumes: no fetch, no transformations, the plan read as a whole column and sliced
in the worker (never projected with `json_array_elements` in SQL: ~24 times the plan's size in
Postgres per resume), `resolve_destination_async` (job_runner; `define_destination` + routing) for
the next slice only (the window), its define_destination starts dropped and the saved ones put back,
dedup claims for its slice only. A crash mid-slice re-sends that slice at most. Last slice:
completed (a wholly duplicate last slice after sent ones too, starts kept), `pipeline_starts`
written once, plan cleared (`_PLAN_DONE`: completed, deduplicated, cancelled); failed or a
`job_retry` retry: plan kept, so the retry or `/retry-failed` sends on from the position (requeue
keeps a parked job's stats); cancel clears it; a park refused because the execution ended writes the
job `cancelled` with how many records were not sent. Row stats add up the deliveries
(`merge_parked_stats`; a failed delivery's slice is not output; `steps` are the first delivery's,
which ran them over every record, route included — or, transformed per slice, every delivery's added
up, one entry per step of the chain (`add_steps`), a failed delivery's left to its retry), and the
last one adds those sums to the execution's `records_in/out` (`_add_record_counts`).

**Transformed per slice** (`job_runner.JobSlices`, since 2026-12-22): when every step is a
`@transformation(per_record=True)` function with plain-value options (`per_record_steps`,
`_keeps_nothing`: a subclass or a mutable option may keep state across records; pipeline attribute
`transform_per_slice` None/True/False overrides) the first delivery transforms only its slice and
the plan holds the records **as fetched** (`source_records`, chunk format `source-chunks-v1`; an
older worker refuses it) with the params from before any step; each delivery runs the steps on a
copy of its own slice, start requests are added to the plan at each park (`ParkPlan.with_starts`),
step times add up (`transformed_per_slice` in stats). `per_record_steps` checks that every slice
resolves the same steps as the whole job, and `JobSlices.check_steps` that it ran them. A `SkipJob`
that `define_destination` raises for one slice is not the job's answer: the hook is asked again with
every record of the job (transformed again for it, not kept), as in a job sent whole; the first
slice instead makes the job transformed whole. A job transformed whole whose hook drops it again (it
changed its mind, or the router skipped the record it chose for: the plan holds only what was
routed) fails with `HookResultError`, for part of it was sent. If that call asks for
`start_pipeline`, the job fails (the run would start once per slice). A slice whose records dedup
thinned out keeps its first destination when the hook would now drop it (`slice_drop_ignored`).
Falls back to a whole transformation when a slice becomes more records than a delivery may send, the
destination cannot be parked, large records shrink (`parking.shrinks`), or other steps ran
(`_StepsChanged`, first delivery; a later one fails). Log `record_rate_plan_saved` (`plan_bytes`; a
warning above 16 MiB of transformed records). 200 ids growing to 5 MB each: 2.7 KB saved instead of
~1 GB (`docs/perf/postgres-memory.md`). Tests: `tests/unit/test_transform_per_slice.py`, E2E
`tests/e2e/test_transform_per_slice.py`. No park without a claim token. Not parked (logged
`record_rate_park_unavailable` with `reason`): a destination that sends to a pipeline or is
`refuse`-paced, a plan JSON cannot hold, a save error. Manager: parked jobs count against the
record-rate in-flight cap and are dispatched first (`DriveLoop._within_cap`: otherwise every job of
a run got parked into the database at once), `count_scheduled_retries` leaves parked jobs out, the
stall warning asks `parked_progress` first. Observability: `job_parked` / `job_resumed` /
`parked_plan_missing` logs, `reflowfy_jobs_processed_total{status="parked"}`, `record_rate_parks` (+
`parked`/`records_left`/`resume_in_seconds` while parked) in the job's stats, `jobs_parked`/`parks`
in `record_rate`. Map: `docs/features/record-rate-parking.toml`; tests
`tests/unit/test_record_rate_parking.py`, E2E `tests/e2e/test_record_rate_limit.py::TestParking`,
distributed `tests/e2e_distributed/test_record_rate_parking.py` (+ chaos); bench
`scripts/bench_record_rate_parking.py`.

**`reflowfy test` sends at the same limits** (since 2026-12-20; it used to ignore both, so a limited
pipeline tried locally sent everything at once): `cli/commands/test.py` `RunRates` resolves
`rate_limit`/`record_rate_limit` once per run (per `run_pipeline_test`, a ContextVar: a started
pipeline gets its own) into in-process `execution/record_rate.LocalBucket`s (the `rate_limit_state`
row's semantics), and `_send_job` takes from them through the worker's `JobPacer` +
`record_rate_scope` (`tokens_for` moved there from the worker, shared). `--record-rate-limit N` is
the `/run` override (0 = none); `--dry-run` waits for nothing, but asks
`check_record_rate()`, which `send_with_retry` asks too, so an unsupported limit fails there. Logs `record_rate_paced` /
`rate_limit_paced`, `--json` `record_rate` / `rate_limit` per batch. Tests:
`tests/unit/test_cli_record_rate.py`, E2E `tests/e2e/test_record_rate_limit.py::TestReflowfyTest`.
Bench: `scripts/bench_record_rate.py` (distributed dev stack, `docs/perf/record-rate.md`).

**Changing a rate mid-run:** `PATCH /executions/{id}/rate-limit` (manager `app.py`; public API
`api/execution_routes.py`, which forwards and passes 404/409/422 on) →
`rate_limiter.change_rate_limits`: locks the execution row (409 once terminal), saves the rates (a
lifted one as `0`, so a resume does not fall back to the pipeline's) and
`executions.rate_limit_changed_at`, and moves the buckets in the same commit
(`RateLimiter.set_bucket_rate`: accrued tokens kept, capped). From then on the drive loop follows
the column (`DriveLoop._rate_now`, every pass and once a second inside a send chunk, which a change
ends), and planning's `set_rate_limit`/`set_record_rate_limit` no longer write over it (per column:
a rate the PATCH left out, still NULL, planning fills).

**In the console** (`ui/src/components/ChangeLimits.tsx`): a running or paused run, not a pending one
(its own limits are not worked out yet, so the form would show "none"). It sends only the fields the
reader changed, and warns when a record limit is set on an `ApiDestination`, whose batch jobs would fail.

**A bucket is created with `INSERT … ON CONFLICT DO NOTHING`, then read**
(`store/insert_missing.py`, `RateLimiter._create_state`): the PATCH and the drive loop both create a
missing one, and a read first (`FOR UPDATE` locks no row that does not exist) let both insert it —
the second failed on the primary key, a 500.

**The dispatcher never changes an existing bucket's rate** (`_locked_state` only creates; the loop
sets both at start in `_start_buckets`, reading the rates under the execution's row lock as the
PATCH does), else a send holding the old rate undid the change; `acquire_token` sleeps at most 1 s.
A lifted limit keeps its bucket at rate 0, the job one too (`take` and `consume_tokens` grant
anything; a pacer already sending follows it; deleted, a loop taking from it failed the run): a
missing one means the run ended. A job that starts while it is 0 gets no pacer, so a batch
`api_destination` (refused under a limit) sends again; a loop that restarts (`/retry-failed`) makes
the bucket again at 0.

**The worker reads the record bucket before every job** (`token_bucket.rate_of`, before the send;
fails open with `record_rate_lookup_failed`), at most once a second per run per worker
(`cached_rate_of` on `WorkerExecutor._record_rates`, "no bucket" kept too; a session per job cost
~0.7 ms, 15–20% of a short job's throughput on every pipeline — `docs/perf/worker-rate-lookup.md`),
so jobs planned or queued before the change are paced too, within about a second; the pacer follows
the rate each `take` returns. A job that started sending with no bucket finishes unpaced.
Observability: `rate_limit_changed` info log (field, old, new), `rate_limit_changed_at` in
`/executions/{id}/stats`; no metric (a rate is state). Tests:
`tests/unit/test_record_rate_limit.py`, `test_api_execution_routes.py`; E2E
`tests/e2e/test_record_rate_limit.py`; distributed
`tests/e2e_distributed/test_record_rate_limit.py`. Spec:
`docs/superpowers/specs/2026-12-16-record-rate-limit.md`.
