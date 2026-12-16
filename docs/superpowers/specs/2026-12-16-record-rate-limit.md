# Record rate limit (records per minute, applied by the workers)

Status: **plan — waiting for the user's go-ahead before implementation.**
Branch: `claude/sharp-euler-877r9r`.

## 1. Problem

Today's rate limit counts **jobs per minute**. The manager takes one token per job in
`dispatch_jobs_batch` (`reflow_manager/dispatcher.py:155`, `local_dispatcher.py:67`) from a
per-execution bucket in `rate_limit_state`. The number of records a job holds is invisible to it,
so 60 jobs/min is 6 000 records/min at `records_per_job=100`. For most sources (SQL ranges, S3,
custom `split()`, anything a transformation filters or explodes) the record count is only known on
the worker, after `fetch()` and the transformations.

Users want to protect a downstream system ("at most 600 records/min into this API"), so the limit
must count **what is actually handed to the destination**, across every worker of the execution.

## 2. What the user writes

```python
class Orders(AbstractPipeline[OrderParams]):
    name = "orders"
    record_rate_limit = 600            # records per minute, all workers together

    def define_record_rate_limit(self, params: OrderParams) -> float | None:   # optional, sync
        return 120 if params.get("env") == "prod" else None
```

- `POST /run` (API and manager) takes `record_rate_limit` beside `rate_limit`, as an override.
- `AbstractPipeline.__init__(record_rate_limit=...)`, like `rate_limit`.
- Precedence, the same as the job rate: `/run` override > the value saved on the execution
  (resume) > `define_record_rate_limit(params)` > the `record_rate_limit` attribute. None or 0 means
  no record limit. Both limits can be set together: the job rate still applies to dispatch, and the
  record rate applies to sends.
- `define_record_rate_limit` goes into `SYNC_ONLY_HOOKS`, so an `async def` raises at class
  definition.
- **Not in this change** (no knob until someone asks): an override on `start_pipeline` or
  `pipeline_destination`, or a separate limit per destination.

## 3. Design

### 3.1 Manager: resolve, save, ship, own the bucket

1. **Resolve.** `rate_limiter.resolve_rate_limit` is generalised to take the attribute and hook
   names. `resolve_record_rate_limit(pipeline, params, override, persisted)` uses it, and so does the
   existing job rate. `_rate_value` messages say "records per minute" for this one.
2. **Save.**
   - A new column `executions.record_rate_limit DOUBLE PRECISION NULL`, migrated in
     `database.py`'s list next to `rate_limit`.
   - `ExecutionManager.set_record_rate_limit` writes it.
   - A resumed run reads it back, like `rate_limit`.
3. **Ship.** `build_job_payload` writes `metadata["record_rate_limit"] = <records/min>` when it is
   set, the same way it writes `metadata["job_retry"]`.
   - The value is saved with the job, so requeued, retried and recovered jobs carry it.
   - Jobs from before this change have no key and are not limited.
4. **Own the bucket.**
   - The key is `record_bucket_key(pipeline, execution_id)` = `<pipeline>:<execution_id>:records`.
     It is a new row in the same `rate_limit_state` table, so no schema change.
   - The manager **creates** the row at planning, before the first dispatch. Workers never create
     it.
   - The manager deletes it wherever the job bucket is deleted today (`_drop_rate_bucket` in the
     drive loop's `finally`, and `lifecycle.run_terminal_work`).
   - Workers never creating the row is deliberate. Today, `_get_or_create_state` would recreate a
     bucket that the end of the execution had already deleted, if a slow job took a token after
     that. The row would then never be deleted.

### 3.2 The shared bucket: `reflowfy/store/token_bucket.py`

This is pure bucket math plus one async operation. It lives in `store` because `execution` and
`worker` may not import `reflow_manager` (`test_layering.py`).

- `refill(tokens, last_update, now, rate_per_s, capacity) -> float` is the existing formula, moved
  here. The manager's `RateLimiter.consume_tokens` calls it too, so there is one copy.
- `async take(session, key, want) -> Optional[float]`:
  - `SELECT … FOR UPDATE` the row, refill it, and grant `min(want, floor(tokens))`, which may be 0.
    It writes, commits and returns the grant.
  - It returns `None` when the row is missing.
  - It grants **partially**, so a large request fills up as tokens arrive and does not wait for one
    lucky moment when the whole amount is free. A job of 1 000 records at 60/min would otherwise
    never fit in a 1-token-per-second bucket.
- Capacity is `max(1, rate_per_s)`, about one second of tokens. The bucket starts with 1 token,
  the same as the job bucket, so there is no burst at start.

### 3.3 The worker's limiter: `reflowfy/execution/record_rate.py`

```text
RecordRateLimiter(key, rate_per_min, session_factory)
    async acquire(n)          # returns once n tokens are held; records the wait
```

- **Local leases.** It asks the database for `max(n_missing, lease)` tokens, where
  `lease = clamp(rate_per_s, 1, 100)` (about one second's worth). The surplus is kept in the process
  for the next `acquire`. A busy worker therefore does about one locked round trip per second,
  instead of one per record.
- **Bound on overshoot.** Over any window T, the records sent are at most
  `rate·T + capacity + workers × lease`, that is, at most about `(workers + 1)` seconds of the rate
  on top. Tokens leased but unused when a process exits are lost, which only errs low.
- **Waiting.** If the grant is short, it sleeps `missing / rate_per_s`, capped at 5 s, and asks
  again. An `asyncio.Lock` per limiter serves the coroutines of one process in order, so
  concurrent per-record sends share fairly.
- **One limiter per (event loop, key).** It is held in a `WeakKeyDictionary` by loop, as
  `loop_pool()` does. Consecutive jobs of one execution on a worker share leftovers, and local mode
  (a loop per execution) gets a fresh one.
- **Fallback.** If the row is missing (the execution ended while this job was running) or the
  database raises, the limiter **paces locally** at the full rate and logs a
  `record_rate_fallback` warning once per limiter, with `reason` set to `bucket_missing` or
  `db_error`. It never sends unthrottled, and never fails the job because of the limiter. This
  matches the claim and heartbeat, which also never fail a job over a database problem.
- **How it reaches the destinations.** A `ContextVar` in `core/record_rate.py` holds the limiter
  for the current job:
  - `record_rate_scope(limiter)` sets it, and `current_record_limiter()` reads it.
  - The `core` side has only the protocol (`async acquire(n)`) and the ContextVar, so
    `destinations` can read it without importing `execution`. This is the same pattern as
    `count_retries`.
  - The worker enters the scope around the send (`executor.py`, around `send_with_retry`, line 395).
  - `reflowfy test` and `reflowfy.testing` never enter it, so a preview is not paced.

### 3.4 Where a token is taken

Each destination declares how it is paced. This is one internal class attribute,
`BaseDestination.record_pacing`:

| `record_pacing` | Who | What it does |
|---|---|---|
| `"slices"` | `KafkaDestination`, `ConsoleDestination` | `send_with_retry` sends the records in slices of `lease` records: `acquire(len(slice))`, then `send(slice)`. **Each slice has its own retry**, so a failure in slice 3 does not re-send slices 1–2. With no limiter it is one slice, exactly as today. |
| `"per_request"` | `ApiDestination` with `per_record=True` | `_send_per_record`'s `send_one` does `await limiter.acquire(1)` before each request, inside the existing `budget` semaphore. Concurrency and rate then compose: at most `concurrency` requests in flight, and at most `rate` requests per minute. |
| `"batch"` (default) | user subclasses | `acquire(len(records))` once, then one `send(records)`. It waits `len/rate`, then sends. Documented. |
| `"refuse"` | `ApiDestination` batch mode | **Refused** (decided 2026-12-16): with a record rate limit the job fails before sending, `ValueError` (never retried): "a record rate limit needs api_destination(per_record=True); a batch request is one job: use rate_limit (jobs/min)". |
| `"none"` | `PipelineDestination` | Takes no tokens. The records start a child run, which has its own limits. |

- **Record destinations and `fan_out`** need nothing extra: every group is a `BaseDestination`
  whose `send_with_retry` paces itself, all against the same limiter. One record sent to two topics
  costs two tokens, because it is two writes downstream.
- **Only the first attempt costs tokens** (decided 2026-12-16). Within one job attempt, the
  destination remembers which records already paid (by `id(record)`, kept for the send), and a
  step retry (`send_with_retry`, a per-slice retry, a re-sent request) takes no new tokens. A new
  attempt of the whole job (`job_retry`, a lease re-run) pays again: it is a new delivery and may
  not have sent anything the first time.
- **Records dropped by dedup or transformations cost nothing.** Tokens are taken at send, after
  both.
- **The job stays alive while it waits.** The job heartbeat (`_heartbeat_job`) already runs for
  the whole job, so a long wait never looks like a dead worker. Kafka's `max_poll_interval_ms`
  defaults to 1 h with `max_poll_records=1`. A single job whose paced send would take longer than
  that, for example 10 000 records at 100/min, is a planning mistake: the worker logs a warning,
  `record_rate_job_too_long`, when a job's expected wait `records / rate` exceeds
  `max_poll_interval × 0.8`. The fix is smaller jobs.
- **Cancel and pause.** A running job finishes, and keeps pacing, as running jobs do today
  ("Jobs already running cannot be interrupted"). Not-yet-started jobs are cancelled by the
  existing path.

### 3.5 Local mode

`LocalDispatcher` runs jobs through `WorkerExecutor`, so the same code applies. The bucket is in the
same Postgres, so it works the same way.

## 4. Observability

The bar: a job slowed by the limit must not look like a slow destination.

- **Logs:**
  - `plan_split` gains `record_rate_limit` (manager, info).
  - `record_rate_paced` (worker, info, once per job when it waited > 0):
    `Job paced by record rate limit: N records, waited X s`.
  - `record_rate_wait` (debug, per wait).
  - `record_rate_fallback` (warning, see §3.3).
  - `record_rate_job_too_long` (warning, see §3.4).
- **Job stats:** `JobStats.record_rate_wait_seconds` and `record_rate_tokens`, present only when
  the job had a record limit. They land in `jobs.stats`. `/executions/{id}/stats` adds
  `record_rate_limit` (the summed wait was dropped: it would read every job's stats on each
  call; the metric gives the total).
- **Metric** (decided 2026-12-16): `reflowfy_record_rate_wait_seconds_total{pipeline}`, the
  seconds sends waited for tokens, so a dashboard tells "throttled" from "slow destination".
- The execution's `to_dict` shows `record_rate_limit`, so `GET /executions/...` shows what the run
  used.

## 5. Files

| File | Change |
|---|---|
| `reflowfy/store/token_bucket.py` | **new**: `refill`, `take` |
| `reflowfy/core/record_rate.py` | **new**: limiter protocol, ContextVar, `record_rate_scope` |
| `reflowfy/execution/record_rate.py` | **new**: `RecordRateLimiter`, per-loop cache |
| `reflowfy/reflow_manager/rate_limiter.py` | generalised resolver, `record_bucket_key`, `create_bucket`, uses `refill` |
| `reflowfy/reflow_manager/pipeline_runner.py` | resolve, save, create bucket, `metadata["record_rate_limit"]` |
| `reflowfy/reflow_manager/drive_loop.py`, `lifecycle.py` | delete the record bucket too |
| `reflowfy/reflow_manager/execution.py`, `store/models.py`, `database.py` | `record_rate_limit` column |
| `reflowfy/reflow_manager/app.py`, `start.py`, `api/routes.py`, `execution/distributed_executor.py` | `/run` override passed through |
| `reflowfy/core/abstract_pipeline.py` | attribute, `__init__` kwarg, `define_record_rate_limit`, `SYNC_ONLY_HOOKS`, `to_dict` |
| `reflowfy/destinations/base.py` | `record_pacing`, sliced/batch pacing in `send_with_retry` |
| `reflowfy/destinations/api.py`, `kafka.py`, `console.py`, `pipeline.py` | their `record_pacing`; per-request acquire |
| `reflowfy/worker/executor.py`, `job_stats.py` | scope around the send, stats, `record_rate_paced`, too-long warning |
| `reflowfy/agent/content/references/{pipeline,operations}.md`, `CLAUDE.md` | public surface and architecture notes |

## 6. Tests (coverage map `docs/features/record-rate-limit.toml`)

**Unit** (`tests/unit/test_record_rate_limit.py`, new):
- Resolution: the precedence order, validation messages, an `async def define_record_rate_limit`
  raising `TypeError`, and the value saved and reused on resume.
- Planning: every job's `metadata` carries the rate. The bucket row is created before dispatch and
  deleted at the end, on both deletion paths.
- `token_bucket`: refill and capacity, partial grants, a missing row returning `None`.
- `RecordRateLimiter` with a fake clock and a fake `take`:
  - leases are reused across `acquire`s;
  - waits are proportional to the deficit;
  - concurrent acquirers never exceed the total;
  - fallback paces locally and logs once.
- Destinations:
  - Kafka slices, where a failing slice retries only itself;
  - per-request API acquires once per request, retries included;
  - batch API acquires `len(records)` once;
  - `PipelineDestination` takes nothing;
  - a `fan_out` of two takes two per record;
  - with no limiter, every send path is byte-for-byte unchanged.
- Worker: the stats fields are present only with a limit, the `record_rate_paced` log, the
  too-long warning, and `reflowfy test` not paced.

**E2E, local mode** (`tests/e2e/test_record_rate_limit.py` + pipeline
`tests/e2e/test_pipelines/record_rate_pipeline.py`, `e2e_record_rate_test`):
- **Per-record API:** 40 pushed records, `records_per_job=20`, 600/min (10/s) to a per-record
  `api_destination` on the mock webhook. The mock records arrival times, which may need a small
  addition to `tests/e2e/destinations/mock_api_server.py`. Assert:
  - all 40 arrived;
  - the run took ≥ 3 s;
  - no 1-second window holds more than 10 + lease;
  - the jobs' stats carry `record_rate_wait_seconds` > 0.
- **Kafka:** the same pipeline to a Kafka topic (slices). Assert exactly once, and the paced
  duration.
- **`/run` override:** `record_rate_limit` in the body beats the attribute, and the execution shows
  it.

**Distributed** (`tests/e2e_distributed/test_record_rate_limit.py` + `dist_record_rate` in
`pipelines/dist_record_rate_pipelines.py`):
- 6 workers, 240 records in 12 jobs, 1 200/min (20/s), to the sink. The sink ledger already
  timestamps deliveries; I'll verify this.
- Assert exactly once, and that the **combined** rate across all workers stays within
  `rate·T + capacity + workers × lease`. This is the test that proves the bucket is shared, which
  the local suite cannot.

**Docs** (reflowfy-docs):
- `core-concepts/pipelines/abstract-pipeline.md` (the attribute and hook);
- `operations/executions.md` (the `/run` override, stats);
- `destinations/per-record-destinations.md` (pacing per request vs per batch).

## 7. Order of work (feature gates)

1. You agree to this plan.
2. Write `docs/features/record-rate-limit.toml` and implement, bottom-up: `store/token_bucket` →
   `core/record_rate` → `execution/record_rate` → destinations → worker → manager/API. Write all the
   tests, but don't run them.
3. `run quality` (ruff, black, pyright, mypy at zero) and `/ponytail-review`, then `run review`.
4. **Stop for your `approve`**, with a summary.
5. `run unit` (100% of changed lines and branches) → `run e2e` (Docker) → `run e2e-dist`.
6. The docs branch in reflowfy-docs, then `run docs --pages ...`, then
   `feature_gate.py verify`, then push.

If Docker or a distributed stack isn't available in this container, I'll say so at that gate
rather than skip it.

## 8. Decisions and open questions

- **Decided:** add the metric; only the first attempt costs tokens; refuse a batch
  `api_destination` under a record limit.
- **Decided (2026-12-16), the bucket gone mid-job:** (a), the job stops sending and ends
  `cancelled`.
- **Was open, the bucket gone mid-job:** `/cancel` cancels only unstarted jobs, then
  `notify_terminal` → `lifecycle.run_terminal_work` deletes the buckets while jobs already
  `running` keep sending (same for `PATCH …/state` → failed). Options: (a) the job stops sending
  and ends `cancelled`; (b) the record bucket outlives the run until its last running job ends.
  The "pace locally" fallback is rejected.


## 9. Changing either rate mid-run (added 2026-12-16)

Asked for after the plan above: change `rate_limit` and `record_rate_limit` while a run goes
on, applying to **every job and record sent after the change**, jobs already queued in Kafka
included (decided over "only jobs dispatched after the change", accepting one extra read per
job for every pipeline).

- `PATCH /executions/{id}/rate-limit` on the manager and the public API, body
  `{"rate_limit": x, "record_rate_limit": y}`. A field left out keeps its rate, 0 or null lifts
  it. 404 unknown, 409 finished, 422 no field or a negative rate. Allowed while pending,
  running or paused.
- Saved on the execution with `rate_limit_changed_at`; a lifted rate is saved as 0, so a
  resume does not fall back to the pipeline's rate. Planning no longer writes a rate the change
  set (per column: a field the PATCH left out, still NULL, is filled by planning as usual).
- Job rate: the drive loop reads the column every pass and about once a second inside a send
  chunk (a change ends the chunk). The bucket's rate changes only through
  `RateLimiter.set_bucket_rate` (the change, or the loop at start); the dispatcher's token
  calls no longer reset an existing bucket's rate, and wait at most a second between tries.
- Record rate: the bucket's rate is updated in place; a lifted limit keeps its bucket at rate
  0 (grants anything) because running jobs read a missing bucket as "the run ended". The
  worker reads the bucket before every job it sends, at most once a second per run
  (`cached_rate_of`), so jobs planned without a limit are paced once one is set, within about
  a second; the pacer follows the rate each take returns. A job that started sending with no
  bucket at all finishes unpaced.
- Observability: `rate_limit_changed` (field, old, new) on the manager, `rate_limit_changed_at`
  in stats, `record_rate_lookup_failed` when a worker could not read the bucket (it then sends
  at the planned rate). No metric: a rate is state.
- Cost: measured in `docs/perf/worker-rate-lookup.md`. Read per job, the lookup (a session:
  pool ping, BEGIN, SELECT, ROLLBACK, ~0.7 ms on localhost) cost every pipeline 15–20% of a
  short job's throughput; the one-second cache per run per worker removes it.

## 10. Review follow-ups and carry-over between jobs (added 2026-12-16)

- **Unused tokens.** A job's lease used to be sized to what the job still expected to send,
  and anything a job left unused (a send that failed part way, a group skipped) was lost. Now
  the worker keeps a run's unused tokens (`HeldTokens`, one per `WorkerExecutor`) for that
  run's next job, for at most `HOLD_SECONDS` (1 s from when they left the bucket), then gives
  them back (`token_bucket.give_back`: added to the row's tokens, capped at its capacity;
  nothing for a missing or lifted bucket). `WorkerExecutor.close` gives back what is left. With
  the carry-over a job takes a full lease, so a worker running short jobs of one run takes from
  the bucket about once per lease instead of once per job: a limited job went from 5 statements
  to 3.2 (`docs/perf/worker-rate-lookup.md`). What a worker holds per run stays within one
  lease, so the bound in §3.3 is unchanged. A failed give-back logs
  `record_rate_give_back_failed` and drops the tokens: the run sends a little under its rate.
- **A job stopped mid-send** is counted as `reflowfy_jobs_processed_total{status=
  "record_rate_stopped"}`, apart from `cancelled` (a job cancelled before it ran). Its row is
  still `cancelled`.
- **`record_rate_sends`** in the job's stats: its paced sends (1 for a batch, one per slice,
  one per request), so a test and an operator can tell how the destination was paced, and
  `record_rate_carried`: the tokens a job got from what an earlier job of the run left on the
  worker.
