---
paths:
  - "reflowfy/**/*dedup*.py"
  - "reflowfy/worker/record_claims.py"
  - "reflowfy/**/*dlq*.py"
  - "reflowfy/**/*schedule*.py"
---

# Duplicate protection, the DLQ, schedules

## Content deduplication & DLQ

Job IDs are plain `uuid4`. Idempotency is enforced **worker-side, per record**: when
`enable_duplicate_records=False` the manager sets `dedup_check` on the payload, and right before the
send the worker hashes every record it is about to write (`execution/content_dedup.py`
`compute_record_hash`: pipeline name + the record's identity + `destination_identity()` — the
destination's class and config, its credentials reduced to the **account** they name
(`_account_fingerprint`: a user name, a `secret()`'s variable, else a hash of the credential, so a
rotated literal token resends once; dropping them lost a second tenant's records) — + the params the
plan attached with `job(...)`, minus the slice keys `pushed_records`/`records`). It claims those
hashes in bulk in `processed_records` (raw 32-byte digest PK, `INSERT … ON CONFLICT DO NOTHING
RETURNING`, 1000 per statement) and drops the records another job already holds. Overlapping slices,
reordered records and a job with one changed record are all handled; a job with nothing new ends
`deduplicated`, a partly new one `completed` with `records_deduplicated` in its stats. A claim
already held by the *same* `job_id` counts as won (a job re-run after its worker died is not a
duplicate of itself), the worker releases its claims on any exit including shutdown, but for those
of the records a destination acknowledged (`core/delivery.py`'s `delivery_scope`, per destination):
these pass to `content_dedup.sent_holder(job_id)`, so a retry leaves them out (log
`dedup_sent_kept`; counted in `records_deduplicated`; a retry with nothing left to send ends
`completed` and keeps its starts), while a destination that never reports is sent everything again;
and a job whose transformations dropped every record is not a duplicate. When records were dropped,
`define_destination` is called again (and routed, when it answers a list or a per-record
destination) with the records kept (not when none are) — its `start_pipeline` requests replace the
first call's, unless an earlier run of this job sent the dropped records or the job is parked whole:
then the first call's (or the saved ones) stay, being for all its records —: it saw them all, and an
`api_destination` body is sent verbatim.

**A claim is an intention, not a delivery** (since 2026-12-22): it is taken before the send, and its
job may still fail. An overlapping job used to drop the claimed records and finish, so nobody sent
them when the first one then failed. `claim_record_hashes` now looks at the state of the job behind
each claim it did not win: completed/deduplicated/no row = sent (dropped, as before); running =
`RecordsInFlight`, and **nothing** is claimed (all or nothing, so a waiting job never holds what
another waits for; hashes are sorted, or two bulk inserts deadlock);
failed/cancelled/pending/dispatched = left by a dead worker, taken over. A running job whose
execution is not running (paused, ended) counts only while its heartbeat is within
`JOB_RUNNING_LEASE_SECONDS`: no drive loop sweeps it. `JobStore._wait_for_other_job` puts the
waiting job back to `pending` (`attempts` 0, `next_attempt_at` 1 s doubling to
`DEDUP_WAIT_MAX_SECONDS` = 30, jittered; `cancelled` if its execution ended), keeping the row's
stats. A parking job settles its slice's claims by rewriting their `job_id` to `content_dedup.SENT`
in the park's transaction (or in the write that cancels it, when its execution ended before it could
park): that job is not over, those records are. No schema change. Observability: `dedup_waiting` log
(`held_by`), `dedup_waits` in the job's stats,
`reflowfy_jobs_processed_total{status="dedup_waiting"}`. Map: `docs/features/dedup-in-flight.toml`;
tests `tests/unit/test_dedup_in_flight.py`, E2E `tests/e2e/test_dedup_overlap.py`, distributed
`tests/e2e_distributed/test_dedup_overlap.py`.

What is hashed is the record **as sent** (after transformations), so a transformation that stamps
`processed_at` makes every record new work. `dedup_key` names what identifies a record instead:

```python
class OrdersById(AbstractPipeline[RuntimeParams]):
    name = "orders_by_id"
    enable_duplicate_records = False
    dedup_key = "order_id"                     # a field of the record

class OrdersPerTenant(AbstractPipeline[TenantParams]):
    name = "orders_per_tenant"
    enable_duplicate_records = False
    dedup_key = staticmethod(lambda record, params: (params.get("tenant"), record["order_id"]))
```

A callable gets `(record, runtime_params)` — use the params when part of the identity lives only
there — and must be wrapped in `staticmethod` in a class body. A field's name is looked up in the
record, then under `data` (`record_templates.values_at`; the record's own field first and the
value's type kept, or stored hashes change). A null under `data` fails like a missing field; a null
in the record's own field is an identity that all such records share, as it always was. A missing field fails the job (`KeyError`) instead of
sending unchecked, and `testing/runner.execute` reads every record's key too, so `reflowfy test`
and `run_pipeline` fail as the worker would. A key that leaves a field out means a change to that
field is **not** resent until the claim expires. `dedup_key` with `enable_duplicate_records = True`
raises in `__init__`. Two traps: per-job params count, so jobs tagged differently (`job(rows,
slice="a")`) never dedup against each other; and an `api_destination` whose body carries the records
makes the body part of every hash, so it needs `dedup_identity=` (see
`tests/e2e/test_pipelines/record_dedup_pipeline.py`, `tests/unit/test_record_dedup_worker.py`).

Observability: `Job <id>: N of M records already processed — dropped`, `records_deduplicated` on the
job's stats, and `reflowfy_records_deduplicated_total{pipeline}` (a fully deduplicated job is still
`jobs_processed_total{status="deduplicated"}`).

Size: one row per record sent, about 0.6–0.7 GB per 4M records (estimate), purged after
`CONTENT_DEDUP_RETENTION_HOURS` (24) in chunks of `CONTENT_DEDUP_PURGE_CHUNK_SIZE` (10 000) per
transaction.

This is content idempotency across executions. Within one execution, the job-level claim above
already stops a redelivered message from running a job twice.

The **DLQ is not a failure sink** despite the name — nothing auto-populates it. It is a "run this
pipeline later with these params" queue: `POST /dlq/schedule` takes a `job_payload` that is really
*runtime params* (an unregistered pipeline answers 404, as `/run` does), and `dlq_scheduler.py`
starts a run with them when due (`start.stage_execution` in the poll's transaction: pipeline and
params checked and the execution added — a failure there retries/archives the DLQ job — then, after
the commit, planned and driven on a thread of its own by `start_in_background`, so a long run no
longer holds the poll's row locks; a later failure ends the execution `failed`, as for `/run`). DLQ
statuses are `store.states.DLQStatus`: `pending → completed | cancelled` (there is no `processing`:
it was never committed). `DELETE /dlq/jobs/{id}` is one `UPDATE … WHERE status = 'pending'`, so a
cancel racing a poll that started the run answers 400 instead of overwriting `completed`. Due jobs
of one pipeline are grouped by identical params — one execution per distinct set, so every job runs
with its own params (`/dlq/pipelines/{name}/dispatch` returns all of them as `execution_ids`).
`dlq_routes.py` handles inspection. The console reads both lists with `compact=true` on every poll
(records as their count) and the whole run from `/dlq/jobs/{id}` or `/archive/jobs/{id}` when it is
queued again. `pipeline_scheduler.py` runs cron-scheduled pipelines (5-field
cron, validated at class-definition time in the metaclass). Every next time comes from
`next_run_after(cron, zone, after)`, UTC without a zone in and out, on the clock of the pipeline's
`timezone`, which the sync keeps on the row (`pipeline_schedules.timezone`; NULL is UTC, a row of
1.3.5 or older). Croniter before 6.2.0 gives wrong times on the nights the clock changes.

**Pausing schedules.** `POST /schedules/{pipeline}/pause` (every schedule of it) or
`/schedules/{pipeline}/{schedule}/pause`, optional body `{"reason": …}`, and the matching
`/resume`, on the manager (`schedule_routes.py`) and on the public API
(`api/schedule_routes.py`, which forwards with the token, passes 404/422 on and answers 502
otherwise; it also forwards `GET /schedules` and `/schedules/{pipeline}`). The flag is
`pipeline_schedules.paused` (+ `paused_at`, `paused_reason`), **not** `enabled`: `enabled`
means "still declared in code" and `sync_schedules_from_registry` sets it on every start, so a
pause kept there was undone by the next restart; one declared again after it was gone counts from
now (`schedule_reenabled`); the sync never writes `paused`. A sync that failed because the database
was away (`schedule_sync_failed`) is retried by each tick, which polls nothing until it worked. One
schedule the database refuses (`schedule_refused`) is left out and disabled, the others go on;
params that are not JSON and names over 255 characters or with a control character are refused where
the schedule is declared; each due run is staged in a savepoint, so one the database refuses does
not undo the others. `/health` and `/system/health` name the Pipeline Scheduler in both cases
(`PipelineScheduler.up_to_date`). The poll
skips paused rows; a manual `/run` still runs (and leaves every schedule as it was). Pause and
resume lock the rows (`FOR UPDATE`, against the poll's `SKIP LOCKED`) and change only the
rows not already in that state (`changed` in the answer); resume sets `next_run_at` to the
next cron time from now, so a schedule paused past its time does not fire at once.
Observability: `schedule_paused` / `schedule_resumed` logs, `schedule_still_paused` at
startup for each declared schedule still paused, `schedule_manager_unreachable` on the API;
logs carry the stored row's names and the API's route template (`route`), never a request
value or the pause reason (log injection, Sonar S5145: `has_reason` instead); no metric (a pause is
state, readable from `/schedules`). Tests:
`tests/unit/test_schedule_routes.py`, `test_api_schedule_routes.py`,
`test_pipeline_scheduler*.py`; E2E `tests/e2e/test_schedule.py::TestPauseAndResumeSchedules`
(`e2e_scheduled_pause_test`); distributed `tests/e2e_distributed/test_schedules.py`
(`dist_scheduled`, left paused when the test ends).
