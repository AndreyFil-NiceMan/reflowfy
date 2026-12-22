# Watching a rate-limited delivery

For 100 records going to one destination at 5 records per minute, expect roughly one
successful send every 12 seconds. The initial bucket balance, retries and destination
latency affect completion time. The limit is shared across workers for the execution.

Use the pipeline hook `on_record_sent(self, record, destination, runtime_params)` for
per-record logs. Log a stable identifier and the destination. The hook receives the
transformed record after the connector reports success. Batch destinations report
the whole batch together. Concurrent HTTP requests may finish out of order.
A successful write can be reported again after a worker crash and replay.

Worker and live CLI sends support sync and async hooks. The queue holds 32 pending
callbacks per delivery. A full queue slows the sender. A hook exception is logged.
A five-second timeout skips remaining callbacks for that delivery. A synchronous
callback already running may finish later. Use the hook for observation only.

## Routing and parking

By default, initial destination selection sees the whole transformed job. For routing
that makes independent decisions per record, set `record_rate_windowed_routing = True`
on the pipeline class. With parking enabled, a tracked, rate-limited worker job then
routes its first window and saves the remainder before sending. The source and
transformations still process the initial job. Resumes route the next window.
Choose a destination that supports parking and keep saved data JSON serializable.
If a required window cannot be saved, the job fails to protect unsent records.

### Transforming per slice

When every step `define_transformations` returns is a `@transformation(per_record=True)` function
whose options are plain values (text, numbers, dates, or tuples of them), a job longer than one slice is
transformed slice by slice, as it is sent: the job row holds the records as fetched, never as
transformed. `transform_per_slice` on the pipeline class decides: `None` (default) is that rule,
`True` slices any steps (a batch step then sees one slice's records, and a `RecordTransformation`
subclass runs `setup()` and starts its state again for each slice), `False` transforms the
whole job first. A pipeline that overrides `should_apply_transformation` is not sliced unless it
sets `True`, since that hook may decide on the whole batch.

- The steps must be the same for every slice as for the whole job. A `define_transformations` that
  chooses them (or writes params) by looking at the records, or a step that brings in more steps, keeps the job
  whole; if a later slice runs other steps than the first, the job fails and says so.
- A job whose large records become much smaller is saved transformed instead.
- Fetched records or params that JSON would change (integer keys, tuples) keep the job whole.
- Every slice starts from the job's params as they were before any transformation.
- `record_type` still checks all the job's records before the first send.
- A record that fails, or a `SkipJob`, in a later slice does so after earlier slices were sent.
  A failed job resumes from its position; a dropped one ends `completed` with what it sent.
- A slice whose records are all skipped is passed over in the same delivery.
- A step that turns a slice into more records than a delivery may send, or a destination that
  cannot be parked, makes the job fall back to being transformed whole.
- `define_destination` sees one slice at a time, and what it asks `start_pipeline` for adds up
  over the slices. If the records cannot be saved, the job fails before it sends any.
- A worker from before this refuses such a saved plan (the job fails, nothing untransformed is
  sent). Upgrade every worker; `/retry-failed` sends such a job on from its position.

At 12 records per minute or below the manager allows one job in flight for that run
and checks when the next token is due. The worker checks its budget
before sending. A parked job frees the worker between windows. Raising or lifting
the limit wakes parked jobs while preserving retry delays. A limited resume reads the
job's whole saved plan and slices it in the worker: selecting the records in SQL cost
PostgreSQL about 24 times the plan's size. With [chunk storage](parked-record-chunks.md)
it reads only the chunks it needs. Set `RECORD_RATE_PARK_SECONDS=0` to disable parking.

At higher rates workers use refill estimates to reduce empty requests and stagger
repeated attempts under contention. Individual workers can receive unequal shares.

## Manager scheduling

Helm enables `reflowManager.rateScheduler` by default. Pipelines keep the same
`record_rate_limit` setting. For a distributed deployment outside Helm, set
`REFLOWFY_RATE_SCHEDULER=1` on the manager and `REFLOWFY_RATE_SCHEDULER_URL`
to the manager's internal base URL on every worker. Set the same private
`REFLOWFY_RATE_SCHEDULER_TOKEN` on both. Use a protected network or TLS.
Helm creates a separate Secret and reuses it on upgrade. For GitOps or offline
rendering, point `reflowManager.rateSchedulerSecret` at a persistent Secret
with a `token` key. Workers do not need the general API token.

1. Before a Kafka dispatch the manager divides available whole tokens among
   pending jobs, using previous job sizes as an estimate. It saves the debit
   and a reservation marker in one transaction. An empty bucket can still
   dispatch a job that will need a refill before its first write.
2. A worker matches the Kafka marker to the unstarted job and the execution's
   rate revision. Claiming the job replaces the marker with the worker's claim.
   A reservation lasts one second or one refill interval, whichever is longer,
   capped at 60 seconds. An expired or mismatched marker buys no writes.
3. The manager handles additional demand through `POST /internal/record-budget`.
   The worker presents its current job claim. Each manager serves requests for
   an execution in FIFO order and limits each refill to about a quarter second
   of the configured rate, between one and 100 tokens. PostgreSQL coordinates
   managers. Ordering across replicas is best effort.
4. A rate change invalidates queued reservations when claimed. A running worker
   sees the new revision at refill and drops any partial balance from the old
   revision. Already granted writes can finish. A lost claim cannot refill.
   Network failures back off. A rejected credential fails the job.

Job stats include `record_rate_preallocated` for the initial budget accepted and
`record_rate_refills` for successful refill responses, including empty responses.
Use `record_rate_tokens` for consumption. Unused grants expire without a refund.
A failed dispatch, slow startup or interrupted delivery can therefore delay a run.

For rolling upgrades, deploy compatible manager and worker images with the flag
disabled first, then enable it. Keep the manager endpoint reachable until scheduled
workers have drained on rollback. Disabling scheduling restores direct worker
access to the shared bucket. No schema migration is required.

### What the scheduler waits for

The manager remembers the latest balance and observation time for up to 1,024
executions. It uses that information only to decide when to try the next refill.
Every grant still requires a current claim and a locked PostgreSQL balance.
With more than two waiting requests, it aims for shorter turns to share capacity.
The manager releases database connections while sleeping. Workers can immediately
request another partial grant for an atomic batch. The lifetime of a new grant
starts on receipt. Scheduled wait statistics include refill round trips.

On slow runs the manager wakes at the predicted token deadline and checks for
rate changes at the usual poll interval. It reads both limits and execution
state from the lease renewal. For faster runs, two early polls help estimate the
job size while the first jobs are running. The normal polling interval resumes
after these probes.

### Reproducing the measurements

For an isolated pacing test use a disposable PostgreSQL database with Reflowfy's
schema. Set `DATABASE_URL` and run `PYTHONPATH=. python scripts/bench_rate_scheduler.py --repeat 3`.
The script creates and removes its own executions. It compares direct access
and a loopback HTTP manager with the same empty starting balance. It counts
SQL statements against the bucket using SQLAlchemy events during acquisition.
A sender is an asynchronous task. The test excludes Kafka, parking, destination
latency and the initial dispatch reservation. Results include time until the
last sender receives its first grant. Larger batches and contention can make
that latency higher even when aggregate throughput is close to target.

For full delivery timing, use a disposable distributed stack with six workers,
the test sink and the `dist_record_rate` pipeline. Set `E2E_DIST_MANAGER_URL`,
`E2E_DIST_SINK_URL` and `E2E_DIST_SINK_INTERNAL_URL` as needed.

- `python scripts/bench_record_rate.py --profile scheduler` tests four workloads
  covering 1, 20 and 50 records per job.
- `python scripts/bench_record_rate.py --profile slow` sends 100 records in one
  job at five per minute. Allow about 20 minutes.

Compare runs with the same worker count, polling and deployment settings.
Each JSON result includes delivery gaps, refill and park counts, missing IDs
and duplicates. The sink's elapsed time starts at the first receipt. The
reported wall time also includes setup and waiting for the final job state.
