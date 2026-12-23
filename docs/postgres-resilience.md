# PostgreSQL resilience

A failed parking checkpoint no longer means cancellation. Workers retry transient
connection errors in fresh sessions with bounded exponential backoff and jitter
while they own the job; a completed but unacknowledged checkpoint is reconciled
against the durable claim and cursor. A destination may still receive a duplicate
if the worker loses its claim after sending and before committing; use idempotent
destination writes when replay is unacceptable.

An online supervisor looks for abandoned, fully planned distributed executions.
It acquires their existing driver lease atomically and restarts dispatch. Legacy
plans without a recorded mode can still use startup recovery. Slow runs keep their
one-job cap and skip full job counts until the next token or a lease sweep, with
separate control-state reads for cancellation and live rate changes.

## Rollout

Upgrade the manager and workers together. The worker reads the original parking
format; chunk storage is opt-in after upgrade. See [chunk storage](parked-record-chunks.md).
New databases get the indexes on creation. On an existing PostgreSQL installation
the manager builds the missing ones itself after it starts, one at a time and
without blocking writes; to have them before the upgrade, apply
scripts/migrate_job_indexes.sql using psql in autocommit mode.
Use the PostgreSQL Grafana dashboard and review database sizing against actual
worker replica counts. The pool defaults are 5+5 manager and 2+1 per worker.
The new bounded jobs and errors page endpoints are documented in REFLOW_MANAGER.md.

## Validation

On PostgreSQL 16.2, the 30,000-job manager benchmark with simulated token time
observed, over 30 idle polling steps, 1 full job-count scan, 4 lease writes and
0 JSON aggregates at 1 record/minute. At 5 records/minute it observed 5, 8 and
0 respectively. This measures query traffic, not destination throughput.

Run scripts/bench_dispatch_queries.py against a disposable database with
DATABASE_URL configured. Run scripts/bench_parking_restart.py on a test host
with initdb and pg_ctl on PATH; it creates and crashes its own private PostgreSQL
cluster during a parking update. Both the short outage and a five-minute
outage can be exercised using --downtime.

See [PostgreSQL memory](perf/postgres-memory.md) for what planning and resuming parked
jobs cost one connection. A memory-constrained two-hour load test is still required to establish whether
the production OOM is resolved. Transactional incremental statistics, streaming
planning beyond the existing batch flushes and further payload/diagnostic
separation are follow-up profiling work. The existing full-statistics API is
unchanged.
