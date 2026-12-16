# Worker cost of the record-rate lookup (2026-12-16)

The record rate limit has the worker read the run's record bucket before each job it
sends, so a limit set with `PATCH /executions/{id}/rate-limit` reaches jobs already queued.
This page measures what that read costs and the one-second cache (`cached_rate_of`) that
replaced a read per job.

## Setup

- PostgreSQL 16.15 on localhost (round trips are about 30 µs; on a cluster network each
  round trip costs more, so a per-job read costs more there).
- A job: 10 static records sent to a destination that does nothing, so what is measured
  is the framework's own work around a job (claim, the lookup, the outcome write).
- 2,000 jobs, one `WorkerExecutor` per worker (its own engine, `pool_size=5`), each running
  its share one job at a time as a worker pod does. Median of 3 runs.
- "Limited": the run has a record limit so high that nothing waits, which shows the
  bookkeeping a limited run pays (a lock-and-update of the bucket per job).
- Trees: before the feature `898ca83`, read per job `44df7ca`, cached the commit that
  added this page. All three were measured in one session.

## Worker throughput

| | Before | Read per job | Cached |
|---|---|---|---|
| 1 worker, jobs/s | 253 | 216 (−15%) | 251 |
| 1 worker, median job | 3.89 ms | 4.58 ms | 3.93 ms |
| 8 workers, jobs/s | 367 | 297 (−19%) | 350 (runs 334–368; before 365–371) |
| 8 workers, median job | 21.6 ms | 26.7 ms | 22.5 ms |
| Statements per job | 3 | 4 | 3.004 (1 worker) / 3.02 (8) |
| 1 worker, limited, jobs/s | — | 170 | 192 |
| 8 workers, limited, jobs/s | — | 202 | 224 |
| Statements per job, limited | — | 6 | 5.0 |

## Why the read cost so much

3,000 calls each:

| How | Time per call |
|---|---|
| `rate_of` with a new session per call (as shipped, `pool_pre_ping=True`) | 742 µs |
| Same, `pool_pre_ping=False` | 528 µs |
| The same SELECT on a held connection, no BEGIN/ROLLBACK | 111 µs |

The SELECT is cheap; the session around it (pool ping, BEGIN, SELECT, ROLLBACK) is about
four round trips.

## The manager

A 50,000-record push in 5,000 jobs (`scripts/bench_large_push.py --records 50000
--records-per-job 10 --job-ms 0`), 3 runs each, before vs after the feature:

| | Before | After |
|---|---|---|
| Planning | 0.91–0.98 s, 14 statements | 0.91–0.95 s, 16 statements |
| Dispatch loop | 3.21–3.27 s, 195 statements | 2.99–3.41 s, 218 statements |
| WAL written by the loop | 9.0–9.2 MB | 9.0–9.1 MB |

No measurable difference: the loop's extra statements are its rate re-read about once a
second.

## What the cache changes

A worker reuses a run's rate, or "no bucket", for up to a second
(`RATE_CACHE_SECONDS`). A rate changed mid-run reaches new jobs within about a second,
the delay the manager's dispatch loop already has. Jobs already sending follow the rate
each `take` returns, which is not cached, and a `take` still finds a deleted bucket at once.
A failed read is not kept.
