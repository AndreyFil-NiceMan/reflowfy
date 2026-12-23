# Where Reflowfy locked up or lost work

A search for the loads and failures that made the framework hang, collapse, lose records or
send them twice. Each was reproduced before it was fixed.

## On the full stack

`scripts/bench_breaking_points.py` against the distributed dev stack (manager, Kafka, six
workers, PostgreSQL; 4 cores, Python 3.11), the code before and after:

| load | before | after |
|---|---|---|
| 45 runs open: `GET /executions?limit=1` | no answer in 10 s | 0.05 s |
| 45 runs open: `POST …/cancel` | 5.4 s | 0.09 s |
| manager killed with 44 runs open: runs with a dispatch loop 40 s later | 8 | 44 |
| 5 pushed jobs of 2 MB: records delivered | 0 of 500, run failed | 500 of 500 |
| 30 bursts of 15 `GET …/stats` | not finished after 3 minutes | slowest answer 0.5 s, slowest `/health` 0.07 s |

The burst lock-up depends on how the requests interleave: 10 at once, or a single burst,
usually passed before too. Ordinary throughput did not change much: one run of 500 jobs of
100 records took 26.9 s before and 27.5 s after, eight runs of 50 jobs 12.2 s and 13.7 s (one
measurement each, on a shared machine).

## In isolation

Measured on the component against a private PostgreSQL, a local HTTP server or a fake
Elasticsearch / Kafka producer:

| failure | before | after |
|---|---|---|
| PostgreSQL stalls for 40 s, 25 open runs | 15 failed for good | 0 failed |
| PostgreSQL restarts during planning | 3 of 3 `running` for ever | 3 of 3 `failed`, with the reason |
| `next()` finds nothing in a step, Python 3.11 | job hangs, worker held | job fails at once |
| pipeline code calls `sys.exit()` | worker dies, the next one takes the job | job fails, next job runs |
| database away 2 s at a job's claim, 5 records | 6 sends | 5 sends |
| token per record, server sets a session cookie | 20 of 20 records in the wrong account | 0 |
| answer cut off after a 200, 10 records | 30 writes, job failed | 10 writes |
| 1000 records, 10 answered 503 once | job failed after 54 records | 1000 written |
| one oversized Kafka message among 1000, 3 deliveries | 2997 messages, job failed | none, job failed |
| one of 5 Elasticsearch shards lost, 1000 documents | 100–200 missing, run `completed` | affected jobs fail and can be retried |
| local mode, `/pause` then `/resume` during a job | 24 writes of 16 records | 16 writes |
| two hosts' clocks 1–3 s apart | 29 times the rate | 99% of the rate |

## Known limits

- An unlimited run beside a rate-limited one can still hold it back, and many limited runs can
  hold all the workers: they share one topic (`docs/features/record-rate-in-flight.toml`).
- With `enable_duplicate_records = False`, a run whose records are claimed by another run that
  then fails ends `deduplicated` without sending them; retrying the failed run sends them.
- `GET /executions/{id}/jobs` without `limit` still returns every job.
