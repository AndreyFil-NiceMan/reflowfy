# Record rate limit: benchmark (2026-12-20, re-run on six partitions)

`scripts/bench_record_rate.py` on the distributed dev stack (`./scripts/e2e_dev.sh up
--distributed`: Kafka, six workers, one per `reflow.jobs` partition), pipelines
`tests/e2e_distributed/pipelines/dist_rr_bench_pipelines.py`, records landing on the
delivery-ledger sink (or a Kafka topic), which timestamps every arrival.

Each scenario checks, from the arrivals:

- **achieved**: records per minute after the first second's burst (what the bucket held);
  it must be at least 80% of the limit;
- **max in 1 s / 10 s**: the most records in any window, against what the limit allows there:
  `rate·T + capacity + workers × lease` (capacity: a second's worth; a lease: up to 100
  tokens a worker may hold);
- every record arrived exactly once (duplicates, missing), and the run ended `completed`.

| Scenario | Shape | Limit /min | Records | Achieved /min | Max 1 s (seen / allowed) | Max 10 s | Dup | Missing |
|---|---|---|---|---|---|---|---|---|
| per_record_600 | per_record | 600 | 200 | 599.9 | 11 / 80 | 102 / 170 | 0 | 0 |
| per_record_60_low | per_record | 60 | 25 | 59.5 | 1 / 8 | 10 / 17 | 0 | 0 |
| per_record_6000 | per_record | 6000 | 2000 | 6329.9 | 199 / 800 | 1100 / 1700 | 0 | 0 |
| per_record_30000 | per_record | 30000 | 6000 | 27805.8 | 548 / 1600 | 5023 / 6100 | 0 | 0 |
| one_record_jobs | per_record | 600 | 150 | 619.0 | 16 / 80 | 109 / 170 | 0 | 0 |
| big_jobs | per_record | 600 | 200 | 599.3 | 11 / 80 | 101 / 170 | 0 | 0 |
| one_long_job_parked | per_record | 600 | 600 | 599.7 | 14 / 80 | 101 / 170 | 0 | 0 |
| long_jobs_beside_a_free_run | per_record | 600 | 600 | 599.4 | 13 / 80 | 103 / 170 | 0 | 0 |
| batch_destination | batch | 600 | 200 | 552.5 | 20 / 80 | 100 / 170 | 0 | 0 |
| fan_out_two_tokens | fan_out | 600 | 200 | 599.6 | 12 / 80 | 101 / 170 | 0 | 0 |
| router | router | 600 | 200 | 599.7 | 12 / 80 | 101 / 170 | 0 | 0 |
| retries_do_not_pay_twice | retry_records | 600 | 200 | 616.2 | 26 / 80 | 107 / 170 | 0 | 0 |
| slow_transformation | slow_step | 600 | 200 | 602.2 | 13 / 80 | 102 / 170 | 0 | 0 |
| kafka | kafka | 1200 | 400 | 1268.1 | 40 / 160 | 220 / 340 | 0 | 0 |
| push_pipeline | push | 600 | 200 | 602.3 | 11 / 80 | 101 / 170 | 0 | 0 |
| with_job_rate_limit | per_record | 600 | 200 | 598.5 | 11 / 80 | 101 / 170 | 0 | 0 |
| raised_mid_run | per_record | 1800 | 300 | 1808.2 | 31 / 240 | 231 / 510 | 0 | 0 |
| beside_a_free_run | per_record | 600 | 300 | 601.6 | 13 / 80 | 101 / 170 | 0 | 0 |
| lowered_mid_run | per_record | 300 | 600 | 299.7 | 6 / 40 | 51 / 85 | 0 | 0 |
| worker_restarted_mid_run | per_record | 600 | 300 | 600.9 | 13 / 80 | 102 / 170 | 0 | 0 |
| three_limited_runs_at_once | per_record | 600 | 200 | 548.6 | 19 / 80 | 109 / 170 | 0 | 0 |

What each adds: `per_record_*` one request per record, from 60 to 30 000 a minute;
`one_record_jobs` / `big_jobs` job sizes 1 and 200; `batch_destination` a destination of
the user's own sending a job at once (a token per record, then one send); `fan_out_two_tokens`
two destinations per record (two tokens: 300 records a minute to each); `router` a
`@destination(per_record=True)`; `retries_do_not_pay_twice` a third of the records fail once
and are retried inside the send (the limit is not paid again); `slow_transformation` 50 ms per
record before the send; `kafka` a Kafka topic (paced slices); `push_pipeline` pushed records;
`with_job_rate_limit` 120 jobs a minute as well; `raised_mid_run` / `lowered_mid_run`
`PATCH …/rate-limit` 300 → 1800 and 1800 → 300 while sending (judged on what arrived a second
after the change); `beside_a_free_run` an unlimited run of 120 records started while the
limited one sends finished in 4.1 s, while the limited one was still running (before the
in-flight cap, it queued behind the limited run's jobs); `worker_restarted_mid_run` a worker
gets SIGTERM mid-run (a rolling deploy): it drains its job, nothing is lost or sent twice, the
rate holds; `three_limited_runs_at_once` three runs at 600 a minute each on the six workers:
each held its bound and reached 549 a minute (91%; 484–600 over five runs), since each keeps
only a couple of jobs in flight and the pool is shared. `one_long_job_parked` /
`long_jobs_beside_a_free_run`: jobs longer than `RECORD_RATE_PARK_SECONDS` (10 s on this stack)
sent in slices and parked between them; the rate does not notice.

**Check the partitions first.** A run of this table on a stack whose `reflow.jobs` had one
partition, not six, gave `per_record_30000` about 18 000, `batch_destination` 394–548 and
`three_limited_runs_at_once` 265–466: the worker that holds the one partition runs every job, one
at a time, and the other five sit idle. `e2e_dev.sh up` started the workers before it created the
topics, so the broker auto-created `reflow.jobs` with one partition and the create step found it
present (`e2e_dev.sh test` resets the topics, so the tests were not affected).
`scripts/e2e_kafka.py create` now adds the partitions a topic is short of. The same holds in
production: workers beyond the topic's partition count take no jobs. Sending each job to the
partition with the fewest jobs in flight instead of a random one was tried here and measured no
better than random on six partitions (batch 596 vs 583–588, three runs 484–601 vs 488–600), so
it was not kept.

## reflowfy test

Until this change `reflowfy test` ignored both limits: a pipeline with
`record_rate_limit = 600` tried locally sent everything at once. Now (30 records, three jobs of
10, `console_destination`):

| Run | Total time | Waited for the limit |
|---|---|---|
| `record_rate_limit = 600` | 3.9 s | 2.9 s (1 token at the start, then 10 a second) |
| `--record-rate-limit 1200` | 2.3 s | 1.45 s |
| `--record-rate-limit 0` | 1.0 s | none |

Run it again: `uv run python scripts/bench_record_rate.py [--only a,b] > out.jsonl`
(exit 1 when any scenario breaks a bound, loses or duplicates a record, or misses 80% of its
rate). Results: `record-rate.results.jsonl`.
