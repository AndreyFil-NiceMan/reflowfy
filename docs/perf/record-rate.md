# Record rate limit: benchmark (2026-12-20)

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
| per_record_600 | per_record | 600 | 200 | 601.7 | 12 / 80 | 101 / 170 | 0 | 0 |
| per_record_60_low | per_record | 60 | 25 | 59.5 | 1 / 8 | 10 / 17 | 0 | 0 |
| per_record_6000 | per_record | 6000 | 2000 | 6326.4 | 200 / 800 | 1100 / 1700 | 0 | 0 |
| per_record_30000 | per_record | 30000 | 6000 | 28439.6 | 660 / 1600 | 5030 / 6100 | 0 | 0 |
| one_record_jobs | per_record | 600 | 150 | 615.1 | 19 / 80 | 109 / 170 | 0 | 0 |
| big_jobs | per_record | 600 | 200 | 598.8 | 12 / 80 | 101 / 170 | 0 | 0 |
| batch_destination | batch | 600 | 200 | 589.4 | 20 / 80 | 100 / 170 | 0 | 0 |
| fan_out_two_tokens | fan_out | 600 | 200 | 600.6 | 12 / 80 | 101 / 170 | 0 | 0 |
| router | router | 600 | 200 | 599.6 | 12 / 80 | 101 / 170 | 0 | 0 |
| retries_do_not_pay_twice | retry_records | 600 | 200 | 620.3 | 26 / 80 | 113 / 170 | 0 | 0 |
| slow_transformation | slow_step | 600 | 200 | 598.2 | 14 / 80 | 102 / 170 | 0 | 0 |
| push_pipeline | push | 600 | 200 | 602.8 | 11 / 80 | 101 / 170 | 0 | 0 |
| with_job_rate_limit | per_record | 600 | 200 | 602.7 | 16 / 80 | 106 / 170 | 0 | 0 |
| raised_mid_run | per_record | 1800 | 300 | 1814.3 | 51 / 240 | 230 / 510 | 0 | 0 |
| beside_a_free_run | per_record | 600 | 300 | 600.1 | 12 / 80 | 102 / 170 | 0 | 0 |
| kafka | kafka | 1200 | 400 | 1275.6 | 40 / 160 | 220 / 340 | 0 | 0 |
| lowered_mid_run | per_record | 300 | 600 | 300.1 | 6 / 40 | 51 / 85 | 0 | 0 |
| worker_restarted_mid_run | per_record | 600 | 300 | 600.7 | 12 / 80 | 102 / 170 | 0 | 0 |
| three_limited_runs_at_once | per_record | 600 | 200 | 537.5 | 19 / 80 | 109 / 170 | 0 | 0 |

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
each held its bound and reached 511–538 a minute (85–90%), since each keeps only a couple of
jobs in flight and the pool is shared.

## reflowfy test

Until this change `reflowfy test` ignored both limits: a pipeline with
`record_rate_limit = 600` tried locally sent everything at once. Now (30 records, three jobs of
10, `console_destination`):

| Run | Total time | Waited for the limit |
|---|---|---|
| `record_rate_limit = 600` | 3.9 s | 2.9 s (1 token at the start, then 10 a second) |
| `--record-rate-limit 1200` | 2.3 s | 1.45 s |
| `--record-rate-limit 0` | 1.0 s | none |

Run it again: `uv run python scripts/bench_record_rate.py [--only a,b] [--json out.jsonl]`
(exit 1 when any scenario breaks a bound, loses or duplicates a record, or misses 80% of its
rate). Results: `record-rate.results.jsonl`.
