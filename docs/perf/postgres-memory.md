# PostgreSQL memory: planning a large push and resuming parked jobs

**Problem.** A run of 200k records (200 per job) under a low `record_rate_limit` made
PostgreSQL's memory spike, while planning and while executing.

**Causes**, both the private memory of a single connection's server process:

1. Planning wrote up to `CHECKPOINT_BATCH_SIZE` (1000) jobs in one INSERT. A pushed job carries
   its records, so the statement was as large as the plan, and PostgreSQL needs about three
   times a statement's size to parse and run it. About a third stayed allocated in the pooled
   connection afterwards.
2. Each resume of a parked job selected its next records in SQL (`json_array_elements` + a
   sort). Every `parked_records->…` de-TOASTs the column again and every record is copied: about
   24 times the job's size, on every slice, on every worker resuming at once.

A backend killed for memory restarts the whole server, so *every* open query then fails: the
query named in the application's error is not necessarily the one that used the memory.

**Changes.** The planner also writes its buffer once it holds `PLAN_FLUSH_BYTES` (4 MiB)
(`pipeline_runner.py`; the batches reported as checkpoints are still counted in jobs, and
`plan_complete` logs `plan_bytes`). A resume reads the saved column as it is and slices it in the
worker (`parking.py`).

## Measured

PostgreSQL 16.16, `scripts/bench_pg_memory.py` (the real planner and the real parking read; peak
rise of the server process's `RssAnon`), jobs of 200 records:

| records × size | | plan: INSERTs | plan: peak MB | kept after | plan s | resume: peak MB | resume, chunks |
|---|---|---:|---:|---:|---:|---:|---:|
| 200k × 250 B | before | 1 | 143 | 92 | 4.5 | 1.6 | 0.6 |
| | after | 12 | **17** | 13 | 4.1 | **0.4** | 0.5 |
| 200k × 2 KB | before | 1 | 1 176 | 390 | 25.0 | 10.4 | 1.1 |
| | after | 100 | **13** | 4 | 25.2 | **1.5** | 1.0 |
| 20k × 20 KB | before | 1 | 1 206 | 403 | 25.5 | 96.5 | 3.5 |
| | after | 100 | **19** | 8 | 24.7 | **12.2** | 3.4 |

The planning peak no longer grows with the run. A resume still costs about three times the job
(plus the whole job over the network on every slice); [chunk storage](../parked-record-chunks.md)
bounds that by the chunk instead.

What is left: a job larger than 4 MiB is still one statement, and a `PushPipeline` that defines an
end-of-run hook still stores its whole pushed list as one value on the execution.
