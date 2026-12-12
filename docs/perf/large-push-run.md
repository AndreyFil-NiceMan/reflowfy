# A large push run and the manager's load on Postgres

**Problem.** A `PushPipeline` started from `/run` with ~200k records failed with Postgres errors
on the manager; started again, it worked.

**Cause.** `/run` stores the pushed records in `executions.runtime_params` (40 MB of JSON for
200k records). While planning and dispatching, the manager checked the execution's state about
once a second by loading the **whole row** (`get_execution`), and synced job counts the same way,
so each check had Postgres de-TOAST and send the whole push, and the manager JSON-decoded it.
At 200k records one load takes ~0.3–0.4 s. As soon as a load takes longer than the one-second
check interval, the check runs **on every job sent**, and the load stops growing linearly. The
measurements below show that cliff at 400k on a local Postgres. A slower database, network or a
busier server reaches it sooner, which fits failures at 200k. On top of that:

- after planning, `total_batches` was written into every saved job with `jsonb_set` over the whole
  plan: Postgres read and rewrote every pushed record a second time;
- every job sent cost three round trips (two UPDATEs and a commit);
- the planner spent most of its CPU checking every record of every job for literal credentials
  (`literal_secret_fields` redacted and compared whole configs).

## What changed

| Fix | Where |
|---|---|
| `runtime_params` is a deferred column; the state check is a one-column query (`get_state`); counts and totals are single UPDATEs; no double read after a state change | `store/models.py`, `reflow_manager/execution.py`, `drive_loop._execution_state` |
| `total_batches` is added to each job's message when it is sent (counted once per execution), not written into every saved job | `drive_loop._with_total_batches`, `JobManager.count_batches`; `bulk_set_total_batches` removed |
| Jobs sent are marked `dispatched` in groups (100, or at the first send after a second; always before the send call returns) | `JobManager.mark_jobs_dispatched`, `drive_loop._send_jobs` |
| Planning CPU: the literal-credential check skips a field with no credential-named key and no `://` below it (same answers, tested against the full comparison); scalar fast path in `encode_secret_refs` / `to_json_safe` | `core/secrets.py`, `core/serialization.py` |

## How it was measured

`scripts/bench_large_push.py` runs the real `PipelineRunner` (planning + the dispatch loop)
against a real PostgreSQL 16, with the execution row created the way `/run` creates it. Workers
are simulated (each job "runs" for `--job-ms`, then is marked completed on its own connection),
so the numbers are the manager's own database work. Per phase it reports wall time, SQL
statements, **how many statements read `runtime_params`** (counted on the client), the TOAST data
Postgres had to read per table (`pg_statio_user_tables`) and the WAL it wrote.

"before" is `8f97875` (the base of this branch), run by the same script; raw results are in
`large-push-run.results.jsonl`. 100 records per job, records ~200 bytes each. TOAST MB counts
compressed 8 kB blocks served; a few MB on the "after" side with 0 loads come from Postgres
reporting the row's INSERT late (stats are flushed asynchronously).

### Scaling with the push size (`--job-ms 0`)

| records (jobs) | | plan s | drive s | `runtime_params` loads | `executions` TOAST read | `jobs` TOAST read | WAL | drive statements |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 20k (200) | before | 0.71 | 0.76 | 13 | 5.9 MB | 21.5 MB | 1.6 MB | 425 |
| | after | 0.22 | 0.20 | **0** | 0 | 6.9 MB | 0.9 MB | 27 |
| 100k (1 000) | before | 4.37 | 5.70 | 20 | 49.3 MB | 96.5 MB | 8.2 MB | 2 038 |
| | after | 1.30 | 1.02 | **0** | (4.5)* | 40.9 MB | 4.8 MB | 51 |
| **200k (2 000)** | before | 11.66 | 19.46 | 38 | 178.6 MB | 222.2 MB | 16.4 MB | 4 070 |
| | after | **2.41** | **2.06** | **0** | 0 | 69.6 MB | 9.3 MB | **87** |
| 400k (4 000) | before | 108.32 | 250.65 | 353 | **3 167 MB** | 487.3 MB | 33.8 MB | 8 540 |
| | after | 4.75 | 4.03 | **0** | 0 | 139.3 MB | 18.7 MB | 159 |

\* no statement read it (0 loads): the INSERT's late-reported stats.

Before: the `runtime_params` loads and bytes grow faster than the push (13 → 38 → 353 loads),
because a bigger push makes each load slower, which makes the run longer, which means more
once-a-second loads, until every job triggers one. After: none at any size, and time grows
linearly (2× records ≈ 2× time).

### With work in the jobs (200k records, `--job-ms 20`)

| | plan s | drive s | `runtime_params` loads | `executions` TOAST read | drive statements |
|---|---:|---:|---:|---:|---:|
| before | 11.05 | 92.30 | 111 | 504.5 MB | 4 219 |
| after | 2.47 | **43.34** | **0** | (9.0)* | 215 |

The jobs themselves take 2 000 × 20 ms = 40 s. After the change the dispatch loop adds ~3 s
around that; before, it added 52 s, and Postgres served half a gigabyte of the same row while
the jobs ran. In a real deployment the jobs take longer, so the old loop kept reloading the row
for the whole run.

## Why this is at the floor (for this design)

- **Reads of the pushed records: 0.** None of the planner's or the loop's questions (state,
  counts, totals) needs them; they are read only where they are used (after step 2 below, only by
  an end-of-run hook).
- **Job payloads: written once, read once.** WAL on the plan is now one write of the plan (7.2 MB
  for 200k: the 40 MB compresses), half of before. During dispatch each payload is read exactly
  once, to be sent (20.5 MB = the 2 000 compressed payloads). A payload has to be written to be
  durable and read to be sent, so neither can go lower.
- **Statements: ~O(jobs / 100).** 87 for 2 000 jobs: 4 payload fetches of 500, 20 grouped marks,
  and the loop's per-pass heartbeat/state/count. Larger groups would save milliseconds and keep
  a sent job `pending` longer.
- **Manager CPU is linear.** At 200k the remaining 2.4 s of planning is one serialization of each
  record into its job (descriptor, JSON-safe copy, the literal-credential check) plus the INSERT.
  It could be made somewhat faster by merging those walks into one pass, but none of it repeats
  and none of it touches Postgres more than once.

## Step 2: the records are no longer stored on the execution

The first step left two costs, both from the full push being kept in `runtime_params`:
`/run` wrote it once (a second copy: the jobs carry the records too), and every route that
returns the execution (`/stats`, `/pause`, `/resume`, `/cancel`, `PATCH …/state`) loaded it,
ran the credential redaction over every record and sent it all back, on the manager's event
loop.

Now the execution row stores the params without `records`, plus `records_count`; the routes
show `runtime_params.records` as `{"count": n}`. The planner already received the records in
memory from whoever started the run. The list is kept, in the deferred `pushed_records` column,
only for a pipeline that defines an end-of-run hook: its hook still gets `params["records"]`.
A resumed push run uses the rate its plan saved instead of calling `define_rate_limit` with
params that no longer hold the records.

Measured at 200k records (`--job-ms 0`; before = the first step; raw lines in
`large-push-run.step2.results.jsonl`):

| | `/run` write: seconds | `/run` write: WAL MB | one `/stats` answer: seconds | `/stats` size MB |
|---|---:|---:|---:|---:|
| before | 0.82 | 4.7 | 3.22 | 40.5 |
| after | **0.01** | **0** | **0.01** | **< 0.01** |
| after, pipeline with an end-of-run hook | 0.82 | 4.7 | **0.01** | **< 0.01** |

Planning and dispatch are unchanged (2.4 s each, within noise). A pipeline with a hook pays the
one write it needs for the hook; nothing else reads that column.

What is left: `GET /executions/{id}/jobs` without `limit` returns every job with its records
(it pages with `limit`/`offset`), and the job rows themselves hold the records, which a job
needs to run.

Reproduce: start a Postgres, then
`BENCH_DATABASE_URL=postgresql://…/bench uv run python scripts/bench_large_push.py --records 200000`
(it drops and re-creates the tables in that database).
