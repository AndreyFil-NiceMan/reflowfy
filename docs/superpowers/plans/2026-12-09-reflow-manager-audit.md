# Plan: audit every ReflowManager feature for e2e / distributed coverage and bugs

Date: 2026-12-09. Branch: `claude/manager-audit` (from `main`).

## Method

For each feature, in the order below:
1. Read the code and its unit tests; look for bugs (wrong states, races, wrong numbers,
   unredacted output, a route that 500s on a reachable input).
2. List the cases a user can hit and check which `tests/e2e` (local mode) and
   `tests/e2e_distributed` (Kafka + real workers) tests cover each one.
3. Fix what is broken (unit test first), and add the missing e2e / distributed tests.
4. Every fix goes through the feature gates (`docs/features/manager-audit.toml`).

## Features, in order, and coverage before the audit

Counts are test files that call the feature (`grep` over tests/, pipelines excluded).

| # | Feature | Code | e2e | dist | Gap |
|---|---|---|---|---|---|
| 1 | `POST /run`, validation, `start.py` | app.py, start.py | many | many | — |
| 2 | Planning: plan lease, `plan_complete`, crash mid-plan | pipeline_runner.py, recovery.py | some | chaos | — |
| 3 | Dispatch loop: window, lease, sweep, redelivery | drive_loop.py, dispatcher.py | indirect | chaos | — |
| 4 | Execution control: cancel / pause / resume / PATCH state / retry-failed | app.py, execution.py | 1–3 | 4–5 | small e2e |
| 5 | Reads: `/executions/{id}/jobs`, `/errors`, `/stats` | app.py, stats_routes.py | many | 2–3 | — |
| 6 | Rate limit: resolution, per-execution bucket | rate_limiter.py | 5 | 6 | — |
| 7 | Lifecycle hooks, chaining, HookSweeper | lifecycle.py | yes | yes | — |
| 8 | `start_pipeline` poller | start_poller.py | 1 | 2 | — |
| 9 | DLQ: schedule, list, cancel, dispatch, scheduler | dlq_routes.py, dlq_scheduler.py | 1 | **0** | **dist** |
| 10 | Archive: `/archive/jobs` | schedule_routes.py | **0** | **0** | **both** |
| 11 | Cron schedules (+ pause, PR #136) | pipeline_scheduler.py | yes | yes (PR #136) | — |
| 12 | Dashboard stats: `/stats/overview`, `/stats/pipelines[/{name}]`, `/stats/failures`, `/stats/dlq` | stats_routes.py | **0** | **0** | **both** |
| 13 | Content-dedup sweeper | content_dedup_scheduler.py | indirect | 1 | — |
| 14 | `/health`, `/metrics`, auth, redaction | app.py, redaction.py | yes | some | — |

## Order of work

Gaps first, since they are where untested behaviour (and so bugs) is likeliest:
12 (dashboard stats) → 9/10 (DLQ + archive) → then a read-through of 1–8, 13, 14 for bugs,
adding tests where a case turns out uncovered.

## Findings

Each finding: what was wrong, the fix, and the tests (unit / e2e / distributed). Coverage
map: `docs/features/manager-audit.toml`.

| # | Finding | Fix | Tests |
|---|---------|-----|-------|
| B1 | A negative or zero `limit` (or a negative `offset`) on `/stats/pipelines/{name}`, `/stats/failures`, `/dlq/jobs` and `/archive/jobs` reached Postgres and answered **500**. | `Query(ge=1)` / `Query(ge=0)`: 422. | unit in each route's tests; `tests/e2e/test_stats_routes.py`; `tests/e2e_distributed/test_manager_routes.py` |
| B2 | `/run` with `rate_limit: -1` answered **202**, then the run failed in the background ("must be positive"), against the route's own rule that what can never run is refused up front. | `rate_limit: Field(None, ge=0)`: 422, no execution row. `0` stays "unlimited" (documented). | `test_manager_app_routes.py`; `tests/e2e/test_reflow_manager.py`; `TestRunValidation` (dist) |
| B3 | `/run` with any `mode` other than `"local"` (e.g. `"Local"`) silently ran **distributed**: on a local-only stack (Kafka `ignored:9092`) the run then failed in the background. | `mode: Literal["local", "distributed"]`: 422. The API front door already used a Literal. | same as B2 |
| B4 | `GET /executions/{id}/jobs` had no paging: every job row of a run (millions for a big ES run) in one response. The distributed suite's helper already sent `limit=100000`, silently ignored. Its order (`created_at` only) was not stable: a plan saves its jobs in bulk with equal timestamps. | Optional `limit` (>= 1) / `offset` (>= 0); order `created_at, job_id`. Without `limit` the answer is unchanged. | `test_manager_app_routes.py`; `TestExecutionJobsPaging` (e2e); `TestExecutionJobs` (dist, 23 jobs paged by 7) |

Coverage added where there was none:
- **Dashboard `/stats/*`** (0 e2e, 0 dist before): exact per-pipeline counts and the
  `recent_executions` order on a dedicated pipeline (`e2e_stats_test`), overview lower
  bounds, failures, 404 for an unknown pipeline; the same on a Kafka run.
- **`/archive/jobs`** (0 and 0): a DLQ job for a pipeline that is gone is retried, archived
  with its error, and shows in `/archive/jobs`, `/archive/jobs/{id}` and `/stats/dlq`.
- **DLQ over Kafka** (0 dist): manual dispatch of one job and of a pipeline's jobs (one
  execution per distinct params) delivers exactly once; a dispatched or cancelled job cannot
  be dispatched again; an unknown pipeline is refused when scheduled.

Checked and found as documented (no change): every finding in `docs/state-machines.md`
(F1–F5) is fixed in the code; `/retry-failed` reopening a cancelled run is the documented
`cancelled --> running` transition; a failed execution's `error_message` is empty when only
jobs failed (their errors are on `/executions/{id}/errors`); `/resume` of an unknown
execution answers 400 (pinned by an existing distributed test).

Not done in this pass: a read-through of the drive loop, recovery, lifecycle hooks and the
start poller beyond their existing e2e/dist tests (all present per the table above).
