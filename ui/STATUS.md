# Reflowfy UI: status (2026-12-22)

The plan is in [PLAN.md](PLAN.md) (UI plus ClickHouse, four backend phases and UI steps
U0–U7). [BACKEND_GAPS.md](BACKEND_GAPS.md) has each screen's needs field by field. This page
shows what is done and what is next. Branch: `ui-feature`, pushed and with every feature gate
passing.

## Done

| # | What | Where | Tested by |
|---|---|---|---|
| 1 | The console: every screen (Overview, Pipelines, Run, Executions, Execution detail, Errors, Schedules, DLQ, System, Settings, Sign-in) in the business look, with DESIGN.md (U0) | `ui/` | UI unit tests, Playwright demo tests |
| 2 | The API is the UI's only backend. It forwards an allow-list of manager routes (stats, jobs, actions, `/stats/*`, the DLQ, the archive) | `api/manager_proxy.py` | unit, e2e, distributed |
| 3 | `GET /executions`: filters for state, pipeline, since/until and triggered_by, limit/offset and a `before=` keyset cursor, newest first | manager `app.py`, `api/execution_routes.py` | unit, e2e, distributed |
| 4 | `GET /config` (version, auth, Kibana URL). Sign-in checks the token with it, and a 401 sends you back to sign-in (U2) | `api/app.py`, `ui/src/pages/SignIn.tsx` | unit, e2e, Playwright |
| 5 | Pipeline metadata: `config` and schedule params are redacted; `description`, `kind` (pull/push), folder and run_path | `core/abstract_pipeline.py`, `api/app.py` | unit, e2e, distributed |
| 6 | `executions.mode` (local or distributed), set by the planner | `pipeline_runner.py`, `execution.py` | unit, e2e, distributed |
| 7 | Records rollup on the execution (in, out, skipped, deduplicated) and `plan_complete` on the row | `worker/job_store.py`, `store/models.py` | unit, e2e, distributed |
| 8 | `executions.triggered_by` (api, schedule, dlq, pipeline_start, run_pipeline), a list filter and the `execution_created` log | `store/states.py`, `start.py`, the schedulers | unit, e2e, distributed |
| 9 | Per-step job stats: `stats.steps` with records in/out, mode, time, concurrency and skip reasons | `worker/job_stats.py` | unit, e2e, distributed |
| 10 | Live screens on the Postgres routes, polling (U3): runs, pause, resume, cancel, retry failed, push runs, schedules pause and resume, DLQ | `ui/src/api/live.ts` | Playwright live (32/32) |
| 11 | The console is built into the wheel and served at `/ui` under a strict CSP (U7) | `api/ui.py`, `scripts/build_ui.sh` | unit, e2e, distributed, Playwright |
| 12 | UI tests: 300 unit tests (vitest), 35 browser tests (Playwright, demo and live) | `ui/tests/` | — |
| 13 | `executions.started_at`: the first move to `running`, kept by resume and `/retry-failed`; the header times the run from it | `reflow_manager/execution.py`, `ui/src/components/ExecutionPanel.tsx` | unit, e2e, distributed, Playwright |
| 14 | The run's window and rate: `max_in_flight` and `jobs_per_minute` in `/executions/{id}/stats`; `/jobs?compact=true` (payload lists cut to 20, named in `_truncated`; the totals per state come from `/stats`, so no count route); `/errors?group=error_type`; `GET /stats/errors` and `/stats/overview?since=` with hourly buckets over a new `jobs.completed_at` index. Overview and Errors read the last 24 h from them | `reflow_manager/job_history.py`, `stats_routes.py`, `ui/src/api/live.ts` | unit, e2e, distributed, Playwright |
| 15 | What a job did: `stats.destination_type` (the class it sent to; a fan-out's chosen classes) and an `at` time on each `error_history` entry. The job drawer shows both | `worker/job_stats.py`, `worker/job_store.py` | unit, e2e, distributed |
| 16 | What a pipeline is, without a run: `steps` (name and sync/async/per_record), `source` (`BaseSource.describe()`: type and settings, credentials masked; a push pipeline's pushed records), `destination` (the classes `define_destination` returns), `has_end_hook`. The pipeline page's source → steps → destination card reads them | `core/abstract_pipeline.py`, `sources/base.py` | unit, e2e, distributed |
| 17 | `GET /schedules`: `last_execution_state` on every row (one join) and `?upcoming=N` (at most 20) for the next fire times; the Schedules board lists them | `reflow_manager/schedule_routes.py`, `api/schedule_routes.py` | unit, e2e, distributed |
| 18 | Platform health: each worker writes its own `worker_processes` row (partitions, job in hand, counts) every 10 s; `GET /system/health` reports manager, Postgres, Kafka lag per partition and the workers (online, stale, stopped, partitions no worker holds). The System page lists the workers; the Overview strip shows every part | `worker/presence.py`, `reflow_manager/system_health.py`, `ui/src/pages/System.tsx` | unit, e2e, distributed, Playwright |
| 19 | History housekeeping (the ClickHouse prerequisites): `completed_at` on jobs and executions is the database's UTC clock, not the writer's; `pipeline_starts.updated_at` moves on every status change (indexed); runs with a failed job are kept `FAILED_EXECUTION_RETENTION_HOURS` (168) so `/retry-failed` still has their jobs, and a purged run's child-run requests go with it; log lines carry ECS `trace.id` / `span.id` | `store/db_clock.py`, `reflow_manager/content_dedup_scheduler.py`, `observability/context.py` | unit, e2e, distributed |
| 20 | The Executions page asks the manager for each page: the state, pipeline, trigger and range filters go to `GET /executions`, Next pages on its `before=` cursor (Previous goes back exactly; a link to a later page goes back to the newest), so a page is 15 rows whatever the history holds. The text box and the column sort work on the page shown; the state buttons no longer show counts (nothing counts them server-side) | `ui/src/api/store.ts` (`useExecutionPage`), `executionQuery.ts`, `ui/src/pages/Executions.tsx` | UI unit, Playwright live |
| 21 | Typed answers (U1): `reflowfy/contracts` models every JSON object the console reads; the manager's routes declare them (each answer checked when made, a state outside `store.states` refused) and the API's routes document them. `scripts/gen_console_types.py` writes `ui/src/api/schema.ts` from the API's OpenAPI document; `client.ts` `call('GET /path', …)` and `live.ts` read it, so a backend shape change fails `npm run build`, and a stale file fails a unit test. The UI unit tests are type-checked too | `reflowfy/contracts/`, `scripts/gen_console_types.py`, `ui/src/api/` | unit, e2e, distributed, UI unit, Playwright |
| 22 | History sync (ClickHouse phase 2, T1): with `ANALYTICS_ENABLED` the manager copies every ended execution, job outcome, step and child-run request to the customer's ClickHouse (one sync per deployment by a lease; watermark + overlap; a batch re-sent after a crash carries its dedup token, so each job is stored once). The purge keeps a run until it is copied (at most 72 h more); `/retry-failed` answers 409 until the run's failures are copied (`?force=true` to go anyway). `reflowfy analytics init` / `status` make and check the tables; Helm and compose wire it. Also fixed on the way: a rate change racing the run's start (a 500), and a standing-by drive loop taking a cancelled run's stale lease | `reflow_manager/analytics_sync.py`, `analytics/`, `cli/commands/analytics_cmd.py`, `content_dedup_scheduler.py` | unit, e2e, distributed |
| 23 | History read back (ClickHouse phase 3): `/analytics/*` on the manager, forwarded by the API. Overview, per-pipeline runs, jobs over time, errors, steps, skip reasons, the run list (live rows from Postgres merged with history), one run's breakdown, jobs and child runs, one job's attempts, and `/analytics/status` (how far the sync is, its last failure). Fixed statements with server-side parameters, bounded ranges and pages, a SELECT-only query user; off is a 404, ClickHouse down a 503 | `analytics/queries.py`, `reflow_manager/analytics_routes.py`, `contracts/analytics.py`, `api/manager_proxy.py` | unit, e2e, distributed |
| 24 | History in the console (U4): with `/analytics/status` answering, the rail says how far the sync is, the range pickers go as far back as the deployment keeps, Errors and a pipeline's days, steps and errors read `/analytics/pipelines/*`, the Executions list reads `/analytics/executions` (live and history rows, one cursor), System lists the sync's streams and its last failure, and a run Postgres no longer holds opens from history (its jobs by outcome, no actions). For that, a run's row from `/analytics/executions` now carries its job and record counts | `ui/src/api/history.ts`, `useHistory.ts`, `ui/src/components/PastRun.tsx`, `analytics/queries.py` | unit, e2e, distributed, UI unit |
| 25 | Telemetry (ClickHouse phase 4b): an OpenTelemetry collector (compose profile `telemetry`, Helm `telemetry.enabled`) writes spans and scraped metrics to ClickHouse; `GET /analytics/jobs/{id}/trace` answers a job's span tree (and its failed runs'), `GET /analytics/system` CPU, memory and dropped log lines per process | `analytics/telemetry.py`, `analytics/telemetry_queries.py`, `reflow_manager/analytics_routes.py`, `templates/otel-collector.yaml` |
| 26 | Telemetry in the console (U5): a job's drawer draws its trace (each step's bar, retries and failed records, and the failed run of a retried job), System lists each process's CPU, memory and dropped log lines, and "View logs in Kibana" opens Discover on the run's or job's lines over the time it ran, when `KIBANA_URL` is set (Helm `observability.kibanaUrl`, compose `.env`). The drawer's made-up "Worker log" is only in the demo now | `ui/src/components/JobTrace.tsx`, `ui/src/lib/spans.ts`, `ui/src/pages/System.tsx`, `helm/`, `templates/` | UI unit, Playwright live, unit, e2e |
| 27 | The rest of the history panels: the Overview adds up every pipeline's jobs over 24 h, 7 or 30 days (success rate, failed attempts, records, the pipelines that failed most), the Pipelines list shows each one's success rate and p95 job time over 7 days (one read), and a job of a run Postgres no longer holds opens in the same drawer as a live one: each finished attempt, its errors, steps and trace | `ui/src/api/history.ts`, `ui/src/components/JobDetail.tsx`, `ui/src/pages/` (`Overview`, `Pipelines`), `ui/src/components/PastRun.tsx` | UI unit, Playwright live |
| 28 | Live updates (U6): the manager's `GET /events` streams the executions as they change (one read a second for all consoles, only while one watches), the API passes it on, the console follows it over one stream per tab and polls when it is gone. The Settings page's "Live refresh" choice, which did nothing, is removed | `reflow_manager/live_feed.py`, `api/event_routes.py`, `core/serving.py`, `ui/src/api/events.ts`, `store.ts` | unit, e2e, distributed, UI unit, Playwright live |
| 29 | An interactive guide in the console: four lessons that point at the real controls, page by page, offered once and always in the sidebar | `ui/src/lib/guide.ts`, `ui/src/components/Guide.tsx` | UI unit, Playwright demo |
| 30 | Run controls: a run is started with a record rate limit and an optional reason; an execution can be sent to the DLQ with changed parameters, limits and reason; the drawer from the right is resizable (dragged, by keyboard, or expanded) and remembers its width; the clock is gone from the sidebar | `ui/src/components/overlays.tsx`, `Shell.tsx`, `ui/src/pages/` (`RunPipeline`, `Dlq`), `ui/src/components/ExecutionPanel.tsx`, `reflow_manager/`, `api/routes.py` | unit, e2e, distributed, UI unit, Playwright |

## Waiting on you

The UI CI job was skipped at your request: the UI tests are run by hand (`cd ui && npx vitest run`, then Playwright).

| What | Why | Where |
|---|---|---|
| Add `./scripts/build_ui.sh` (and Node 22) before `python -m build` in the release workflow | Without it a released wheel has no `/ui` (the API logs `ui_not_served`, reason `not_bundled`). I may not edit workflows | snippet: `/tmp/claude-0/s/703330191690/scratchpad/release-ui-step.yml` |
| Decide whether the `.claude/` Impeccable skill files (about 17k lines) stay on this branch | The reviewer flagged them as unrelated to the gateway; they could go in their own change | `.claude/skills/impeccable/`, `.claude/agents/impeccable-*` |

## Next: phase 1 is done

Every phase-1 item is in the table above, ClickHouse phase 2 (row 22), phase 3 (row 23) the console's history panels (U4, row 24) and its telemetry (U5, row 26). The history panels are complete with row 27. Live updates (U6) are row 28. Next: bring `main` in and merge `ui-feature`.

## Later: ClickHouse phases

| Phase | What | UI step |
|---|---|---|
| 2 | History sync from Postgres to ClickHouse (T1): **done**, row 22 | — |
| 3 | `/analytics/*` on the API: slowest steps, jobs per day, top errors over 7/30 days | U4: **done**, row 24 |
| 4 | Collector and traces (T2): **done**, row 25 | U5: **done**, row 26 |
| 5 | The Overview is one zoomable timeline: any time range (drag, Ctrl + scroll, quick or exact ranges, undo), jobs finished over time against the period before, each pipeline's failures and success, when a running run should finish, a run's details beside the page, and the range's errors. Service health stays on System only | `ui/src/pages/Overview.tsx`, `ui/src/components/RunTimeline.tsx`, `ui/src/lib/timeline.ts`, `ui/src/api/runs.ts` | UI unit, Playwright demo and live |
| — | Live updates (SSE): **done**, row 28 | U6: **done** |

## Known gaps (from reviews)

Fixed at the cause (this change):

- Indexes an upgrade adds are built with `CREATE INDEX CONCURRENTLY`, outside a transaction, so
  writes go on while they build. They are built on a background thread, so the manager answers
  its probes meanwhile, by one manager at a time. An index left INVALID by a build that died is
  dropped and built again, and a build that fails is left for the next start.
- `GET /pipelines` called every pipeline's own hooks on each console poll, on the event loop.
  The description is now worked out once per pipeline per process, and the pipeline routes run
  in FastAPI's threadpool.
- A long list deep in a source's settings (ids bound in `params`) was returned in full. Any
  list past 20 items is shown by its length.
- A push pipeline whose steps read the job's `pushed_records` listed no steps (since batch 2):
  the steps were described with no params, apart from the source and destination. All three
  now come from one `describe_params()`, which a push pipeline extends with an empty share.
- The manager's `/pipelines` redaction has a direct test.
- The distributed schedule-board check could pass with nothing to check. It now asserts on
  `dist_scheduled`'s own row, paused and resumed.
- The Errors and Overview pages showed the last catalog poll's 24 hours, up to 15 s old. They
  read them again when opened.

Open, too large for this change:

- Every finished job updates its execution row (the records rollup), in the commit that
  finishes the job. On a large distributed run, workers finishing jobs of one execution queue
  on that row lock, and so does the drive loop's heartbeat. The fix is to move the rollup out
  of the job's commit. The drive loop could add the counts of the jobs finished since its last
  pass, or the totals could be read from the jobs when asked. Either way, the list, stats and
  finalize paths change how they read totals. Not done, and no benchmark measures the cost yet.
- `executions.parent_execution_id` has two identical indexes on a database created by a recent
  version: the model's `index=True` (`ix_…`, made by `create_all`) and the migration's
  `idx_…`, for databases where the column was added later. Older than this branch. The fix is
  one name for both; existing databases need one of the two dropped.
