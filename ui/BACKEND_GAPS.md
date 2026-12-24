# What reflowfy needs for the UI

> **Update 2026-12-16: P0 is done** (`docs/features/ui-gateway.toml`).
> - The api forwards the manager's routes (`reflowfy/api/manager_proxy.py`, an allow-list).
> - The manager has `GET /executions`.
> - `GET /pipelines` redacts `config` and adds `description` and `kind`.
> - `GET /config` exists.
> - The api serves a built UI from `REFLOWFY_UI_DIR` at `/ui`, with a strict CSP.
> - `/auth/check` was not added: the sign-in page reads `GET /config`, which needs the token.
>
> P1 and later below are still open.
>
> **Update 2026-12-17: the UI is wired to the API** (`ui/src/api/client.ts`, `live.ts`).
> - At start the console calls `GET /config`. An answer (or a 401) means an API is behind the
>   page: it polls `/executions` every 3 s, and `/pipelines`, `/schedules`, `/dlq/jobs` and
>   `/archive/jobs` every 15 s. An open execution polls `/executions/{id}/stats` every 2 s, and
>   its jobs and errors come from `…/jobs` and `…/errors`. With no API it runs on the mock.
> - Every action calls its real route: cancel, pause, resume, retry-failed, force-fail, the
>   typed run route, schedule pause/resume, and DLQ schedule/dispatch/cancel.
> - What the P1 list names still shows as missing in live mode rather than being invented:
>   per-step records in/out, the DLQ `reason` (done since, see the DLQ below), and a pipeline's
>   source and destination.
>
> **Update 2026-12-17: execution mode and record totals are done.**
> - `executions.mode` is set by the planner, `local` or `distributed`, and logged as
>   `execution_mode`.
> - `records_in/out/skipped/deduplicated` are added by the worker in the commit that finishes
>   each completed or deduplicated job. A failed job is not counted. Rows from before the
>   columns stay NULL, and the UI shows — for them.
> - The row (`GET /executions`) and `/stats` carry both, plus `plan_complete`.
> - `npm run dev` proxies those routes to `REFLOWFY_API_URL` (default `http://localhost:8003`,
>   the e2e stack).

This audit compares every screen in the mock UI with what the services expose today. It
checks routes, fields and stored data. It was written on 2026-12-16 against this branch's
`reflowfy/`.

Each change listed here is a change under `reflowfy/`. That means each one goes through the
feature gates (unit, e2e, distributed, review) and needs its own `docs/features/*.toml`.

## The blocker: the api does not forward the manager

The UI is served from the api, so it can only call the api. The api exposes these routes:

| api route | what it does |
|---|---|
| `GET /health`, `GET /metrics` | the api itself |
| `GET /pipelines` | name, folder, run_path, transformations, runtime_parameters, rate_limit |
| `POST /pipelines/<folder>/<name>/run` | starts a run |
| `GET /executions/{id}/status` | a short summary, built from the manager's `/stats` |
| `GET/POST /schedules…` | forwarded: list, per pipeline, pause, resume |

None of these manager routes are reachable through the api:

- `/executions/{id}/jobs`
- `/executions/{id}/errors`
- `/executions/{id}/stats`
- `/executions/{id}/cancel`, `/pause`, `/resume`, `/retry-failed`
- `PATCH /executions/{id}/state`
- `/pipelines/{name}`
- `/schedules/{p}/stats`
- `/dlq/*`
- `/stats/*`
- `/archive/*`

**Work (P0).** Add one forwarding router to the api, `api/manager_proxy.py`, modelled on
`api/schedule_routes.py`:

- It sends the bearer token.
- It passes 404, 409 and 422 through, and answers 502 when the manager cannot be reached.
- It covers an explicit allow-list of the routes above. It never forwards everything blindly.
- It logs the route template, never request values.

## Screen by screen

Legend: ✅ exists · 🟡 exists, needs fields or changes · ❌ missing.

### Sign-in and shell

| Needs | Today | Work |
|---|---|---|
| Check a token | 🟡 `REFLOWFY_API_TOKEN` guards every route | Add `GET /auth/check`, which returns 200 or 401 and is guarded like the other routes. The sign-in page calls it. |
| Serve the UI | ✅ done 2026-12-18 | The wheel ships the build (`reflowfy/ui_dist`, from `scripts/build_ui.sh`) and the api serves it at `/ui` with a strict CSP; `REFLOWFY_UI_DIR` overrides it, `none` turns it off. The release workflow must run `scripts/build_ui.sh` before `python -m build`. |
| CORS | ✅ | Same origin, so CORS is not used. |

### Overview

| Panel | Needs | Today | Work |
|---|---|---|---|
| Services strip | api, manager, Postgres, Kafka, workers, each ok/degraded/down | 🟡 the manager's `/health` reports `healthy`, `degraded` or `starting`, plus `failed_components` | ❌ Add `GET /system/health`, which aggregates: api, manager health, a Postgres ping, and in distributed mode a Kafka metadata call. |
| Workers online/busy | Live worker count | ❌ workers write nothing per worker | Workers heartbeat into a `workers` table (id, host, started_at, last_seen, current_job_id). The manager counts rows with `last_seen < 60 s`. |
| Run timeline (6 h) | Executions in a time window: start, end, state | ❌ no list route | `GET /executions` (see Executions). |
| Scheduled ticks | Next fire times per schedule | ✅ | `GET /schedules?upcoming=N` (at most 20): `upcoming_runs`, next_run_at first; none while paused or no longer declared. |
| Now running | Running executions with progress, mode and rate | 🟡 `/stats` exists for one execution | `GET /executions?state=running` with the summary fields below. |
| Next scheduled runs | ✅ `next_run_at`, `paused` | — | — |
| Recently finished | Terminal executions, newest first | ❌ | `GET /executions?state=completed,failed,cancelled&limit=10` |
| Jobs and records in the last 24 h, throughput | Counts by hour | ✅ `/stats/overview?since=` adds `hourly` (jobs by outcome, records in/out per hour), over `idx_jobs_completed_at`; at most 31 days back | — |
| Failures by type | Group by `error_type` | ✅ `GET /stats/errors?since=&pipeline=&error_type=` | — |

### Pipelines and pipeline detail

The manager's `GET /pipelines` returns `pipeline.to_dict()`:

- name, parameters, rate_limit, transformations (names only)
- enable_duplicate_records, job_retry, dedup_key, schedules
- `config`, **unredacted**

| Needs | Today | Work |
|---|---|---|
| Redacted config | ❌ `config` can hold credentials | **P0 security.** Pass `config` through `redact_row` before it is returned, or drop it from the route. |
| folder, run_path | 🟡 the api has them, the manager does not | Move `pipeline_folder` into a shared place, or have the UI read the api's list. |
| `kind` (pull or push), `records_per_job` | ❌ | Add to `to_dict`. For a PushPipeline it already reports `type: "push"`. |
| Source and destination summary | ✅ | `steps`, `source` (`BaseSource.describe()`) and `destination` (the classes `define_destination` returns, None when it needs a run) in `GET /pipelines`; each job also stores `stats.destination_type`. |
| Step names with mode (batch, per_record, async) | 🟡 names only | `transformations: [{name, mode}]`. Steps are resolved per job, so a static guess comes from `get_transformation_names`; the real modes come from job stats `steps` (below). |
| Typed parameters with type, choices, default, description | 🟡 `parameters` exists | Check that `params_from_typeddict` emits `choices` for a `Literal`, and `description` from `Param(description=)`. |
| `has_end_hook` | ✅ | In `to_dict` (`AbstractPipeline.has_end_hook`). |
| Description | ❌ | The class docstring's first line. |
| Python source panel | ❌ (the mock builds it) | Leave this out of v1, or add `inspect.getsource` behind a flag. It exposes code, so it should be opt-in. |
| History: slowest steps, jobs per day, top errors | ❌ | These need data over time. On the live level, use `GET /pipelines/{name}/stats?since=7d` from Postgres jobs. The longer ranges are ClickHouse `/analytics/pipelines/{name}/*`. |

### Run pipeline

| Needs | Today | Work |
|---|---|---|
| Form from typed params | ✅ `runtime_parameters` on the api's `/pipelines` | — |
| Submit | ✅ `POST /pipelines/<folder>/<name>/run` | — |
| `rate_limit` and `record_rate_limit` overrides, `mode`, `run_reason` | ✅ query parameters of the run route (`run_reason`, since a pipeline may declare a `reason`) | — |
| Push records upload | ✅ `records` in the body | — |

### Executions list

| Needs | Today | Work |
|---|---|---|
| A paged list with filters: state, pipeline, range, text | ❌ | **P0.** `GET /executions?state=&pipeline=&since=&until=&q=&limit=&cursor=`, ordered by `created_at desc`, using a keyset cursor. Rows come from `public_row`. It needs an index on `(created_at)` and `(pipeline_name, created_at)`. |
| `mode` per execution | ✅ done 2026-12-17 | Add `executions.mode`, set from `/run`'s mode or `EXECUTION_MODE`. |
| `triggered_by`: api, schedule, dlq, pipeline_start or run_pipeline | ✅ | `executions.triggered_by` (`store.states.ExecutionTrigger`), set when the execution is created (`stage_execution` requires it; `/run` and `lifecycle.run_pipeline` pass theirs) and logged as `execution_created`. On the row, `/stats` and `GET /executions?triggered_by=` (comma-separated). NULL on older rows, where the UI still guesses from parent/schedule/DLQ. |
| `started_at` (planning done, first dispatch) | ✅ `executions.started_at`, set on the first `pending → running` | — |
| Records in, out, skipped, deduplicated totals | ✅ done 2026-12-17 (rollup at job completion) | Either roll them up at job completion (`UPDATE executions SET records_out = records_out + n` in the job's commit), or sum them in SQL on read. Recommend the rollup: it makes list rows cheap. |
| Range 7d/30d | live: as far back as Postgres keeps data | — |

### Execution detail

| Needs | Today | Work |
|---|---|---|
| Reason and both rate limits | ✅ `reason`, `rate_limit`, `record_rate_limit` on the row and `/stats`; the ClickHouse history has none of them | — |
| Send to the DLQ again | ✅ `/stats` `runtime_params`, credentials masked; a push run keeps only the number of its records | — |
| Header, state, params, hooks, parent, depth, children | ✅ `/executions/{id}/stats` (`child_pipelines`, `hooks`, `depth`) | Forward it through the api. |
| Pause, resume, cancel, retry failed, force-fail | ✅ manager routes | Forward them through the api. |
| Jobs by state, progress bar | ✅ | — |
| In flight and window (`in_flight` / `MAX_IN_FLIGHT_JOBS`) | ✅ `max_in_flight` in `/stats` | — |
| Checkpoints done/total | 🟡 `checkpoints` is reported | Check the shape against the mock (`checkpoints_total`, `checkpoints_done`). |
| `plan_complete` | ❌ not in `to_dict` | Add it. The UI shows "Planning…" while it is false. |
| Rate per minute sparkline | ✅ `jobs_per_minute` in `/stats`: jobs finished in each of the last 30 minutes, oldest first | — |
| Jobs table with state filter and paging | ✅ `/jobs?state=&limit=&offset=&compact=true` | The totals per state are `/stats`'s counts, so no count route. `compact=true` cuts every payload list past 20 items and names it in `_truncated`. |
| Errors tab, grouped | ✅ `/errors?group=error_type` | `{error_type, count, executions, pipelines, first_failed_at, last_failed_at, sample_job_id, sample_execution_id, sample_error_message}` |
| Job drawer: stats | ✅ | `stats.steps: [{name, mode, records_in, records_out, duration_ms, concurrency?, skip_reasons?}]`, one per applied step (`job_stats.step_entry`), beside `transformation_times`. Jobs from before it show times only. `stats.timeline: [{step, start_ms, duration_ms, mode?, records_in?, records_out?, failed?}]` adds the fetch, the duplicate check, the health check and the send, and says which step failed, with tracing off too. |
| Job drawer: `error_history[].at` | ✅ | Each entry carries `at` (the worker's clock, naive UTC). |
| Job drawer: `destination_type` | ✅ | In `JobStats`: the class, or a fan-out's chosen classes. |
| Job drawer: the reflow.jobs message | ✅ `job_payload`, redacted by `public_row`; the console asks for `compact=true` | — |
| Kibana link | ✅ `GET /config` `kibana_url` (`KIBANA_URL` on the API) | — |
| Trace waterfall | ✅ `GET /analytics/jobs/{id}/trace` (telemetry) | — |
| Lineage (parent and children) | ✅ `parent_execution_id`, `child_pipelines.runs` | — |

### Errors explorer

| Needs | Today | Work |
|---|---|---|
| Errors grouped across pipelines over a range, filter by pipeline and type | ❌ | Use `GET /stats/errors?since=&pipeline=&error_type=` from the Overview. On the live level this reads failed jobs in Postgres; for ranges past 7 days, it is ClickHouse `/analytics/errors`. |
| Sample traceback | ✅ `error_traceback` on the job (masked) | — |

### Schedules

| Needs | Today | Work |
|---|---|---|
| All schedules with cron, next run, paused, reason | ✅ `GET /schedules` | — |
| Last run's state | ✅ | `GET /schedules` adds `last_execution_state` with one outer join. |
| Last run time | ✅ `last_triggered_at` | The UI's `last_run_at` maps to it. |
| Description | ❌ | Add `description` to `ScheduledRun`, stored on the row. |
| Pause and resume | ✅ forwarded | — |
| Upcoming fire times | ✅ | `?upcoming=N` (see Overview). |

### DLQ (scheduled runs)

| Needs | Today | Work |
|---|---|---|
| List, filter by status and pipeline | ✅ `/dlq/jobs` | Forward it. |
| Detail, cancel, dispatch now, dispatch per pipeline | ✅ | Forward it. |
| Schedule new | ✅ `POST /dlq/schedule`: params, `rate_limit`, `record_rate_limit`, `reason` | — |
| Limits and reason on each row | ✅ `rate_limit`, `record_rate_limit`, `reason` on queued and archived rows; null is the pipeline's own | — |
| Archive | ✅ `/archive/jobs` | Forward it. |
| Field names | 🟡 `id` / `scheduled_at` / `error_message` versus the mock's `job_id` / `scheduled_for` / `error` | Rename on the UI side, not the backend. |

### System

| Needs | Today | Work |
|---|---|---|
| Processes: CPU, memory, dropped log lines | ✅ `GET /analytics/system` (telemetry) | — |
| Kafka lag per partition | ❌ | The manager reads consumer-group offsets with the aiokafka admin client, in distributed mode only. |
| ClickHouse sync streams | ❌ | ClickHouse phase 2: `/analytics/status`. |
| Degraded components | ✅ `failed_components` | — |

### Settings

| Needs | Today | Work |
|---|---|---|
| Which data levels are on (live, history, telemetry) | ❌ | `GET /config`, which returns `{version, mode, levels: {history: bool, telemetry: bool}, kibana_url, retention: {failed_hours, history_days}}`. |
| Token | ✅ kept in sessionStorage only | — |

## Order of work

1. **P0 — make the UI possible.**
   1. Redact `config` in the manager's `/pipelines`.
   2. The api forwarding router (an allow-list).
   3. `GET /executions` with filters and a keyset cursor.
   4. Serve `ui/dist` from the api with CSP and `GET /config`.
   5. `GET /auth/check`.
2. **P1 — fields the screens show.** Each item below is a column or a stats key with a migration.
   1. `executions.mode`, `trigger`, `started_at`, `plan_complete` in `to_dict`, the records rollup.
   2. `steps`, `destination_type` and the `error_history[].at` timestamp in `JobStats`.
   3. A `jobs.completed_at` index.
   4. `total` on `/jobs`, `group=error_type` on `/errors`, `max_in_flight` and a per-minute rate on `/stats`.
   5. Pipeline metadata: kind, records_per_job, has_end_hook, description, step modes, source `describe()`.
   6. `last_execution_state` on `GET /schedules`, plus `?upcoming=`.
3. **P2 — operations.**
   1. The workers heartbeat table.
   2. `GET /system/health`.
   3. Kafka lag.
   4. `/stats/overview?since=` with hourly buckets.
   5. `/stats/errors`.
4. **P3 — history and telemetry.** The ClickHouse `/analytics/*` routes and the trace waterfall,
   as `PLAN.md` §4 describes. The P1 items above double as that design's phase 1 prerequisites.

Until P0 lands, the UI can only show the pipeline list, the run form, schedules and a status
summary. Every other screen needs the forwarding router.
