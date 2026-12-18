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
>   per-step records in/out, the DLQ `reason`, and a pipeline's source and destination.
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
| Scheduled ticks | Next fire times per schedule | 🟡 `next_run_at` only | `GET /schedules?upcoming=N` returns the next N cron times. `croniter` is already a dependency. |
| Now running | Running executions with progress, mode and rate | 🟡 `/stats` exists for one execution | `GET /executions?state=running` with the summary fields below. |
| Next scheduled runs | ✅ `next_run_at`, `paused` | — | — |
| Recently finished | Terminal executions, newest first | ❌ | `GET /executions?state=completed,failed,cancelled&limit=10` |
| Jobs and records in the last 24 h, throughput | Counts by hour | 🟡 `/stats/overview` returns all-time totals only | Add `since=` to `/stats/overview`, plus records totals, plus hourly buckets from `jobs.completed_at`. This needs an index on `jobs.completed_at`, which is also ClickHouse prerequisite P1. |
| Failures by type | Group by `error_type` | ❌ `/stats/failures` lists failed executions only | `GET /stats/errors?since=` groups failed jobs by `stats->>'error_type'`, returning count and pipelines. |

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
| Source and destination summary | ❌ | Add `describe()` on `BaseSource`. A destination is only known per job, from `define_destination`, so for destinations this has two options: (a) an optional `describe_destination()` class attribute, or (b) read it from the last completed job's stats (`destination_type`). Recommend (b) plus a `destination_type` key in `JobStats`. |
| Step names with mode (batch, per_record, async) | 🟡 names only | `transformations: [{name, mode}]`. Steps are resolved per job, so a static guess comes from `get_transformation_names`; the real modes come from job stats `steps` (below). |
| Typed parameters with type, choices, default, description | 🟡 `parameters` exists | Check that `params_from_typeddict` emits `choices` for a `Literal`, and `description` from `Param(description=)`. |
| `has_end_hook` | ❌ | `lifecycle.defines_end_hook(pipeline)` already exists. Add it to `to_dict`. |
| Description | ❌ | The class docstring's first line. |
| Python source panel | ❌ (the mock builds it) | Leave this out of v1, or add `inspect.getsource` behind a flag. It exposes code, so it should be opt-in. |
| History: slowest steps, jobs per day, top errors | ❌ | These need data over time. On the live level, use `GET /pipelines/{name}/stats?since=7d` from Postgres jobs. The longer ranges are ClickHouse `/analytics/pipelines/{name}/*`. |

### Run pipeline

| Needs | Today | Work |
|---|---|---|
| Form from typed params | ✅ `runtime_parameters` on the api's `/pipelines` | — |
| Submit | ✅ `POST /pipelines/<folder>/<name>/run` | — |
| `rate_limit` override, `mode` | 🟡 check that the dynamic route accepts both | Make sure the run body schema documents both. |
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
| Header, state, params, hooks, parent, depth, children | ✅ `/executions/{id}/stats` (`child_pipelines`, `hooks`, `depth`) | Forward it through the api. |
| Pause, resume, cancel, retry failed, force-fail | ✅ manager routes | Forward them through the api. |
| Jobs by state, progress bar | ✅ | — |
| In flight and window (`in_flight` / `MAX_IN_FLIGHT_JOBS`) | 🟡 `jobs_dispatched + jobs_running` gives in-flight | Add `max_in_flight` to `/stats`. |
| Checkpoints done/total | 🟡 `checkpoints` is reported | Check the shape against the mock (`checkpoints_total`, `checkpoints_done`). |
| `plan_complete` | ❌ not in `to_dict` | Add it. The UI shows "Planning…" while it is false. |
| Rate per minute sparkline | ❌ there is no history | Compute it on read from `jobs.completed_at` in 1-minute buckets over the execution's life. This uses the same index as the Overview. |
| Jobs table with state filter and paging | 🟡 `/jobs?state=&limit=&offset=` | Add `total` to the response (`count(*)` with the same filter). Return the job row without the full `job_payload`, and add a `source_summary`. |
| Errors tab, grouped | 🟡 `/errors` lists each failed job | Add `?group=error_type`, returning `{error_type, message (first), count, first_seen, last_seen, sample_job_id}`. |
| Job drawer: stats | ✅ | `stats.steps: [{name, mode, records_in, records_out, duration_ms, concurrency?, skip_reasons?}]`, one per applied step (`job_stats.step_entry`), beside `transformation_times`. Jobs from before it show times only. |
| Job drawer: `error_history[].at` | 🟡 type and message only | Add a timestamp in `describe_error`. |
| Job drawer: `destination_type` | ❌ | Add it to `JobStats`. |
| Job drawer: the reflow.jobs message | 🟡 `job_payload` is in the row, redacted by `public_row` | A PushPipeline job holds its records. Cap the size (first N records plus a count) for the UI. |
| Worker log, Kibana link | ❌ | Only a link. `KIBANA_URL` (api env) goes in `GET /config` (see Settings), and the UI builds the query from `job_id`. |
| Trace waterfall | ❌ | ClickHouse T2. It needs `trace_id`/`trace_kept` in stats (JobSpanBuffer). |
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
| Last run's state | 🟡 only `/schedules/{pipeline}` adds `last_execution_state` | Add the same enrichment to `GET /schedules`, with one join and no N+1. |
| Last run time | ✅ `last_triggered_at` | The UI's `last_run_at` maps to it. |
| Description | ❌ | Add `description` to `ScheduledRun`, stored on the row. |
| Pause and resume | ✅ forwarded | — |
| Upcoming fire times | ❌ | `?upcoming=N` (see Overview). |

### DLQ (scheduled runs)

| Needs | Today | Work |
|---|---|---|
| List, filter by status and pipeline | ✅ `/dlq/jobs` | Forward it. |
| Detail, cancel, dispatch now, dispatch per pipeline | ✅ | Forward it. |
| Schedule new | ✅ `POST /dlq/schedule` | Forward it. |
| Archive | ✅ `/archive/jobs` | Forward it. |
| Field names | 🟡 `id` / `scheduled_at` / `error_message` versus the mock's `job_id` / `scheduled_for` / `reason` | Rename on the UI side, not the backend. |

### System

| Needs | Today | Work |
|---|---|---|
| Pods: role, host, version, uptime, current job, CPU and memory | ❌ | The workers table (see Overview) gives role, host, uptime, current job and version. CPU and memory come from `/metrics` scraping, so leave them out of v1 or read `process_*` from each service's Prometheus endpoint. |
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
