---
paths:
  - "reflowfy/api/**"
  - "reflowfy/contracts/**"
  - "ui/**"
  - "reflowfy/reflow_manager/*routes*.py"
  - "reflowfy/reflow_manager/job_history.py"
  - "reflowfy/reflow_manager/live_feed.py"
  - "reflowfy/core/serving.py"
---

# The API, what the web console reads, live updates

- **`reflowfy/api/`** — thin FastAPI front door that forwards run requests to the ReflowManager. It
  is the web UI's only backend (the manager stays internal): `manager_proxy.py` forwards an explicit
  allow-list (`FORWARDED`) of manager routes (execution stats/jobs/actions, `/stats/*`, the DLQ and
  archive) with the token, method, query and body; 400/404/409/422 pass through, anything else is a
  502 logged `manager_proxy_failed` with the route template only. A manager route the UI needs must
  be added to `FORWARDED` (`test_every_forwarded_route_exists_on_the_manager_with_its_answer_model`
  checks each exists and that `FORWARDED` names its `response_model`). `ui.py` serves the web
  console (`ui/`) at `/ui` with a strict CSP, open without the token (`api_auth.UI_PREFIX`): the
  copy built into the wheel (`reflowfy/ui_dist`, package data, filled by `scripts/build_ui.sh` — run
  it before `python -m build`, or the wheel has no `/ui`; `run_e2e_tests.sh` and `e2e_dev.sh up` do,
  so the e2e stack needs npm), else the folder `REFLOWFY_UI_DIR` names, and `none` turns it off
  (logs `ui_served` with `ui_source`, `ui_not_served` with `reason`); `reflowfy/ui_dist` is build
  output, not committed; `GET /config` (version, `auth`, `KIBANA_URL`) is what the UI's sign-in
  reads to check a token. The manager's `GET /executions` (a list, newest first and ties by id
  descending — the order of `idx_executions_created_at`; `state` comma-separated, `pipeline`,
  `since`/`until`, `limit`/`offset`, and `before=<execution_id>` for the page after that run, 422 if
  it names none) is forwarded by the API's `execution_routes.py`, not the proxy. What a list of runs
  is filtered and sorted by is `contracts/run_list.py`, read by `reflow_manager/run_filters.py` for
  every such route; a new filter goes in `RunFilters`, both stores' statements and `count_runs`
  (`/executions/counts`: each filter's counts leave out that filter itself). A run's jobs have
  their own in `reflow_manager/job_list.py` (`/executions/{id}/jobs`, `/jobs/counts`): records, time and
  error type are read from `stats`, half a second for a run of 200,000 jobs, so never
  ask for such a list on every live update. Failed jobs are looked
  up in `jobs`, as a row's counts are: the run's own count stays behind when jobs in hand fail after
  a cancel. An execution row
  carries `triggered_by` (`store.states.ExecutionTrigger`: `api` for `/run`, `schedule`, `dlq`,
  `pipeline_start`, `run_pipeline` from a hook; set at creation — `start.stage_execution` requires
  it — logged `execution_created`, filter `GET /executions?triggered_by=`; NULL on older rows),
  `mode` (`local`/`distributed`, set by the planner, log `execution_mode`), `started_at` (the first
  move to `running`, in `update_execution_state`'s CAS as `coalesce(started_at, now)`, so a resume
  or `/retry-failed` keeps it; NULL while pending; the console shows a run's start and length only
  through `startedAt`, `startOf`, `endOf` and `lengthOf` of `ui/src/lib/timeline.ts`, while lists are
  cut and paged by `created_at`, which the Started column of Executions shows) and `records_in/out/skipped/deduplicated`, which
  `JobStore._add_record_counts` adds in the commit that finishes each completed or deduplicated job
  (not a failed one: a retry would count it twice). They are NULL on rows from before the columns.
  The console's history reads come from `reflow_manager/job_history.py` (one grouped query each,
  over `jobs.completed_at`, indexes `idx_jobs_completed_at` and, for one execution,
  `idx_jobs_execution_completed_at`): `/executions/{id}/stats` carries `max_in_flight`
  (`drive_loop.MAX_IN_FLIGHT_JOBS`) and `jobs_per_minute` (jobs finished in each of the last 30
  minutes, oldest first), `/executions/{id}/jobs?compact=true` cuts every payload list past 20 items
  (`payload_preview`, the cut lists and their lengths in `job_payload._truncated`),
  `/executions/{id}/errors?group=error_type` and `GET /stats/errors?since=&pipeline=&error_type=`
  group failed jobs by `stats.error_type` (`error_groups`, sample message masked; `until=` ends the
  range and `parts=N` adds each group's `over_time`, `failures_over_time`), `GET
  /stats/timeline?since=&until=&step=` (`timeline`) counts the jobs finished in a range in all, per
  step, per pipeline and for the range as long before it, `/executions` and `/analytics/executions`
  take `active_since=` (still open or ended from then on: the runs of a range, however early they
  began), and `/stats/overview?since=` adds `hourly` (jobs by outcome and records in/out per hour);
  `since` is at most 31 days back (422). Each job's `stats` keeps `steps` (`job_stats.step_entry`:
  name, mode, records in/out, `duration_ms`, `concurrency`/`skip_reasons` when set) beside
  `transformation_times`. The UI (`ui/src/api/live.ts`) reads them.

`ui.py` gzips the console's text files itself (`GZIPPED_TYPES`; a font is compressed already), once
per file and in a thread, and keeps them by path, times and size, as `REFLOWFY_UI_DIR` can be replaced
under a running API. A range gets the plain file; the gzipped copy has the plain one's ETag made weak
(Starlette's 304 check ignores the `W/`). JSON answers from 4 KB on are gzipped by the route class
`GzippedRoute` (`api/gzipped.py`, the one owner of `takes_gzip`), which the app (for `@app.get` and
the run routes) and each router but that of `/events` name; a stream needs a router without it. Never put a
compressing middleware on the whole app: `/events` must not be buffered. Never add the API token, or
a secret of the caller, to such an answer: beside text others choose, its compressed length tells it.

**Typed answers:** every JSON object the console reads is a pydantic model in `reflowfy/contracts/`
(`Answer`: `extra="allow"`, so a key the model does not name passes; `one_of(store.states values)`
fields are checked, so a value the code does not write from a constant is a 500, not handed out — a
value read from stored JSON or the environment stays a plain `str`). Manager routes declare it as
`response_model` with `response_model_exclude_unset=True` (the answer holds exactly the keys the
route wrote); the API declares the same models on the routes it serves and forwards (`FORWARDED`
triples; the forwarders pass the manager's bytes on, so there it is documentation).
`scripts/gen_console_types.py` writes `ui/src/api/schema.ts` from the API's OpenAPI document
(openapi-typescript cannot run on TypeScript 7); `client.ts` `call('GET
/executions/{execution_id}/stats', {execution_id})` is typed by its `Answers`, and
`tests/unit/test_console_types.py` fails while the committed file is stale — **change a contract,
then rerun the generator**. A source whose `describe()` returns another shape than `{type, config}`
is not describable (logged), not a 500 for the whole list. `AbstractPipeline.to_dict()` redacts
`config` and schedule params and carries `description` (the class attribute Swagger shows), and,
without a run, `steps` (name + `sync`/`async`/`per_record`, `describe_steps`), `source`
(`BaseSource.describe()` of what `define_source` builds from the defaults: type + settings,
credentials masked, lists by length; a PushPipeline's `pushed records` unless it fetches by key),
`destination` (the classes `define_destination` returns, as returned: a `fan_out(...)` is `FanOut`,
a bare PushPipeline class its own name) — both None when they need a run, like the transformation
list; those hooks are called with the defaults once per pipeline per process (`_code_description`,
kept on the instance under the pipeline's own lock; it was every `GET /pipelines`, each console
poll; a hook that fails there stays None until a restart, logged once as `pipeline_not_describable`
with the error type; requests arriving together run the hooks once); every describe hands the hooks
`describe_params()` (the defaults; a PushPipeline adds an empty `pushed_records`) and every route
that describes a pipeline (`/pipelines`, `/pipelines/{name}`, the manager's
`/stats/pipelines/{name}`) is a plain `def`, run in FastAPI's threadpool (the built-in connectors
connect only on use; a hook that connects or reads a `secret()` at build time does it there, once);
a list deeper in a source's settings than the top level is shown by its length past 20 items
(`DESCRIBE_LIST_SHOWN`) — and `has_end_hook`, `end_hooks` (which ones), `computes_rate_limit` /
`computes_record_rate_limit` (it overrides `define_rate_limit` / `define_record_rate_limit`, so the
attribute is not what a run gets). `GET /pipelines` gives `run_path` null for a pipeline whose
parameter clashes with the run route's own. Map: `docs/features/console-bug-fixes.toml`. Each job's
`stats` adds `destination_type` (a fan-out's chosen classes, comma-separated; unset on a job
deduplicated whole before its send) and `error_history[].at`. `GET /schedules` adds
`last_execution_state` (one outer join) and `?upcoming=N` (≤ 20) `upcoming_runs`, none while paused
or no longer declared (`enabled` false). Map: `docs/features/ui-gateway.toml`.

## Live updates (`GET /events`)

`reflow_manager/live_feed.py` (`LiveFeed`, one per process) streams server-sent events: `executions`
(the rows of `GET /executions` that changed; first, all it follows: the newest 200 and every open
one, until its end has been told and no job of it is in hand) and, with `?execution=`, `execution`
(that run's `/stats`). One read a second (`_read`, in a thread) serves every viewer and runs only
while there is one; it rests 5 × the read's time, and does not count the jobs of ended runs again.
What waits for a slow viewer is the latest row per execution, never a backlog. An `executions`
event has an `id` (`<feed>.<round>`); a stream opened with `?after=<id>` is sent `resumed` and only
the rows changed since, or everything when the feed cannot say (`_since`: another manager, a feed
that stopped, a changed row no longer followed). The console names it only when it replaces an open
stream (a run opened or closed), never after a time without one. Rows are redacted and
validated by the routes' own contract models. A failed read (`live_feed_failed`) ends every stream,
and the console polls until it can open one again. `api/event_routes.py` passes the bytes on (not
through `FORWARDED`, which reads a whole answer first).

- **An endless answer must be sent through `core/serving.until_exit`**, and both services run on
  `serving.serve` (`StreamingServer`): uvicorn waits for open answers *before* the app's shutdown,
  so one open console would hold a manager's SIGTERM until the kill, and its runs would not be
  handed over. A client that has stopped reading takes no end either: `STOP_SECONDS` (10) cuts off
  what is not taken by then, of any answer.
- **Never wait for the database on the manager's event loop**: a `GET` route with a session is a
  plain `def` (`test_no_read_with_a_database_session_runs_on_the_event_loop`). The polled reads did,
  and the Kafka check of `/system/health` timed out on a busy manager.
- Request spans leave `/events` out (`tracing.UNTRACED_URLS`). Metrics `reflowfy_live_streams`,
  `reflowfy_live_feed_read_seconds`; logs `live_feed_started` / `_stopped` / `_failed`, API
  `live_stream_unavailable` / `live_stream_lost`.
- Console: `ui/src/api/events.ts` (fetch, since EventSource cannot send the token) and `store.ts`
  (`openStream`): **one stream per tab** (a browser opens six connections per host), closed while
  the tab is hidden; `state.pushed` is what stops the polling. An answer about a
  run that was asked for before what is shown of it, an event or another answer, never overwrites it
  (`clock`, `shownBy`). `/stats` older than the row still gives what only it has, under the row.
- Counts of a run's jobs do not say that the jobs are the same: a retry may fail as many again. What is
  read of its jobs is read again on `movesOf`.
- What the 15 s poll leaves out (`store.ts`) while the stream goes on: `/pipelines` and `/config`,
  which only another API changes, and the list of runs; each every 5 minutes (`RARELY_MS`). After any
  gap (a hidden tab, a stream that broke off or began afresh) it may be another API, so `returned()` reads them all;
  without a stream nothing tells of a restart, so every poll does. The day's errors are read only
  while the Errors page shows them (`useDay`), and dropped with it. An action answers before the lists
  are read again: what must not be pressed until they show it waits for `listsRead()`.
- In a run's `child_pipelines`, `started` with `state` null is a child Postgres has deleted (completed
  runs go before a failed parent does), not one that never ran; `/analytics/executions/{id}/lineage`
  has its state. When a plan was complete is not stored.
- One execution that cannot be read (`live_feed_execution_failed`) ends only the streams open on it.
- **A history read that failed is no answer**: say so and ask again (`again` of `useHistory`); only a
  404 says that a run is not there. `history: null` alone is not "off" either: it is also not asked
  yet (`history_asked`) or not answered (`history_unread`).
- **The console never makes up a number.** While the manager is down it shows its last answer, and
  the Errors page says the day could not be read (`DayNotRead.tsx`). The System page opens before the
  lists are read (`showsItself`, `Shell.tsx`), so what it shows of them must say when it was not.
  JSON goes through
  `ui/src/lib/exactJson.ts` (`parse`/`stringify`), never `JSON.parse`/`JSON.stringify`, wherever a
  user's value passes: a whole number past 2^53 is a `BigInt` there, and used to be sent changed.
  What a run is given also keeps 10.0 and 1e2 (`TypedNumber`): typed values (`parseTyped`), and in
  answers the values under the keys in `GIVEN` there. A new key with such values must be added to it.
  Files under `/ui/assets/` are cached for good and everything else is `no-cache` (`api/ui.py`), or
  a browser runs the old console after an upgrade: a file that is not named by its content's hash
  must not go in `assets/`.
- A list row does not count running, dispatched or cancelled jobs: only `/stats` does, and `toExecution`
  keeps what it said, for a run that ended only while it is on the screen (its `/stats` is read then:
  a running job can end as cancelled, which no row tells). A cancelled job's `error_message` without
  `stats.error_type` is why it stopped, not an error (the manager's error filter reads it so too).
- **The first page fetches its own code only.** Every page, the run panel and the calendar are a
  `part` (`components/parts.ts`), shown by `Later`; the rest is fetched while the browser is idle,
  and the router keeps the old page until the next one's code is there. `api/demo.ts` and the
  `mock*` files are reached through `api/standIn.ts` alone, once the demo is shown: importing one
  of them in a page, or a page in `Shell.tsx`, puts it back into every first load. An open tab
  whose files an upgrade removed loads itself again, once (`lib/newVersion.ts`).
  While that code comes, the page being left is still mounted: a write to its address would call
  the way off, so change the address through `useAddressParams`, never `useSearchParams`, and ask
  `useLeaving()` before a `navigate` that follows an answer.
  A form tells `useUnsaved` (`overlays.tsx`) that it holds something. The router asks only one
  blocker, the last added, so never call `useBlocker` anywhere else.
  It cannot stop a Back to an address set past it: never write `location` or `history`.
- The Overview's jobs and errors of a range both go through `useTold` (`api/runs.ts`): one rule for the
  store (the history once the range reaches back a day, Postgres else), one interval, and no number
  until the server has one. A 503 of the history (`ofHistory`: jobs, errors and runs) sets `history_down` for the whole page: what Postgres
  holds whole is then read there (`usePostgresInstead`), until `useHistoryBack` hears it again. The runs in hand are drawn, never added up; only the demo counts its own.
- The Overview keeps its last read of runs for a page come back to (`kept` in `api/runs.ts`) and asks
  for what is open or ended since (`active_since`). An open run that is not in that answer was purged.
- **The console's parts are shadcn/ui** (`ui/src/components/ui`, on Base UI and Tailwind 4), for a
  PC screen only: read `ui/DESIGN.md` before changing a page. A library that adds a `<style>` at run
  time is blocked by the API's `style-src 'self'`; never loosen it.
- A run's error types are what `/executions/{id}/errors` counts, or for a purged run (404) the failed
  attempts of the history, and only when these are all of its failures (`useErrors` in `store.ts`).
  `error_message` of a run is a summary: never read a type off it.
- Map: `docs/features/live-updates.toml`. Tests: `tests/unit/test_live_feed.py`,
  `test_api_event_routes.py`; E2E `tests/e2e/test_live_updates.py` (stops the manager and Postgres);
  distributed `tests/e2e_distributed/test_live_updates.py`; `ui/tests/unit/liveUpdates.test.ts`.
