# Reflowfy UI: plan (UI ground work + ClickHouse analytics, combined)

Status: plan. Combines two documents:

- **The UI ground plan** (this branch): what the services need before a real
  console can sit on them. It covers the API contract, missing live routes,
  auth, live updates and packaging.
- **The ClickHouse design**
  (`docs/superpowers/specs/2026-12-11-clickhouse-clickstack-analytics-design.md`
  on `claude/loving-brahmagupta-y6a3bi`). It covers history, `/analytics/*`,
  traces and metrics in a customer-provided ClickHouse. Its decisions D1–D16
  are taken as given here.

The mock in `ui/` already shows every screen below. Each screen lists the
route it will read.

---

## 1. What the combination changes

| Topic | UI ground plan alone | With the ClickHouse design | Combined decision |
|---|---|---|---|
| Where the UI is served | Separate origin, CORS on api + manager | Static files served **by the api** (air-gapped, no external assets) | **Served by the api, same origin.** CORS only for `npm run dev` (Vite proxy, not CORS). |
| Auth | Token in Settings | One `REFLOWFY_API_TOKEN` (D15), session storage, strict CSP | **Token entered once per tab** (sign-in screen), `sessionStorage`, CSP `default-src 'self'; script-src 'self'`. The Settings URL field goes: same origin. |
| What the UI talks to | api and manager | api only; api forwards to manager (D7) | **api only.** Live routes and `/analytics/*` both go through the api. The UI never sees the manager or ClickHouse. |
| Executions list | New paged `GET /executions` on Postgres | `GET /analytics/executions` merges live (Postgres) and finished (ClickHouse) | **Both.** `GET /executions` (Postgres, live + last 24 h) is needed anyway, because ClickHouse is opt-in (D10). With analytics on, the UI calls `/analytics/executions`, which merges them. |
| Job detail | Step stats in `jobs.stats` | `steps` in stats (phase 1), `job_steps`, trace waterfall (T2) | **Step stats from Postgres while the job is there, from `job_steps` after.** Waterfall only when `trace_kept`. |
| Logs | Not planned | Kibana links (D14), `trace.id` on logs | **"View logs in Kibana"** on execution and job, hidden without `KIBANA_URL`. |
| Live updates | SSE | Not covered (live stays on Postgres routes) | **SSE** (`GET /events`, U6): one shared read a second on the manager, only while a console watches; polling (2–3 s) whenever the stream is not there. |
| Redaction | Flagged: manager `GET /pipelines` returns `pipeline.config` unredacted | Redaction rules for history (§5.8) | **Fix in phase 1.** Same `redact_row` rules everywhere the UI reads. |

## 2. The UI works at three levels

Everything about ClickHouse is opt-in (D10), so every screen must work at each level.

| Level | Turned on | The UI has |
|---|---|---|
| **L0, live only** | Nothing extra | Postgres routes: what runs now, the last ~24 h (until the purge), every action. No trends past 24 h, no traces. |
| **L1, history (T1)** | `analytics.enabled` + ClickHouse | All of L0, plus history to 30 days (D11): trends, errors explorer, slowest steps, executions older than a day. "Synced Ns ago" on finished data. |
| **L2, telemetry (T2)** | L1 + collector | All of L1, plus the job trace waterfall and system health (workers, DLQ depth, CPU/memory, log lines dropped). |

`GET /analytics/status` tells the UI the level. Off: `/analytics/*` answers
404, so the UI hides history panels and shows one line saying how to turn
them on (Settings → About). Telemetry off: `available: false`, so the trace
and system panels are hidden, not shown as errors (§6.1 of the design).

## 3. Screens → data

| Screen (mock route) | L0 source (Postgres, exists or phase 1) | L1/L2 source (`/analytics/*`) |
|---|---|---|
| Overview `#/` | `/stats/overview`, `GET /executions?state=active`, `/schedules`, `/dlq` | `/analytics/overview` (24 h totals, failures by type, throughput), run timeline from `/analytics/executions?from=-6h` |
| Executions `#/executions` | **new** `GET /executions` (paged, filters) | `/analytics/executions` (merged, any range ≤ 30 d) |
| Execution `?run=<id>` (side panel) | `/executions/{id}/stats`, `/jobs`, `/errors` | `/analytics/executions/{id}`, `/jobs`, `/lineage` after the purge; **Retry failed** only while Postgres has it (D8, 7 days for failed runs, D12) |
| Job drawer | **phase 1** `steps` in `jobs.stats` | `/analytics/jobs/{id}`; `/analytics/jobs/{id}/trace` (L2) for the waterfall; Kibana link |
| Pipelines `#/pipelines` | `GET /pipelines` (redacted) | `/analytics/pipelines` (success %, p95, 7-day sparkline) |
| Pipeline `#/pipelines/:name` | `GET /pipelines/{name}`, `/schedules/{name}` | `/analytics/pipelines/{name}/timeseries`, `/errors`, `/steps`, `/skip-reasons` |
| Run `#/pipelines/:name/run` | `POST /pipelines/{folder}/{name}/run`, `POST /dlq/schedule` | n/a |
| Schedules, DLQ | existing routes | n/a |
| **Errors** `#/errors` (new) | `/stats/failures` (24 h) | `/analytics/pipelines/{name}/errors` across pipelines: first/last seen, affected runs, sample trace |
| **System** `#/system` (new) | `/health` of each service | `/analytics/system` (L2), `/analytics/status` (sync lag, always with L1) |
| Sign-in (new) | the token, checked against `GET /pipelines` | n/a |

UI rules carried over from the design, §7:
- Running = Postgres, exact. Finished = ClickHouse, labelled "synced Ns ago".
- "Failed jobs" (latest attempt per job) and "failures" (every attempt) are
  labelled as such.
- "Open trace" only when `trace_kept`; otherwise "trace not kept (sampled
  out)". Step timings still show, since they are never sampled.
- Ranges past retention are disabled in the range picker.
- No third-party or inline scripts. Fonts are bundled (fontsource), which the mock already does.

## 4. Backend work, in order

### Phase 1: prerequisites (useful without ClickHouse). Size: about 1.5–2 weeks.

From the ClickHouse design's phase 1:
- `steps` in job stats, `executions.trigger`, a `jobs.completed_at` index,
  `pipeline_starts.updated_at`, `FAILED_EXECUTION_RETENTION_HOURS`, the
  database clock for `completed_at`, and ECS `trace.id` on logs.

From the UI ground plan:
1. **Redact `GET /pipelines` on the manager** (`pipeline.config` is returned
   as stored). Use `redact_row` rules and add a unit test next to
   `test_routes_return_stored_rows_only_through_public_row`.
2. **`GET /executions`** on the manager and api:
   - filters `pipeline, state, trigger, from, to`;
   - keyset cursor, `limit` ≤ 200;
   - rows through `public_row`, without `runtime_params` (deferred column).
3. **Execution summary fields the boards need**, in `/executions/{id}/stats`
   or the list row:
   - `in_flight`, `max_in_flight`, `rate_limit`, `jobs_retry_scheduled` and checkpoints.
   - Per-minute job rate comes from a cheap `count(*) … completed_at > now() - 1 min`;
     no history table.
4. **`GET /pipelines` adds what the registry knows:**
   - `kind` (pull or push), source and destination summaries, steps and their mode;
   - typed parameters (already derived from the TypedDict);
   - `records_per_job`, `dedup_key`, `job_retry`, `has_end_hook`.
   - All of these come from code, so there is no new state.
5. **Serve the UI from the api:**
   - `REFLOWFY_UI_DIST` (or the files packaged in the wheel) is mounted at `/ui`;
   - the CSP header is set on it, with a unit test checking it (design §6.1);
   - `/ui` is open, every data route still needs the token.

### Phase 2: history sync (T1). Size: about 1.5–2 weeks.

As in the design §10.

### Phase 3: `/analytics/*`, plus api forwarding. Size: about 1–1.5 weeks.

As in the design §6.2. The UI's contract is the published OpenAPI document,
from which a client is generated (§5, U1).

### Phase 4: collector and traces (T2). Size: about 1.5 weeks.

As in the design §10. Can run in parallel with phase 3.

Feature gates (CLAUDE.md) apply to every change under `reflowfy/`:
- a coverage map;
- unit, e2e and distributed tests;
- an observability table per change.

## 5. UI work, in order (`ui/`, outside the feature gates)

| Step | Scope | Depends on |
|---|---|---|
| U0 | **Done: the mock.** Every screen, three levels shown through a level switch in Settings, synthetic data | — |
| U1 | API client generated from the api's OpenAPI (`openapi-typescript`), replacing `src/api/mockData.ts` behind the same store functions (the README maps each action to its route) | phase 1 |
| U2 | Sign-in screen; the token in `sessionStorage`; 401 sends the user back to sign-in | phase 1 (#5) |
| U3 | Live screens on Postgres routes (L0), polling | phase 1 |
| U4 | History panels on `/analytics/*` (L1); "synced Ns ago"; range picker bounded by retention | phase 3 |
| U5 | Trace waterfall and system health (L2); Kibana links | phase 4, `KIBANA_URL` |
| U6 | **Done:** live updates over SSE (`GET /events`), polling as the fallback | U3 |
| U7 | Build into the wheel / api image; e2e that loads `/ui` and checks the CSP | phase 1 (#5) |

## 6. Open questions

- Should `GET /executions` (L0) stay once analytics is on, or redirect to
  `/analytics/executions`? The proposal is to keep it: the merge needs it, and
  so does L0.
- System health without telemetry: should L1 show only sync lag, or also a
  `/health` probe of each service? The proposal is both.
- The Kibana data view name: is it `reflowfy-logs-*` everywhere, or a setting?
