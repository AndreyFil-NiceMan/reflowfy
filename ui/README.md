# Reflowfy UI (mock)

An operations console for Reflowfy: what is running now, what runs next, what failed,
and (with ClickHouse) the history behind it. The plan for the real thing, combining the
UI ground work with the ClickHouse analytics design, is in [`PLAN.md`](PLAN.md). It talks to
the Reflowfy API, which serves it at `/ui` (see Shipping) and is its only backend
(`src/api/live.ts`). When the server has no `/config` (`REFLOWFY_API_URL=none npm run dev`), it runs on demo data instead: every pipeline, number
and error then comes from `src/api/mockData.ts`, and a 2-second ticker in `src/api/demo.ts`
advances running executions (none of that code is fetched when there is an API). The rail says which one you are looking at.

```bash
cd ui
npm install
npm run dev        # http://localhost:5173
npm run build      # static files in dist/, relative paths, hash routing
npm run lint       # oxlint
```

## Shipping

The wheel carries the console, and every API serves it at `/ui` with no setting:
`../scripts/build_ui.sh` builds it into `reflowfy/ui_dist` (package data, not committed), so
run it before `python -m build`. A wheel built without it has no `/ui`, and the API logs
`ui_not_served` (`reason: not_bundled`). `REFLOWFY_UI_DIR` serves another build instead, and
`REFLOWFY_UI_DIR=none` turns the UI off.

## Screens

| Route | What it is for |
| --- | --- |
| `#/` Overview | The time range, a zoomable **timeline** of every run with the jobs finished over time and each pipeline's failures and success, a run's details beside it, and the range's errors |
| `#/executions` | Every run: a column's name opens its filter (time range, pipelines, what started it, ID, jobs, state, with counts), its arrow sorts, over all pages |
| `?run=<id>` on any page | A run, in the side panel: Kibana link; job flow, checkpoints, in-flight capacity, rate limit, job_retry; tabs for jobs, errors (grouped, retry by error text), child pipelines (lineage), timeline and hooks, configuration; job panel (trace waterfall when kept, v2 job message, worker log, Kibana link); why it was started; send to the DLQ with its params and limits; pause, resume, change its rate limits, retry failed, cancel, force fail. A run Postgres no longer holds opens there from history. `#/executions/:id` leads to it |
| `#/pipelines` | The registry by folder, each with its station plate, last run and schedule |
| `#/pipelines/:name` | What a job does, **history** (slowest steps, jobs per day, top errors), parameters, settings, schedules with pause and resume, recent runs |
| `#/pipelines/:name/run` | Typed parameter form, pushed records for a PushPipeline, mode, job and record rate limits, a reason, "run later" into the DLQ, the request it would send |
| `#/schedules` | Every schedule, the next to run first; one opens in the side panel (`?schedule=<pipeline>/<schedule>`): next fire times, params, recent runs, pause and resume (one, or all of its pipeline) with a reason |
| `#/dlq` | Runs queued for later, and the archive; run now, cancel, queue an archived run again with its params, limits and reason; a new one is queued from `#/pipelines` |
| `#/errors` | Error types across pipelines: failed jobs vs failures, trend, first/last seen, a failing job to open (`/analytics/…/errors`) |
| `#/system` | Service health, history sync lag per stream, each process's CPU, memory and dropped log lines (`/analytics/status`, `/analytics/system`) |
| `#/sign-in` | The one API token, kept in session storage |
| `#/settings` | Session, the **theme** (light, dark or the device's; also a button in the top bar), the **main color** (green by default, kept in the browser), the deployment's **data level** (on demo data, a switch: live only / history / telemetry), about |

<kbd>Ctrl</kbd>/<kbd>⌘</kbd> <kbd>K</kbd> or <kbd>/</kbd> opens the command palette.

**Guide** (in the sidebar, offered once on the Overview) holds short lessons: find your way around,
find out why a run failed, run a pipeline, pause or plan runs. Each step points at the real control
and moves on when the reader does it; it never starts, retries or stops anything itself. The lessons
are data in `src/lib/guide.ts`: a step names the element it points at by its `data-guide` attribute,
so keep the attribute when you rework a page (`tests/e2e/demo/guide.spec.ts` walks every step).

## Mock actions → manager routes

Each store action mirrors the manager route a real client would call, so swapping in
`fetch` is mechanical:

| Action | Route |
| --- | --- |
| `runPipeline` | `POST /pipelines/{folder}/{name}/run` |
| `pauseExecution` / `resumeExecution` | `POST /executions/{id}/pause` / `resume` |
| `cancelExecution` | `POST /executions/{id}/cancel` |
| `retryFailed` | `POST /executions/{id}/retry-failed?error_type=…` |
| `forceFail` | `PATCH /executions/{id}/state` (`failed`) |
| `pauseSchedules` / `resumeSchedules` | `POST /schedules/{pipeline}[/{schedule}]/pause` / `resume` |
| `scheduleDlq` / `cancelDlq` / `dispatchDlq` | `POST /dlq/schedule`, `DELETE /dlq/jobs/{id}`, `POST /dlq/pipelines/{name}/dispatch` |

## Data levels

Every screen works with ClickHouse off (D10 of the ClickHouse design). Settings → Data
switches the mock between **live only** (Postgres: ~24 h, no traces), **history**
(30 days, errors explorer, slowest steps) and **telemetry** (trace waterfalls, processes).
Panels a level does not have are replaced by one line saying what turns them on.
The demo's answers for `/analytics/*` live in `src/api/mockAnalytics.ts`.

## Design

A calm product console on [shadcn/ui](https://ui.shadcn.com) (Base UI and Tailwind 4), in its own
colors: light or dark, Geist with JetBrains Mono for machine strings, one main color the reader can
pick, red only for failure. It is made for a PC screen. The parts are in `src/components/ui`, the
colors in `src/index.css`. `DESIGN.md` has the rules, and how to add a part; `PRODUCT.md` is the
product brief.

## Tests

```bash
npm test               # unit tests: Vitest + Testing Library in jsdom (tests/unit)
npm run test:cov       # the same with coverage; fails under 90% lines/statements/functions, 80% branches
npm run test:e2e       # build, then the browser tests: Playwright (tests/e2e)
npm run test:e2e:cov   # the `api` and `demo` ones with coverage of src/; fails under 98% lines, 97% branches (~6 min on 4 cores)
npm run test:e2e:part -- --shard=1/12     # one part of them, without the type check; coverage in coverage-e2e/raw
npm run test:e2e:merge -- 12 <folder>... # copies of the 12 parts' coverage-e2e added up into coverage-e2e, same limits
```

- **Unit** (`tests/unit`). Every page and component renders on a memory router (`render.tsx`
  `renderAt`), once on the demo data (`noApi()`) and once against `tests/fake/api.ts`. That is an
  in-memory deployment installed as `fetch` that answers what the real API answers, field for field.
  It keeps every request, so a test can check what the console sent (`api.sent`), and it can
  refuse any route (`api.fail`). The store is one module-level object, so `renderAt` loads the
  modules fresh for each test.
- **Browser** (`tests/e2e`, `playwright.config.ts`). Most run in `api`, the others on two
  `vite preview` servers:
  - `api` gives each test a deployment of its own, over HTTP (`server.ts`): the build at `/ui` under
    the API's Content-Security-Policy, and `tests/fake/api.ts` behind it. A test changes the
    deployment (`api.db`), refuses a route (`api.fail`), pushes a live update (`api.streams`), reads
    what the console sent (`api.sent`), or takes the server away (`server.down`, `server.hold`).
    What the console does with any answer belongs here.
  - `demo`, on :4173 with no API behind it, runs every page and action on the demo data with
    nothing else running.
  - `live`, on :4174, proxies to a real API (`REFLOWFY_API_URL`, default the e2e stack's :8003)
    and runs real pipelines of `tests/e2e/test_pipelines`:
    - `e2e_ui_gateway`: records in/out/skipped;
    - `e2e_slow_rate`: pause, resume, cancel;
    - `error_pipeline_test`: errors, retry;
    - `e2e_push_pipeline_test`: a push run;
    - `e2e_scheduled_pause_test`: pause and resume of a schedule;
    - plus a DLQ round trip, a run with a reason and a record limit sent to the DLQ again, and the console as the API itself serves it at `/ui` (the build
      in the wheel, under its strict Content-Security-Policy).

    It skips when no API answers. Start the stack with `./scripts/e2e_dev.sh up` from the repo
    root. `REFLOWFY_API_TOKEN` signs in when the API needs a token.
- `test:e2e:cov` writes the report to `coverage-e2e/index.html`. The little that is left is guards
  no reader can reach and options of the shadcn parts that the console does not use.
- Every browser test fails on a console error or an uncaught exception
  (`tests/e2e/fixtures.ts`). The only errors it ignores are the expected 404s of API routes on
  the demo server, and in `api` the answers the test asked for.
