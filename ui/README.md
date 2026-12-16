# Reflowfy UI (mock)

An operations console for Reflowfy: what is running now, what departs next, and what
failed. This is a **mock**. Every pipeline, number and error comes from
`src/api/mockData.ts`, and a 2-second ticker in `src/api/store.ts` advances running
executions. Nothing talks to a manager yet.

```bash
cd ui
npm install
npm run dev        # http://localhost:5173
npm run build      # static files in dist/, relative paths, hash routing
npm run lint       # oxlint
```

## Screens

| Route | What it is for |
| --- | --- |
| `#/` Overview | Service line, **Now running** board, throughput with incident onset and 24 h totals, **Next departures**, needs-attention list, failures by error type, recently finished |
| `#/executions` | Every run: state filter with counts, search, pipeline, trigger and time range filters, sortable columns, paging |
| `#/executions/:id` | Job flow, checkpoints, in-flight capacity, rate limit, job_retry; tabs for jobs, errors (grouped, retry by error text), child pipelines (lineage), params, lifecycle hooks; job drawer; pause, resume, retry failed, cancel, force fail |
| `#/pipelines` | The registry by folder, each with its station plate, last run and schedule |
| `#/pipelines/:name` | What a job does (source → transformations → destination), parameters, settings, schedules with pause and resume, recent runs |
| `#/pipelines/:name/run` | Typed parameter form, pushed records for a PushPipeline, mode, rate-limit override, "run later" into the DLQ, the request it would send |
| `#/schedules` | Departures board with countdowns; pause and resume per schedule or per pipeline, with a reason |
| `#/dlq` | Runs queued for later, and the archive; run now, cancel, queue a run |
| `#/settings` | Manager URL and token, display, about |

<kbd>Ctrl</kbd>/<kbd>⌘</kbd> <kbd>K</kbd> or <kbd>/</kbd> opens the command palette.

## Mock actions → manager routes

Each store action mirrors the manager route a real client would call, so swapping in
`fetch` is mechanical:

| Action | Route |
| --- | --- |
| `runPipeline` | `POST /pipelines/{folder}/{name}/run` |
| `pauseExecution` / `resumeExecution` | `POST /executions/{id}/pause` / `resume` |
| `cancelExecution` | `POST /executions/{id}/cancel` |
| `retryFailed` | `POST /executions/{id}/retry-failed?error_contains=…` |
| `forceFail` | `PATCH /executions/{id}/state` (`failed`) |
| `pauseSchedules` / `resumeSchedules` | `POST /schedules/{pipeline}[/{schedule}]/pause` / `resume` |
| `scheduleDlq` / `cancelDlq` / `dispatchDlq` | `POST /dlq/schedule`, `DELETE /dlq/jobs/{id}`, `POST /dlq/pipelines/{name}/dispatch` |

Some screens need data the services do not serve yet (marked `PLANNED` in
`src/api/types.ts`): a paged `GET /executions`, per-execution rate history, and job
detail with step stats.

## Design

The "departure board" direction: blue-black boards, amber departure times, clock red
only for failure (always hatched), 2px corners, Archivo with JetBrains Mono for IDs.
`PRODUCT.md` is the product brief, `DESIGN.md` the design system, and
`.impeccable/` holds the direction contract and review captures.
