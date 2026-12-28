# HTTP API and web console

## HTTP API

| Route | Purpose |
| --- | --- |
| `POST /pipelines/[folder/]<name>/run` | Generated per pipeline with a typed body and Swagger docs. Optional `mode` and `rate_limit`. |
| `GET /pipelines`, `GET /pipelines/{name}` | List pipelines with parameters, folder, run path, schedules, retry config. |
| `GET /executions`, `/executions/page`, `/executions/counts` | Runs, filtered (several pipelines, states, what started them, with failed jobs, with jobs or without any, ID, time); `/page` in any order (start, pipeline, jobs, records out, duration) with a cursor; and how many each filter's choices have. `/analytics/executions` and its `/counts` do the same with the ClickHouse history. |
| `GET /executions/{id}/status` | Public status. |
| `GET /executions/{id}/jobs`, `/jobs/counts` | A run's jobs, filtered (several states and error types, job ID or batch), sorted (creation, records read, time taken), and how many each filter's choices have. |
| Manager: `POST /run`, `/executions/{id}/stats`, `/jobs`, `/errors`, `/pause`, `/resume`, `/cancel`, `/retry-failed`, `/failed-records`, `/retry-failed-records`, `PATCH /state` | Run and run control ([runs.md](runs.md)). |
| Manager stats: `GET /overview`, `/pipelines`, `/pipelines/{name}`, `/failures`, `/dlq` | Aggregate dashboards. |
| `GET /health`, `GET /metrics` | Always open, even with auth on. |
| Schedules and DLQ routes | [schedules-and-dlq.md](schedules-and-dlq.md) |

## Web console

At `/ui` of the API, for a PC screen. It shows what the API knows and does what its routes do. Its scripts and styles go out gzipped to a browser that accepts it (about 390 KB instead of 1.3 MB), so it needs no compressing proxy in front. The API's JSON answers for the console (runs, jobs, statistics, schedules, `/pipelines`) go out gzipped too from 4 KB on, to a caller whose `Accept-Encoding` takes it; the others get plain JSON. `/events` is never compressed.

| Page | For |
| --- | --- |
| Overview | A timeline of runs per pipeline over any time range, success, expected finish, errors. |
| Pipelines | Pipelines by folder; a side panel with parameters, settings and runs; starting a run. |
| Executions | Every run; a column's name filters, its arrow sorts, over all pages; a side panel with jobs (filtered and sorted from their columns the same way), the steps of each, errors, pause, resume, cancel, retry failed. |
| Schedules | Every cron schedule, the next first; pause and resume with a reason. |
| DLQ | Runs queued for later, their parameters, dispatch now, the archive. |
| Errors | Failures grouped by message, over time. |
| System | Health of the services, workers, Kafka and the database. |
| Settings | Colour, dark mode, this browser's choices. |

**Archaeologist** fills the records of a `PushPipeline` run from an Elasticsearch search: a source of the project's `sources/` folder marked `-> BaseSource`, an index, an ID field and a query. It shows the count and samples first and pushes plain values (`[2838, 2839]`), at most 200,000 documents. `ARCHAEOLOGIST_ENABLED=false` turns it off.
