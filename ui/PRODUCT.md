# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Stack

React + Vite + TypeScript in `ui/` of the reflowfy repository (user's answer). Mock data shaped like the real
manager/API JSON so the screens can later switch to the live API. React Router for screens.

## Users

All three groups, confirmed:

- **Platform / data engineers** who write Reflowfy pipelines: start runs, watch them, and dig into why a job
  failed, was skipped, deduplicated or retried.
- **On-call / ops**: judge run health quickly, and cancel, pause, resume or retry-failed an execution; pause cron
  schedules during an incident.
- **Analysts / business users**: start a pipeline from a form of its typed parameters (or pushed records) and see
  whether their data arrived.

## Product Purpose

Reflowfy is a horizontally scalable data movement framework: pipelines fetch from sources (Elastic, SQL, HTTP API,
S3), transform, and write to destinations (Kafka, HTTP API, …). A run (an *execution*) is planned into many
independent *jobs* dispatched over Kafka to a worker pool; PostgreSQL holds the state. The UI makes that state
visible and operable without curl or Swagger. Success: someone answers "is it healthy, what is it doing, why did
this fail, and what do I do about it" from the UI alone.

## Positioning

The UI shows Reflowfy's actual mechanics, which a generic job dashboard cannot: an execution as a plan of jobs
flowing pending → dispatched → running → completed | failed | deduplicated (plus cancelled, retry scheduled), the
in-flight window and rate limit, record-level outcomes (records in/out, skipped with reasons, deduplicated),
child pipelines started from a job (`start_pipeline`, depth), lifecycle hooks, and the DLQ as a "run later" queue,
not a failure sink.

## Operating Context

- Three services (API, ReflowManager, workers) plus Prometheus/Grafana and Kibana in deployments; the UI sits
  beside them, it does not replace metrics dashboards.
- Pipelines live in folders (`pipelines/<folder>/…`); names are globally unique.
- Local mode (in-process) and distributed mode (Kafka + workers) run the same pipelines.
- Auth today is one bearer token (`REFLOWFY_API_TOKEN`).

## Capabilities and Constraints

Confirmed API surface the mock mirrors:

- Executions: stats per execution (jobs by state, records, checkpoints/batches, depth, child pipelines, hooks),
  jobs (paged, by state), errors; actions cancel, pause, resume, retry-failed (optionally by error text), force
  fail.
- Pipelines: name, folder, parameters (type, required, default, choices, description), rate limit,
  transformations, dedup settings, job_retry, schedules, push pipelines (`records`, `records_per_job`).
- Schedules: cron, next run, paused with reason; pause/resume per pipeline or per schedule.
- DLQ: scheduled runs with params and due time, cancel, dispatch now; archive.
- Stats: overview, per pipeline, failures, DLQ.

Not yet in the real API (the mock shows them; planned): a list of all executions, job detail, live updates.
Terminology to keep: execution, job, pipeline, checkpoint, DLQ, schedule, dedup, skip reason, child pipeline.

## Devices

PCs only (the user, 2026-12-22): phone layouts are not designed, fixed or tested.

## Brand Commitments

Name: Reflowfy. The logo is the one of reflowfy-docs (`static/img/logo.svg`); no palette exists. The repository's docs are plain, exact, and name causes rather than
symptoms; UI copy follows that voice.

## Evidence on Hand

No real production data. All numbers, pipeline names and errors in the mock are synthetic and labelled as mock
data in the UI.

## Product Principles

1. State first: every screen answers what is happening now before history.
2. Name the cause: errors, skips and drops show their reason, never only a count.
3. Actions sit next to the state they change, and say what they will do (a cancel stops dispatch; running jobs
   finish).
4. One vocabulary with the API and docs, so a screen and a log line can be matched.
