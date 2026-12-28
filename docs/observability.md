# Observability

Reflowfy emits three signals from all services (api, reflow-manager, worker):

| Signal  | Backend                        | UI          |
|---------|--------------------------------|-------------|
| Logs    | your Elasticsearch (optional)  | Kibana      |
| Metrics | Prometheus (`/metrics`)        | Grafana     |
| Traces  | Elastic APM (OpenTelemetry)    | Kibana APM  |

Everything is driven by env vars (see `.env.template`). By default logs go to
stdout only; metrics are always exposed; tracing is off until you set an OTLP
endpoint.

## Logs → your Elasticsearch (the easy part)

Point logs anywhere with one knob:

```bash
LOG_DESTINATION=elastic          # stdout | elastic | both
ELASTIC_LOG_URL=https://your-es:9200
ELASTIC_LOG_USERNAME=elastic           # username + password auth (blank = no auth)
ELASTIC_LOG_PASSWORD=your-password
ELASTIC_LOG_INDEX=reflowfy-logs        # daily index reflowfy-logs-YYYY.MM.DD
```

Logs are ECS-shaped JSON (`@timestamp`, `log.level`, `service.name`,
`service.environment`, `message`, plus `execution_id`/`job_id`/`pipeline_name`/
`trace.id` when in a job). The
handler batches with `helpers.bulk` on a background thread — it never blocks job
processing. If Elasticsearch is slow or down, records are dropped oldest-first
and counted in `reflowfy_logs_dropped_total` (watch this — non-zero means log
loss, not job loss).

## Filtering by environment (production vs local)

Every log line carries `service.environment`, set from the `ENVIRONMENT` env var:
- **local** (`docker compose` / `reflowfy run`) defaults to `local` (blank in `.env`).
- **production** (Helm deploy) defaults to `production` (`observability.environment` in the chart's `values.yaml`).

In Kibana, filter `service.environment: production` (or `local`). Override per
deploy by setting `ENVIRONMENT=staging` in `.env`: `reflowfy deploy` sends it, as it does
`LOG_LEVEL`, `LOG_JSON` and the other settings here (`local` is never sent). With helm alone,
`--set observability.environment=staging`. An unknown `LOG_LEVEL` logs a warning and means
`INFO`.

## Metrics → Prometheus / Grafana

`GET /metrics` on api (`:8000`) and reflow-manager (`:8001`); the worker runs a
standalone exporter on `METRICS_PORT` (`:9100`). In this repository,
`docker compose -f deploy/observability/docker-compose.yml up -d` starts
Prometheus (`:9090`) and Grafana (`:3000`, anonymous admin) with the
**Reflowfy Overview** dashboard auto-provisioned; they read the services that
`reflowfy run` started on the same machine.

## Traces → Elastic APM

Set an endpoint to turn tracing on:

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://apm-server:8200
OTEL_TRACES_SAMPLER=traceidratio  # without it, the next line is ignored
OTEL_TRACES_SAMPLER_ARG=0.1      # 10% of requests and jobs
```

Each job is a trace of its own. `process_job` holds a span for every step, in order:

```text
process_job
├── source.fetch
├── record_type.validate
├── transform <name>
├── route <destination>
├── dedup
├── destination.health_check
└── destination.send
    └── send KafkaDestination      (one per destination, with a fan-out or a per-record destination)
```

The job row says the same of every job, traced or not: `stats.timeline` holds each step's start,
duration and record counts, and `failed` on the step it failed in.

A step's retries are events on its span, and so are the records whose call raised (20 at most
per span; `SkipRecord`s are only counted). Spans carry counts, names and error types, never
record values, error messages, a `SkipJob`'s reason or credentials. A job stopped by a cancel is
not marked failed.

When you upgrade with tracing on, let the manager start on the new version before the workers: it
adds the `pipeline_starts.traceparent` column that a traced job's `start_pipeline` request is saved
with.

The run's planning is a `plan` span on the manager, in a trace of its own. Every job's
`process_job` **links** to it (the `traceparent` travels in the job's message), and the plan of
a run started with `start_pipeline` links to the job that asked for it. The services' own `/health`,
`/metrics` and the live stream (`/events`) make no spans.

**Which jobs keep their trace** is decided when the job ends, so a failed job's trace is always
there. Set these where jobs run (the workers; the manager in local mode):

| Setting | Default | What it does |
|---|---|---|
| `REFLOWFY_TRACE_SAMPLE_RATIO` | what `OTEL_TRACES_SAMPLER` / `_ARG` say | The share of ordinary jobs whose trace is kept (`0` to `1`). |
| `REFLOWFY_TRACE_KEEP_ERRORS` | `true` | Keep every failed job's trace. |
| `REFLOWFY_TRACE_SLOW_JOB_SECONDS` | _(blank: off)_ | Also keep a job that ran at least this long. |
| `REFLOWFY_TRACE_STEPS` | `true` | A span per step; `false`: one span per job, without the steps' events. |
| `REFLOWFY_TRACE_MAX_BUFFERED_SPANS` | `500` | Spans held per job besides its steps (and as many failed ones again); the rest are dropped and counted on the job's span (`reflowfy.spans_dropped`). Above about 1500, raise the standard `OTEL_BSP_MAX_QUEUE_SIZE` (2048) with it: a kept job's spans are queued at once. |

The job's row says which trace is its own and whether it was kept: `trace_id` and `trace_kept`
in its `stats` (`GET /executions/{id}/jobs`); with `job_retry`, each `error_history` entry has the
`trace_id` of the run that failed. A process sends the spans it still holds when it
stops.

The APM Server is yours to run: no compose file here starts one.

## High volume (≈500k jobs/hr ≈ 139 jobs/sec)

Two hard rules — breaking either is what actually falls over at scale:

1. **Never log per-record.** Log per-job or per-batch. Per-record INFO at this
   rate is millions of docs/sec.
2. **Never put ids in metric labels.** `pipeline`/`status`/`error_type`/`mode`
   only. `job_id`/`execution_id` in a Prometheus label is unbounded cardinality
   and will OOM Prometheus. Ids belong in logs and traces.

Tuning knobs: `ELASTIC_LOG_FLUSH_DOCS` / `ELASTIC_LOG_FLUSH_SECONDS` /
`ELASTIC_LOG_QUEUE_MAX` (log shipper), `OTEL_TRACES_SAMPLER_ARG` / `REFLOWFY_TRACE_SAMPLE_RATIO` (trace volume).
The real ceiling at this rate is your Elasticsearch cluster's ingest capacity,
not Reflowfy — 1–2k log docs/sec is modest for a cluster, painful for a single
dev node.
