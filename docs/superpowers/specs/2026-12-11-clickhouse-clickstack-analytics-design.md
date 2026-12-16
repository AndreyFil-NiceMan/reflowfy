# ClickHouse for Reflowfy: history, analytics API, metrics and traces

Status: **proposal, not scheduled**. Research and plan only; no code changed.
First written 2026-12-11; rewritten 2026-12-16 with every decision taken since
(air-gapped product, customer-provided ClickHouse, collector in the Reflowfy
chart, trace design, UI data mapping, data lifecycle), then updated the same
day with the product owner's answers (D11–D16), then corrected after a
review against the code (§14).

---

## 0. Summary and decisions

**Goal.** Give the future Reflowfy UI history and analytics that Postgres
cannot provide, and put metrics and traces next to that history (logs stay
in Elasticsearch, D14), without
making Reflowfy heavier to install in **air-gapped** OpenShift clusters.

**Decisions**

| # | Decision | Why |
|---|---|---|
| D1 | **ClickHouse is provided by the customer.** Reflowfy never deploys, backs up or upgrades it. | Air-gapped customers already run and patch their own databases; one less stateful image for Reflowfy to ship. |
| D2 | **Postgres stays the source of truth and the live state.** ClickHouse holds history and aggregates only. | Claims, leases, dedup and retries need transactions; ClickHouse is append-mostly and eventually consistent. |
| D3 | **The manager syncs finished executions and jobs from Postgres to ClickHouse** (default every 10 s, plus an immediate nudge when an execution ends). No Postgres extension, replication or ClickHouse-side pull. | Works on any Postgres; ClickHouse being down never blocks Postgres or a job; the mapping ships and is tested with Reflowfy. |
| D4 | **The Reflowfy Helm chart deploys an OpenTelemetry Collector** (optional, stateless, namespace-scoped, no operators) that writes traces and metrics to the customer's ClickHouse (logs stay in Elasticsearch, D14). | One small stateless image; no CRDs; fits restricted OpenShift tenants. |
| D5 | **`/metrics` stays on every service.** The collector scrapes it; Prometheus users keep working. | No code change, no compatibility break. |
| D6 | **Traces show each job as source → every transformation → route/dedup → every destination**, with every failed or slow job kept and the rest sampled. The worker records each job's `trace_id` and whether it was kept in the job's `stats`. | The view users asked for, at bounded volume; history can find a job's trace without guessing. |
| D7 | **The UI never talks to ClickHouse.** It calls `/analytics/*` on the Reflowfy API (fixed, parameterised queries); live data still comes from the existing Postgres routes. | Credentials stay on the manager; one endpoint in an air-gapped network; schema can change without breaking the UI. |
| D8 | **Re-running failed jobs stays a Postgres feature.** Failed executions are kept longer in Postgres (`FAILED_EXECUTION_RETENTION_HOURS`, default 7 days); ClickHouse is never the source of a retry. | Job payloads are executable state that can hold credentials; history must not become part of the execution path. |
| D9 | **HyperDX / full ClickStack is optional and customer-run.** Reflowfy's tables follow the OpenTelemetry/ClickStack schema so HyperDX or Grafana can read them, but neither is required. | Avoids shipping HyperDX + MongoDB into air-gapped sites. |
| D10 | **Everything is opt-in.** With nothing configured, Reflowfy behaves exactly as today. | Reflowfy is also a pip package; ClickHouse must not become a requirement. |
| D11 | **Retention in ClickHouse is configurable per table, default 30 days** (history, traces, metrics). | Product owner decision, 2026-12-16. |
| D12 | **Failed runs stay in Postgres for a configurable time, default 7 days** (`FAILED_EXECUTION_RETENTION_HOURS=168`). No archive/re-run-from-history feature. | 7 days is enough (2026-12-16). |
| D13 | **History keeps a truncated, password-masked traceback** per failed job. | Product owner decision, 2026-12-16. |
| D14 | **Logs stay in Elasticsearch only.** No logs in ClickHouse, no OTLP log export. The UI links a job to its logs in Kibana; logs carry `trace.id` so Kibana and the trace view line up. | Product owner decision, 2026-12-16. |
| D15 | **The UI uses the one existing API token** (`REFLOWFY_API_TOKEN`). No users, roles or per-pipeline filtering. | Product owner decision, 2026-12-16. |
| D16 | **ClickHouse version: a current stable LTS release.** The exact minimum is fixed in phase 0 as the newest LTS line at that time, and e2e runs against it and the latest stable. | Product owner decision, 2026-12-16. |

**Verdict.** Worth doing if the UI needs history across executions (trends,
errors, slow steps, runs older than a day). Not worth it for small
deployments that only need "last 24 h": there, `JSONB` stats plus a rollup
table in Postgres is cheaper (§12.3).

---

## 1. Research findings

### 1.1 Postgres today: why analytics on it is hard

| Finding | Where | Consequence |
|---|---|---|
| Finished executions **and their jobs are deleted after 24 h** (`EXECUTION_RETENTION_HOURS=24`, hourly sweep) | `reflow_manager/content_dedup_scheduler.py::purge_expired_executions` | No history past a day. |
| Job metrics live in `jobs.stats`, typed `JSON` (not `JSONB`) | `store/models.py::Job.stats` | No index on any field; every aggregate parses JSON text per row. |
| `/stats/pipelines` joins `executions` × `jobs` over all rows | `reflow_manager/stats_routes.py::get_pipeline_stats` | Full scan of the hot `jobs` table on the database that runs claims, heartbeats and leases. |
| `jobs` is hot OLTP: claims, a heartbeat every 30 s per running job, outcome writes, lease sweeps, `SKIP LOCKED` polls | `worker/job_store.py`, `drive_loop.py`, `start_poller.py` | Analytical scans compete with the latency-critical write path and hold back vacuum. |
| No index on `jobs.completed_at` | `models.py`, `database.py` | Time-range queries on jobs are scans. |

### 1.2 Gaps found in the code (fix regardless of ClickHouse)

| Gap | Where | Effect | Fix (phase 1) |
|---|---|---|---|
| **Per-step detail is not stored.** `stats` keeps only `transformation_times` (name → seconds). Records in/out, mode, concurrency, position and per-step skips are computed (`AppliedStep`) but only written to a debug log. A name-keyed map also merges two steps with the same name. | `worker/job_stats.py::report_steps` | No way to answer "which step drops records / is slow" after the fact. | Add a `steps` list to `stats` (≈100–300 bytes per job row). |
| **The trigger of an execution is not stored** (`/run`, schedule, DLQ, `start_pipeline`, hook). Only `parent_execution_id` exists. | `store/models.py::Execution` | The UI cannot filter "scheduled runs" vs "manual runs". | New `executions.trigger` column, set where each start path calls `start.stage_execution` / `run_pipeline`. |
| **`pipeline_starts` is never purged.** The sweeper deletes only `executions` and `jobs`. | `content_dedup_scheduler.py` | The table grows forever. | Purge with the parent execution, after it is synced. |
| **Job traces are probably not linked to their run.** Planning and dispatch run on a plain `threading.Thread` (`start.py:114`) that does not receive the request's trace context, so the `traceparent` put into each job is most likely empty. The docs say "the manager opens a span per run", but no such span exists in the code. Not yet confirmed by running it. | `reflow_manager/start.py`, `pipeline_runner.build_job_payload`, `docs/observability.md` | Worker spans start as unrelated traces. | A planning span plus links (§4.3). |
| **Logs carry `otelTraceID`, not ECS `trace.id`**, so Kibana's logs↔traces link does not work. | `observability/tracing.py` (`LoggingInstrumentor`) + `ECSJSONFormatter` | Broken correlation today. | Emit ECS `trace.id` / `span.id` from the current span (§4.5). |

### 1.3 Observability today

| Signal | Today |
|---|---|
| Logs | ECS JSON to stdout and/or the customer's Elasticsearch (`LOG_DESTINATION`). |
| Metrics | `prometheus_client` on `/metrics` (api :8000, manager :8001, worker :9100). `/metrics` and `/health` are exempt from `REFLOWFY_API_TOKEN`. |
| Traces | OTel SDK, OTLP/HTTP, on when `OTEL_EXPORTER_OTLP_ENDPOINT` is set. FastAPI auto-instrumented; one attribute-less `process_job` span per job on the worker. |
| Autoscaling | KEDA on Kafka lag (independent of metrics). |

Metrics emitted today:

| Metric | Labels | Emitted by |
|---|---|---|
| `reflowfy_jobs_processed_total` | pipeline, status | worker |
| `reflowfy_jobs_failed_total` | pipeline, error_type | worker |
| `reflowfy_job_processing_duration_seconds` (histogram, 0.1–600 s) | pipeline | worker |
| `reflowfy_records_processed_total` | pipeline | worker |
| `reflowfy_records_skipped_total` | pipeline, transformation | worker |
| `reflowfy_records_deduplicated_total` | pipeline | worker |
| `reflowfy_step_retries_total` | pipeline, step | worker |
| `reflowfy_pipeline_starts_total` | pipeline, target, status | worker + manager |
| `reflowfy_pipeline_executions_total` | pipeline, mode | manager |
| `reflowfy_dlq_depth` | — | manager |
| `reflowfy_active_workers` | — | worker |
| `reflowfy_logs_dropped_total` | — | any service shipping logs to Elastic |
| process / GC metrics (`prometheus_client` defaults) | — | every service |

### 1.4 ClickStack (from the ClickHouse docs, checked 2026-12-11/14)

- **Components:** ClickHouse, the ClickStack/HyperDX UI, a preconfigured
  OpenTelemetry Collector, and **MongoDB** for the UI's own state (users,
  dashboards, alerts).
- **Schema:** `otel_logs`, `otel_traces`,
  `otel_metrics_{gauge,sum,histogram,exponential_histogram,summary}`.
  Attributes are `Map(LowCardinality(String), String)`; a `JSON`-typed schema
  is beta and not recommended as the default. Default TTL is 30 days.
- **Ingest:** OTLP gRPC 4317 / HTTP 4318. *"Without OpAMP, OIDC, or
  OTLP_AUTH_TOKEN, the standalone OTLP receiver has no authentication."*
- **Deployment:**
  - Helm chart v2 installs operators and CRDs first (ClickHouse Operator,
    MongoDB Operator). **Not usable for us** (air-gapped, no CRDs).
  - Helm chart v1 is in maintenance mode; its pages do not mention operators,
    but its manifests are unverified.
  - The all-in-one image is "not recommended for production".
  - A "UI only" image exists for an existing ClickHouse; it still needs
    MongoDB.
- **Licence:** described as "fully open source"; the licence name is not
  stated on the pages read. Confirm before redistributing anything (phase 0).
- **Consequence for this design:** we use **ClickStack's schema and
  conventions, not its deployment**. Reflowfy ships only the collector; the
  customer may run HyperDX against the same tables if they want it.

---

## 2. Architecture and ownership

```
                         Reflowfy Helm chart (namespace-scoped, no operators, no PVCs)
┌─────────────────────────────────────────────────────────────────────────────┐
│  UI (static files served by api) ─► api ─► reflow-manager ──► Postgres      │  ◄─ live state
│                                              │   ▲               (truth)    │
│                                              │   │ Kafka                    │
│                                              ▼   │                          │
│                                            workers                          │
│                                                                             │
│  api / manager / workers ── logs (ECS, trace.id) ──► customer Elasticsearch │
│  api / manager / workers ── OTLP traces ──────────► otel-collector ──────────┼──┐
│  /metrics (each pod)      ◄──────── scrape ────────────┘  (Deployment)      │  │
│  reflow-manager ── history sync (finished rows, every 10 s) ────────────────┼──┤
│  reflow-manager ── /analytics/* queries (read-only user) ───────────────────┼──┤
└─────────────────────────────────────────────────────────────────────────────┘  │
                                                                                 ▼
                                          Customer-provided ClickHouse (single node or cluster)
                                            db `reflowfy`: executions, job_outcomes, job_steps,
                                                           pipeline_starts, pipeline_hourly
                                            db `otel`:     otel_traces, otel_metrics_*   (no logs: D14)
                                          Optional, customer-run: HyperDX / Grafana on the same tables
```

| Layer | Owner | Writes | Reads |
|---|---|---|---|
| Postgres | Reflowfy chart or customer (unchanged) | manager, workers | manager, api |
| ClickHouse server | **customer** | — | — |
| `reflowfy.*` tables (history) | Reflowfy (schema via `reflowfy analytics init`) | manager sync | manager `/analytics/*` |
| `otel.*` tables (telemetry) | Reflowfy (schema via `reflowfy analytics init`) | collector | manager `/analytics/*`, optional HyperDX/Grafana |
| OTel Collector | Reflowfy chart | — | — |

### 2.1 Tiers (each opt-in)

| Tier | What is turned on | Gives |
|---|---|---|
| **T1, history** | `analytics.enabled` + a ClickHouse endpoint | History tables, `/analytics/*`, the UI's history screens |
| **T2, telemetry** | T1 + `telemetry.collector.enabled` | Traces (source → steps → destinations) and metrics in ClickHouse; the UI's job waterfall and system health. Logs stay in Elasticsearch (D14). |
| T3, customer's choice | HyperDX or Grafana, run by the customer | A general observability UI over the `otel.*` tables |

---

## 3. Deployment (air-gapped)

### 3.1 Helm values (all off by default)

```yaml
clickhouse:                        # customer-provided; Reflowfy never deploys it
  endpoint: ''                     # e.g. https://ch.internal:8443 (HTTP interface)
  cluster: ''                      # set when ClickHouse is a replicated cluster (ON CLUSTER DDL)
  existingSecret: ''               # keys: writer-password, reader-password, collector-password
  users: { writer: reflowfy_writer, reader: reflowfy_reader, collector: reflowfy_collector }
  caSecret: ''                     # private CA bundle (key ca.crt)
  databases: { analytics: reflowfy, telemetry: otel }

analytics:                         # T1 (manager + api only)
  enabled: false
  retentionDays: 30                # D11: history tables (executions, job_outcomes, job_steps, pipeline_starts)
  tracebackMaxChars: 4000          # D13: truncated traceback kept per failed job
  syncIntervalSeconds: 10
  syncBatch: 10000
  maxHoldHours: 72                 # cap on holding the Postgres purge while ClickHouse is down
  # The chart refuses retentionDays*24 < retention.failedExecutionHours: history
  # would expire before Postgres lets go of a failed run (fails `helm install`).

retention:                         # Postgres (existing + new)
  executionHours: 24               # EXECUTION_RETENTION_HOURS (unchanged)
  failedExecutionHours: 168        # FAILED_EXECUTION_RETENTION_HOURS (new, D8/D12; configurable, default 7 days)

telemetry:                         # T2
  collector:
    enabled: false
    image: { registry: '', repository: reflowfy/otel-collector, tag: '<pinned with the release>' }
    replicas: 2
    resources: { requests: { cpu: 200m, memory: 512Mi }, limits: { memory: 1Gi } }
    signals: { traces: true, metrics: true }   # no logs: they stay in Elasticsearch (D14)
    scrapeIntervalSeconds: 30
    retention: { tracesDays: 30, metricsDays: 30 }   # D11: default 30, each configurable
    persistentQueue: false         # true = PVC-backed buffer while ClickHouse is down (makes it stateful)
    authToken:                     # bearer token required from senders (on by default)
      enabled: true
      existingSecret: ''           # empty = the chart generates one and keeps it across upgrades
  traces:
    sampleRatio: '0.1'             # REFLOWFY_TRACE_SAMPLE_RATIO
    keepErrors: true               # REFLOWFY_TRACE_KEEP_ERRORS
    slowJobSeconds: ''             # REFLOWFY_TRACE_SLOW_JOB_SECONDS
    steps: true                    # REFLOWFY_TRACE_STEPS
```

`analytics.enabled` is the only switch: the chart turns it into
`ANALYTICS_ENABLED=true` on the manager and api. There is no separate
`ANALYTICS_BACKEND` variable (ClickHouse is the only backend).

When `telemetry.collector.enabled` is true, the chart points every service's
`OTEL_EXPORTER_OTLP_ENDPOINT` at the collector Service. With it false,
`observability.otel.endpoint` can still point at a collector the customer
already runs.

### 3.2 The collector

- **Kubernetes objects:**
  - a `Deployment` (2 replicas) with a `Service` (4317/4318) and a `ConfigMap`;
  - a namespaced `Role`/`RoleBinding` (get/list/watch pods) for scrape
    discovery;
  - `NetworkPolicy`: only Reflowfy pods may send to it, and it may reach only
    the ClickHouse endpoint.
  - **OTLP needs a token by default** (`bearertokenauth`, `authToken.enabled:
    true`). The chart generates the secret when none is given and mounts it
    on the services as `OTEL_EXPORTER_OTLP_HEADERS`. The NetworkPolicy alone
    is not enough: not every cluster enforces NetworkPolicies.
  - No CRDs, cluster roles or volumes (unless `persistentQueue`).
- **Image:** Reflowfy builds and publishes its **own minimal collector** with
  the OpenTelemetry Collector Builder. It contains only:
  - receivers: `otlp`, `prometheus`;
  - processors: `memory_limiter`, `batch`, `resource`;
  - exporter: `clickhouse`;
  - extensions: `health_check`, `bearertokenauth`.

  The `contrib` image would work, but has hundreds of components to mirror and
  scan offline. The image is pinned per Reflowfy release and runs as an
  arbitrary non-root UID (OpenShift `restricted-v2`).
- **Pipeline:** `otlp` + `prometheus` → `memory_limiter` → `batch` (about 5 s
  or 10k items) → `clickhouse` exporter. The exporter has table creation
  **off**, writes to the `otel` database as the insert-only collector user,
  over TLS with the mounted CA, and retries with an in-memory queue.
- **Scraping:** pod discovery restricted to the release's namespace and to
  pods annotated `reflowfy.io/scrape: "true"`. **Each pod is scraped**,
  never through a Service: the manager can run more than one replica, and a
  Service would hit a random pod on each scrape.
- **ClickHouse down:** the collector retries, then drops; this is visible in
  its own logs and metrics. That is acceptable because history (D3) does not
  pass through the collector. Only telemetry can be lost.

### 3.3 ClickHouse requirements on the customer side

- **Version (D16):** a current stable **LTS** release. Phase 0 fixes the
  minimum as the newest LTS line at that time. E2E runs against that LTS and
  the latest stable, and each Reflowfy release states the tested versions.
  The design relies on no experimental or beta feature (no `JSON` type, no
  refreshable views, no `MaterializedPostgreSQL`).
- **Single node or replicated cluster.** With `clickhouse.cluster` set, DDL is
  `ON CLUSTER` and uses `ReplicatedMergeTree` / `ReplicatedReplacingMergeTree`
  / `ReplicatedAggregatingMergeTree`, with `Distributed` tables for reads and
  writes.
- **Users and grants:**

  | User | Grants | Used by |
  |---|---|---|
  | writer | `INSERT, SELECT` on `reflowfy.*` | manager sync |
  | reader | `SELECT` on `reflowfy.*`, `otel.*`, profile `readonly=1`, `max_execution_time=10` | `/analytics/*` |
  | collector | `INSERT` on `otel.*` | collector |
  | DDL (one-off) | `CREATE/ALTER` on both databases | `reflowfy analytics init` |

- **Schema install:** either `reflowfy analytics init` with a DDL user, or a
  DBA runs the SQL printed by `reflowfy analytics init --print-sql`. Many DBAs
  prefer the second. Migrations are versioned (`reflowfy.schema_migrations`)
  and idempotent, and need no network beyond ClickHouse.
- **Capacity:** see §5.9 for volumes the customer sizes disks against.

### 3.4 Air-gap checklist

- Every image Reflowfy ships is pinned to a tag and listed with its digest in
  the release notes. With this design that is only the collector image beyond
  today's images.
- `clickhouse-connect` is included in the Reflowfy base image (extra
  `reflowfy[clickhouse]`), so nothing is fetched from PyPI at runtime.
- The UI's static files are built into the api image, with no CDN fonts,
  scripts or tiles.
- Phase 0 runs the collector (and, as a courtesy check, HyperDX) with egress
  blocked, to prove nothing phones home.
- `reflowfy deploy` fails early with a one-line error when an enabled tier's
  endpoint or image registry is unreachable (like `require_tool`).

### 3.5 Licences of what Reflowfy ships for this feature

| Component | Licence | Shipped by | What we must do |
|---|---|---|---|
| OpenTelemetry Collector (core + contrib components, incl. the ClickHouse exporter) | Apache-2.0 | Reflowfy (our own build) | Ship licence + `NOTICE`, keep copyright notices, state that the image is our build |
| OpenTelemetry Collector Builder (build tool only) | Apache-2.0 | not shipped | — |
| Go libraries compiled into the collector (e.g. `clickhouse-go`, Apache-2.0) | mostly Apache-2.0 / MIT / BSD (**not yet verified for our exact build**) | Reflowfy (inside the binary) | Scanned per build; listed in the third-party notices |
| `clickhouse-connect` (Python client) | Apache-2.0 | Reflowfy (base image, `reflowfy[clickhouse]` extra) | Listed in the third-party notices |
| ClickHouse server | Apache-2.0 | **customer** | — |
| Grafana ClickHouse data source plugin | Apache-2.0 | customer (optional) | — |
| HyperDX / ClickStack UI | not verified | customer (optional) | — (check only if a customer adopts it) |

Apache-2.0 allows redistribution inside a commercial, air-gapped product, with
no fee and no obligation to publish Reflowfy's own code.

**Compliance step in the build (phase 0 sets it up, phase 4 enforces it):**
1. Scan the built collector binary (e.g. `go-licenses`) and the Python
   dependencies of the base image.
2. **Fail the build** if a licence outside an allowlist appears (allowlist:
   Apache-2.0, MIT, BSD-2/3-Clause, ISC, MPL-2.0 as file-level only). Anything
   else needs an explicit decision recorded in the repo.
3. Generate `THIRD_PARTY_NOTICES` (licence texts and `NOTICE` contents) and
   ship it in the collector image (`/licenses/`) and in the release bundle,
   next to the image list with digests.

### 3.6 Local development

`docker-compose` gains a profile `analytics`: a ClickHouse server container
(standing in for the customer's) and the collector, so
`docker compose --profile analytics up` runs T1 + T2 locally. E2E infra uses
the same.

---

## 4. Telemetry (T2)

### 4.1 What the collector collects

| Signal | Contents | Typical delay |
|---|---|---|
| Metrics | Everything in §1.3's table plus process/GC metrics, from every api, manager and worker pod, labelled with pod and namespace | up to the scrape interval (30 s) |
| Traces | The span tree of §4.3 for every kept job, the manager's planning span per execution, and HTTP request spans (probes excluded) | a few seconds |

**Not collected:**
- logs: they stay in Elasticsearch (D14);
- job/execution history (that is the sync, §5);
- record contents;
- Kubernetes pod CPU/memory from the kubelet (needs cluster-wide access; the
  process metrics are the approximation);
- Kafka lag, Postgres, Elasticsearch or ClickHouse server internals (their own
  exporters).

### 4.2 Metrics: `/metrics` stays

No change in the services: `prometheus_client` and the endpoints stay as they
are. The collector is one more scraper; existing Prometheus/Grafana setups
keep working in parallel. Counters arrive in ClickHouse as cumulative sums.
Business numbers for the UI come from the history tables, not from these.

Later and optional: OTLP metrics push from the SDK, which would let the
worker drop its separate metrics port. Not planned; it would break Prometheus
users.

### 4.3 Traces: source → transformations → destinations

**One trace per job**, plus one **planning trace per execution**. Each job's
root span links to the planning span, and every span carries
`reflowfy.execution_id`. A run is then one query, without a single trace of
10,000 jobs that no viewer can open.

```
plan  (manager)                       pipeline=orders, execution=…, jobs_planned=120, rate_limit=…
  └─ define_source / split / save checkpoints

process_job  (worker)                 pipeline=orders, job 3/120, outcome=completed       [link → plan]
├─ source.fetch          ElasticSource                 records_out=1000           120 ms
├─ record_type.validate                                 in=1000 out=998 skipped=2
├─ transform add_tax     mode=batch                     in=998  out=998             15 ms
├─ transform enrich      mode=per_record concurrency=16 in=998  out=990 skipped=8
│     event: retry 1/3 TimeoutError (record 41)
├─ transform mask_pii    mode=skipped (should_apply_transformation declined)
├─ route by_region       destinations=3
├─ dedup                 claimed=990 dropped=0
└─ destination.send      fan_out
   ├─ send KafkaDestination   topic=orders-eu    records=410  ok
   ├─ send KafkaDestination   topic=orders-us    records=380  ok
   └─ send ApiDestination     host=crm.internal  records=200  ok   (event: retry 1/3 HTTP 503)
```

**Where each span hooks in:**

| Span | Code |
|---|---|
| `plan` | `reflow_manager/pipeline_runner.py` (phase 1), started in the planning thread; its context is put into each job's `metadata` (replaces today's empty `traceparent`) |
| `process_job` (exists; gains attributes and the link) | `worker/executor.py::execute_job` |
| `source.fetch` | `execution/job_runner.py::fetch_records` (fetch + materialise + step retries) |
| `record_type.validate` | `job_runner.check_record_type` |
| `transform <name>` | `execution/transformation_runner.py::_apply_steps`, one per step, from the same data as `AppliedStep` |
| `route <name>` | `destinations/record.py::RecordDestination.route` |
| `dedup` | the worker's content-dedup claim, only with `enable_duplicate_records=False` |
| `destination.send` + one child per destination group | `BaseDestination.send_with_retry` / `RecordDestination.send_with_retry` |

The job runner is shared with `reflowfy test`: without tracing configured the
spans are no-ops.

**Attribute rules:**
- **Allowed:** names, modes, counts, durations, outcome, error type, and where
  a destination writes (topic, host).
- **Never:** record contents, param values, credentials, Kafka keys, full
  URLs. Error messages go through the existing `mask_url_passwords_in_text`.
- **Per-record steps** get one span with counts, not one span per record.
  Per-record failures and retries are **span events**, capped at 20 per span
  with a dropped count. An event holds the record's position and the
  exception type, never its value.
- **Retries** (`RetryConfig`) are events on the step span. A failed step has
  `status=ERROR` and `exception.type`.
- **`process_job` carries the outcome** (`completed`, `failed`, `skipped`
  with the `SkipJob` reason, `deduplicated`, `retry_scheduled`), so a dropped
  job never looks like a success.
- **HTTP client spans** (httpx/requests auto-instrumentation) are **off by
  default**: a per-record API destination would produce one span per record.
- **Probe spans** for `/health` and `/metrics` are excluded
  (`OTEL_PYTHON_FASTAPI_EXCLUDED_URLS`).
- **`start_pipeline` children:** the child's planning span links to the
  parent job's span (the context is stored on the `pipeline_starts` row).

**Sampling, decided per job in the worker:** the SDK records every job's
spans (about a dozen, in memory). This is **not** an OpenTelemetry `Sampler`
(a sampler decides when a span starts, before the outcome is known). It is a
span processor, `JobSpanBuffer`, placed in front of the usual
`BatchSpanProcessor`:
- it holds the finished spans of each job's trace, keyed by trace id, at most
  `REFLOWFY_TRACE_MAX_BUFFERED_SPANS` (500) per job; above that, further
  spans are dropped and `process_job` gets a `reflowfy.spans_dropped` count;
- when `process_job` ends it decides: export if the job **failed**, was
  **slow** (over `slowJobSeconds`), or falls in the random sample
  (`sampleRatio`); otherwise discard the buffer;
- it writes the decision to the job's `JobStats` (`trace_id`, `trace_kept`),
  which reach the job row and therefore history (§5.5). The `JobStats`
  write happens after the decision, so the row always has it;
- spans not belonging to a job (manager, api requests) pass straight through.

No tail sampling in the collector is needed. That would be hard anyway: a
job's spans can reach different collector replicas.

**The trace id comes from the worker.** Each job is its own trace, with a
*link* to the planning span, so its trace id is created in the worker when
`process_job` starts. The manager's payload only carries the planning
context, never the job's trace id. History therefore reads the job's trace id
from `stats.trace_id`, not from the payload.

**Shutdown:** the tracer provider is flushed on worker drain and manager
shutdown.

### 4.4 Viewing traces

All spans land in one table, `otel.otel_traces`: one row per span, with
`TraceId`, `SpanId`, `ParentSpanId`, `SpanName`, `Timestamp`, `Duration`
(nanoseconds), `StatusCode`, `SpanAttributes` (map) and `Events.*` (retries,
per-record failures).

| Way | Available | Gives |
|---|---|---|
| **Reflowfy UI, Job detail** (planned) | after phases 3–5 | The source → transformations → destinations waterfall, opened from a job, an execution or the errors explorer |
| **Grafana + ClickHouse data source plugin** (Apache-2.0, maintained by ClickHouse) | now, if the customer runs Grafana | Trace waterfall and attribute search. Air-gapped: installed from a plugin archive. Check its trace view on our table layout in phase 0. |
| **SQL** (`clickhouse-client`, or ClickHouse's built-in web page `https://<clickhouse>:8443/play`) | always, no extra software | Raw rows; enough for debugging and for testing phases 0–4 |
| **HyperDX** | only if the customer runs it | A general trace and search UI over the same tables |

**Useful queries until the UI exists.**

A job's whole trace, in order:

```sql
SELECT SpanName, Timestamp, Duration / 1e6 AS ms, StatusCode,
       SpanAttributes['reflowfy.records_in']  AS rin,
       SpanAttributes['reflowfy.records_out'] AS rout
FROM otel.otel_traces
WHERE TraceId = (
    SELECT trace_id FROM reflowfy.job_outcomes WHERE job_id = {job_id:String} LIMIT 1)
ORDER BY Timestamp;
```

Failed jobs of a pipeline in the last hour, with the step that failed:

```sql
SELECT TraceId, SpanName, SpanAttributes['exception.type'] AS error, Timestamp
FROM otel.otel_traces
WHERE StatusCode = 'Error'
  AND SpanAttributes['reflowfy.pipeline'] = {pipeline:String}
  AND Timestamp > now() - INTERVAL 1 HOUR
ORDER BY Timestamp DESC;
```

Slowest transformation steps today:

```sql
SELECT SpanName, quantile(0.95)(Duration) / 1e6 AS p95_ms, count() AS spans
FROM otel.otel_traces
WHERE SpanName LIKE 'transform %' AND Timestamp > today()
GROUP BY SpanName ORDER BY p95_ms DESC;
```

**Sampling reminder:** every failed or slow job has a trace, and about 10% of
the others do. For a job with no trace, step timings and counts are still in
`reflowfy.job_steps`, which is never sampled.

**Who can see them:**
- **Through the Reflowfy UI:** anyone holding the API token (D15).
- **Directly in ClickHouse, Grafana or HyperDX:** whoever the customer's DBA
  grants `SELECT` on `otel.*`.
- Spans hold names, counts, durations, error types and destination
  topics/hosts, never record contents (§4.3), so they are safe to show to
  operators.

### 4.5 Logs: Elasticsearch only (D14)

- No change to where logs go: `LOG_DESTINATION` (`stdout | elastic | both`)
  and the existing `ElasticLogHandler` stay as they are. No `otlp` log
  destination and no `otel_logs` table.
- **One fix:** `ECSJSONFormatter` emits ECS `trace.id` and `span.id` from the
  current span (replacing the unused `otelTraceID`). A log line in Kibana then
  carries the same trace id as the span in ClickHouse.
- **The UI links to logs** instead of showing them. Job and Execution detail
  get "View logs in Kibana" links: a Kibana Discover URL filtered by `job_id`
  or `execution_id` (or `trace.id`) over the `reflowfy-logs-*` data view.
  This needs `KIBANA_URL` (optional; no link without it). The links point
  inside the customer's network, so it works air-gapped.
- **Sampled-out jobs still have a `trace.id` in their logs**, but no trace in
  ClickHouse. The UI offers "Open trace" only when `job_outcomes.trace_kept`
  is true; the Kibana link (by `job_id`) is always offered.

---

## 5. History (T1): the manager sync

### 5.1 Why the manager, not Postgres or ClickHouse

| Option | Verdict | Reason |
|---|---|---|
| **Manager sync** (`AnalyticsSync`, a `PeriodicTask`) | **Chosen** | Any Postgres. ClickHouse down never blocks Postgres or a job. The mapping ships, and is tested, with Reflowfy. It knows exactly what was copied, so the purge can wait for it. Outbound connection only. |
| Postgres extension pushing to ClickHouse (FDW + triggers / `pg_cron`) | No | Extensions are usually not allowed on managed or operator-run Postgres, and must be built and shipped offline. A trigger puts a ClickHouse call inside every job's commit. |
| Logical replication / CDC (`MaterializedPostgreSQL`, PeerDB, Debezium) | No | Needs `wal_level=logical`. A replication slot retains WAL while ClickHouse is down: **Postgres's disk fills and the product stops**. It also copies every heartbeat update. Debezium adds Kafka Connect. |
| ClickHouse pulls on a schedule (refreshable materialized view over `postgresql()`) | No as default; may be printed as unsupported SQL (`--print-pull-sql`) for DBAs who insist | The customer's ClickHouse needs credentials into Reflowfy's Postgres. The mapping moves into customer-owned SQL. Holding the purge until copied becomes fragile. |
| Workers insert directly | No | Every worker needs ClickHouse credentials; many small inserts; execution-level facts aren't on the worker. |

### 5.2 Sync mechanics (`reflow_manager/analytics_sync.py`)

- **What:**
  - executions in a terminal state;
  - jobs in a terminal state (`completed`, `failed`, `deduplicated`,
    `cancelled`);
  - `pipeline_starts` rows, by a new `updated_at` column set on every status
    change (`pending` → `started` | `failed`), so a row synced while
    `pending` is synced again when the poller starts or fails it (the newer
    version wins in ClickHouse).
  - Running work is never synced; live screens read Postgres.
- **When:** every `ANALYTICS_SYNC_INTERVAL_SECONDS` (default **10**), up to
  `ANALYTICS_SYNC_BATCH` (10 000) rows per stream per tick.
  - A full batch is followed immediately by the next one (drain after an
    outage or restart).
  - **Nudge:** the terminal listener that fires lifecycle hooks also wakes the
    syncer, so a finished execution reaches ClickHouse within a second or two.
- **Watermark:** a Postgres table `analytics_sync_state(stream, watermark_ts,
  watermark_id, owner, heartbeat_at)`.
  - The read is
    `WHERE completed_at > :ts OR (completed_at = :ts AND job_id > :id) ORDER BY completed_at, job_id LIMIT :batch`.
  - It needs a new index `idx_jobs_completed_at (completed_at, job_id)`, added
    with `IF NOT EXISTS` under `lock_timeout` like the other migrations.
- **One clock:** today the worker stamps `completed_at` with its own clock
  (`worker/job_store.py`), and cancel and lease expiry use the manager's
  (`reflow_manager/job_manager.py`). A worker whose clock runs behind would
  write rows below the watermark, and they would never be synced. Phase 1
  changes every write of `jobs.completed_at`, `executions.completed_at` and
  `pipeline_starts.updated_at` to the database's clock
  (`func.now()` / `statement_timestamp()`). The remaining gap is a row whose
  transaction commits after a later one; the reads cover it with a short
  overlap (`ANALYTICS_SYNC_OVERLAP_SECONDS`, default **30**, a commit
  delay, not a clock skew).
- **Exactly-once batches** (no in-memory key list):
  1. The syncer reads the next range and **writes it to
     `analytics_sync_state.pending_batch`** (stream, from-key, to-key, the
     sorted keys' hash) before inserting.
  2. It inserts the rows with
     `insert_deduplication_token = <stream>:<that hash>`.
  3. It moves the watermark to the range's end and clears `pending_batch`,
     in one Postgres transaction.
  4. After a crash or timeout, a `pending_batch` is resent first, **the same
     rows with the same token**, so ClickHouse drops the second copy.
  5. The overlap re-read only adds rows not yet sent: the syncer reads from
     `watermark − overlap` and skips keys whose `(job_id, completed_at)`
     already appears in ClickHouse for that window (one small `SELECT` on the
     primary key).
- **Insert deduplication must be switched on.** ClickHouse honours
  `insert_deduplication_token` on `Replicated*` tables by default, but **not
  on a plain `MergeTree` family table**, which is what a single-node customer
  has. Every history table is therefore created with
  `SETTINGS non_replicated_deduplication_window = 1000`, and inserts set
  `deduplicate_blocks_in_dependent_materialized_views = 1` so the rollup does
  not double count. `reflowfy analytics status` checks both, and the e2e
  test inserts one batch twice on a single node and expects one copy.
- **One syncer:** with several manager replicas, a lease row in
  `analytics_sync_state` (owner + heartbeat) decides who copies. Not an
  advisory lock, for the reason recorded in CLAUDE.md.
- **Failure:** `analytics_sync_failed` is logged at most once a minute, with a
  backoff of 5 s doubling to 60 s. Postgres keeps the rows (§5.3).
- **Load at 500k jobs/h:**
  - about 1,400 job rows and 7,000 step rows per 10 s tick;
  - one insert per table per tick, which suits ClickHouse;
  - one indexed range query on Postgres per tick.

### 5.3 Data lifecycle of one execution

| When | Postgres | ClickHouse | UI reads |
|---|---|---|---|
| Execution ends | Final state + `completed_at`; jobs stay; rate-limit row deleted; hooks fire; syncer nudged | — | Postgres |
| +1–30 s | unchanged | execution, job outcomes, steps, child runs copied | ClickHouse (finished runs), "synced Ns ago" |
| +24 h (`EXECUTION_RETENTION_HOURS`), runs without failed jobs | **deleted**, only if synced; otherwise held, up to `ANALYTICS_MAX_HOLD_HOURS` (72), then purged with `analytics_history_dropped` logged and counted | unchanged | ClickHouse |
| +7 days (`FAILED_EXECUTION_RETENTION_HOURS`, configurable), runs with failed jobs | deleted on the same "only if synced" rule | unchanged | ClickHouse |
| +`retentionDays` (default 30, configurable) | — | dropped by TTL | gone |

- **Retry window:** `POST /executions/{id}/retry-failed` works while the run is
  in Postgres, so for up to 7 days for a run with failures.
  - Retried jobs are synced as **new attempt rows**, and the execution row is
    replaced by its newer version when it ends again.
  - **A failure is synced before it can be retried.** `retry-failed` clears
    the failed job's `stats`, error and `completed_at`
    (`job_manager.requeue_failed`), so a failure not yet copied would vanish
    from history. The route therefore answers **409 "history not synced
    yet, try again in a moment"** while any failed job of the execution is
    above the sync watermark (normally for under 10 s; for longer only while
    ClickHouse is down, and then `?force=true` retries anyway and logs
    `analytics_history_skipped` with the job count). With analytics off
    nothing changes.
  - **Automatic retries (`job_retry`) are not separate rows.** A retry
    scheduled by the worker clears `completed_at` and puts the job back to
    `pending` (`worker/job_store.py`), so only the job's final outcome is a
    row. Its earlier errors are kept: `stats.error_history` (last 5, type +
    200-character message) becomes the `error_history` column and
    `retry_count` says how many were used.
  - The UI shows "retry possible until <date>", then "history only".
- **Optional refinement:** after 24 h, delete the *completed* jobs of a failed
  execution and keep only its failed ones. Postgres counts for that run then
  look partial, which is fine because finished runs are read from ClickHouse.
- **No re-run from history** (D12): 7 days in Postgres is enough. A longer
  window is a configuration change (`FAILED_EXECUTION_RETENTION_HOURS`), not a
  new feature.
- **`pipeline_starts`** rows are purged with their parent execution (§1.2).
- **`processed_records`** (dedup claims) keep their own 24 h purge and are
  not synced.

### 5.4 Postgres prerequisites (phase 1)

1. `steps` list in `jobs.stats`: per step `name`, `index`, `mode`,
   `concurrency`, `duration_s`, `records_in`, `records_out`,
   `records_skipped`, `skip_reasons` (bounded as today), from `AppliedStep` in
   `report_steps`.
2. `executions.trigger` (`api` | `schedule` | `dlq` | `start_pipeline` |
   `hook` | `cli`), set by each start path.
3. Index `idx_jobs_completed_at (completed_at, job_id)`.
4. `pipeline_starts` purge with its parent execution.
5. `FAILED_EXECUTION_RETENTION_HOURS` (default 168, configurable) and the
   "purge only if synced" hold.
6. ECS `trace.id` / `span.id` on log lines (§4.5).
7. The trace-link fix (§4.3 planning span), independent of ClickHouse.
8. `trace_id` and `trace_kept` in `jobs.stats`, written by the worker (§4.3).
9. Database clock for `jobs.completed_at` and `executions.completed_at`
   (§5.2), so no row is stamped by a worker's clock.
10. `pipeline_starts.updated_at`, set on every status change, with an index
    `(updated_at, execution_id)`.
11. `analytics_sync_state.pending_batch` (§5.2) and the `retry-failed` sync
    check (§5.3).

### 5.5 Tables in `reflowfy`

The `stats` JSON is exploded into typed columns **at sync time**. On a
cluster, each engine becomes its `Replicated…` variant with a `Distributed`
table in front.

```sql
CREATE TABLE reflowfy.job_outcomes (            -- one row per time a job reached a final state (see below)
    job_id String, execution_id String,
    pipeline_name LowCardinality(String), pipeline_folder LowCardinality(String),
    outcome LowCardinality(String),             -- completed|failed|skipped|deduplicated|cancelled (derived, see below)
    state LowCardinality(String),               -- the Postgres state as stored
    attempt_no UInt16,                          -- 1 + times this job was requeued by retry-failed
    error_type LowCardinality(String),
    error_message String CODEC(ZSTD(3)),        -- passwords masked
    error_traceback String CODEC(ZSTD(3)),      -- D13: truncated to tracebackMaxChars, passwords masked
    batch_number UInt32, attempts UInt16, retry_count UInt16, depth UInt8,
    records_input UInt32, records_output UInt32, records_skipped UInt32, records_deduplicated UInt32,
    destinations UInt16, destinations_failed_optional UInt16,
    duration_ms UInt32, destination_write_ms UInt32,
    step_retries Map(LowCardinality(String), UInt16),
    error_history Array(Tuple(type LowCardinality(String), message String)),   -- job_retry attempts
    skip_reasons Map(LowCardinality(String), UInt32),
    started_pipelines Map(LowCardinality(String), UInt32),
    created_at DateTime64(3,'UTC'), dispatched_at Nullable(DateTime64(3,'UTC')),
    completed_at DateTime64(3,'UTC'),
    trace_id String,                            -- from stats.trace_id (worker); joins to otel.otel_traces
    trace_kept Bool,                            -- false = sampled out, no spans exist
    synced_at DateTime64(3,'UTC') DEFAULT now64(3),
    INDEX idx_exec execution_id TYPE bloom_filter GRANULARITY 4,
    INDEX idx_err  error_type   TYPE set(100)     GRANULARITY 4
)
ENGINE = ReplacingMergeTree(synced_at)
PARTITION BY toYYYYMM(completed_at)
ORDER BY (pipeline_name, toStartOfHour(completed_at), job_id, completed_at)
TTL toDateTime(completed_at) + INTERVAL {retention_days} DAY
SETTINGS non_replicated_deduplication_window = 1000;

CREATE TABLE reflowfy.job_steps (               -- one row per step of a job attempt
    job_id String, execution_id String, pipeline_name LowCardinality(String),
    step_index UInt16, step_name LowCardinality(String),
    mode LowCardinality(String),                -- batch|async|per_record|route|validate|skipped
    concurrency Nullable(UInt16),
    duration_ms Float32, records_in UInt32, records_out UInt32, records_skipped UInt32,
    skip_reasons Map(LowCardinality(String), UInt32),
    completed_at DateTime64(3,'UTC'), synced_at DateTime64(3,'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(synced_at)
PARTITION BY toYYYYMM(completed_at)
ORDER BY (pipeline_name, step_name, toStartOfHour(completed_at), job_id, step_index, completed_at)
TTL toDateTime(completed_at) + INTERVAL {retention_days} DAY
SETTINGS non_replicated_deduplication_window = 1000;

CREATE TABLE reflowfy.executions (              -- one row per finished execution (newer version wins)
    execution_id String, pipeline_name LowCardinality(String),
    state LowCardinality(String), trigger LowCardinality(String),
    parent_execution_id String, depth UInt8,
    total_jobs UInt32, jobs_completed UInt32, jobs_failed UInt32,
    jobs_deduplicated UInt32, jobs_cancelled UInt32, jobs_skipped UInt32,
    records_in UInt64, records_out UInt64, records_skipped UInt64,   -- summed from its jobs
    rate_limit Nullable(Float32),
    error_message String CODEC(ZSTD(3)), hook_error String CODEC(ZSTD(3)),
    params_redacted String CODEC(ZSTD(3)),      -- redact_row() output as JSON text
    created_at DateTime64(3,'UTC'), completed_at DateTime64(3,'UTC'),
    synced_at DateTime64(3,'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(synced_at)
PARTITION BY toYYYYMM(created_at)
ORDER BY (pipeline_name, created_at, execution_id)
TTL toDateTime(completed_at) + INTERVAL {retention_days} DAY
SETTINGS non_replicated_deduplication_window = 1000;

CREATE TABLE reflowfy.pipeline_starts (
    parent_execution_id String, child_execution_id String,
    target LowCardinality(String), status LowCardinality(String),
    records UInt32, depth UInt8, error_message String CODEC(ZSTD(3)),
    created_at DateTime64(3,'UTC'), updated_at DateTime64(3,'UTC'),
    synced_at DateTime64(3,'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(updated_at)         -- the latest status wins
ORDER BY (parent_execution_id, child_execution_id)
TTL toDateTime(created_at) + INTERVAL {retention_days} DAY
SETTINGS non_replicated_deduplication_window = 1000;
```

**How `outcome` is derived** (`facts.job_outcome_row`, table-tested): Postgres
has no `skipped` state; a job dropped with `SkipJob` is stored `completed`
with `stats.skip_reason`. So: `state = completed` and `skip_reason` set →
`skipped`; otherwise `outcome = state` (`completed`, `failed`,
`deduplicated`, `cancelled`). A job cancelled before it ran has no `stats`;
its row has zero counts and an empty `trace_id`.

**Rows are attempts; most questions are about jobs.** A job requeued by
`/retry-failed` that then succeeds has two rows: `failed` (attempt 1) and
`completed` (attempt 2). Each query says which it counts:
- **Job outcomes** (success rate, execution breakdown, "failed jobs"): the
  latest row per job, `argMax(outcome, completed_at) … GROUP BY job_id`. A
  job that failed once and then succeeded counts as succeeded.
- **Failure events** (errors explorer, "how often does X fail"): every row,
  plus `error_history` for `job_retry` attempts. Labelled "failures", never
  "failed jobs".

**Rollup:** `reflowfy.pipeline_hourly`, an `AggregatingMergeTree` keyed by
(pipeline, hour, outcome) holding `countState`, `sumState(records_output)` and
`quantilesTDigestState(0.5,0.95,0.99)(duration_ms)`. It is fed by a
materialized view on `job_outcomes` and **computed by ClickHouse**; Reflowfy
writes nothing to it.

**The rollup trap:**
- A materialized view fires on insert, before `ReplacingMergeTree` collapses
  duplicates.
- Correctness of the rollup therefore depends on the sync inserting each
  attempt once (§5.2).
- Exact numbers for one execution or pipeline are read from `job_outcomes`
  with `FINAL` (cheap at that scope); the rollup serves wide time ranges.
- **The rollup counts attempts.** It is used only for volume and failure
  *event* charts (jobs run, records out, failures per hour, p95 duration).
  Success rate per pipeline uses `executions` (one row per run, newest
  version) or the per-job `argMax` above, never the rollup.

### 5.6 What is written to ClickHouse

| Table | Writer | One row per | Exists in Postgres today? |
|---|---|---|---|
| `reflowfy.executions` | sync | finished execution | yes, except `trigger` (new) and record totals (derived) |
| `reflowfy.job_outcomes` | sync | job reaching a final state (a `/retry-failed` re-run adds a row; `job_retry` attempts do not) | yes (columns from `stats`, including `trace_id`/`trace_kept`, which the worker adds in phase 1) |
| `reflowfy.job_steps` | sync | step of a job attempt | **only durations today**; needs the `steps` list (§5.4) |
| `reflowfy.pipeline_starts` | sync | child-run request | yes |
| `reflowfy.pipeline_hourly` | ClickHouse (materialized view) | pipeline × hour × outcome | derived |
| `reflowfy.schema_migrations` | `analytics init` | migration | — |
| `otel.otel_traces` | collector | span | no (telemetry) |
| `otel.otel_metrics_*` | collector | data point | no (scraped from `/metrics`) |

No logs are written to ClickHouse (D14).

### 5.7 Never written to ClickHouse

- Record contents or values: not in rows, spans or logs.
- `job_payload` (source descriptors, possibly with credentials) and raw
  `runtime_params`. Only the redacted form goes in.
- Credentials of any kind. URL passwords are masked everywhere.
- Working state: claim tokens, leases, `next_attempt_at`, dedup hashes,
  rate-limit buckets.
- Log lines (Elasticsearch only, D14).
- Untruncated tracebacks. The truncated one (D13) is the same text Postgres
  already stores in `jobs.error_traceback` and the routes already return,
  passed through the same password masking. **Note:** a traceback can quote an
  exception message, and that message may hold a value from a record. That
  exposure is identical to today's Postgres; the masking removes credentials,
  not data.

### 5.8 Redaction

Everything leaving Postgres goes through the existing `redact_row` /
`mask_url_passwords_in_text` (`reflow_manager/redaction.py`), the same path
every route uses.

### 5.9 Volume (provisional: estimates at 500k jobs/h, to be replaced by phase 0 measurements)

| Table | Rows/day | Note |
|---|---|---|
| `job_outcomes` | ~12M | |
| `job_steps` | ~60M | ≈5 steps per job |
| `executions`, `pipeline_starts` | small | depends on runs, not jobs |
| `otel_traces` | ~15–25M spans | 10% of jobs plus all failures, ~15 spans per job |
| `otel_metrics_*` | ~1M points | a few hundred series every 30 s |

History tables compress to tens of bytes per row. Expect **about 0.5–1.5
GB/day for `reflowfy.*`** at this rate (estimate), so roughly 15–45 GB at the
30-day default. Traces are likely the largest table at 30 days. Customers
short on disk lower `telemetry.collector.retention.tracesDays` first.

---

## 6. Analytics Query API (`/analytics/*`)

### 6.1 Principles

- **No SQL from the client.** One Python function per endpoint, one fixed
  SQL statement each. Values are ClickHouse server-side parameters
  (`{pipeline:String}`); columns and intervals come from allowlisted enums.
- **Bounded:**
  - a time range is always required (default 24 h, maximum
    `ANALYTICS_MAX_RANGE_DAYS`, which defaults to the history retention);
  - row limits and keyset cursors;
  - a `readonly=1` user with `max_execution_time` 10 s and `max_result_rows`.
- **Live plus history merge:** lists of executions return Postgres rows for
  running executions and ClickHouse rows for finished ones, deduplicated by
  `execution_id`.
- **One token (D15):** `REFLOWFY_API_TOKEN`, as on every other route. There
  are no users, roles or per-pipeline filtering. The UI asks for the token on
  first load, keeps it in the browser's session storage (cleared when the tab
  closes), and sends it as `Authorization: Bearer`. The api forwards to the
  manager like `api/schedule_routes.py`; ClickHouse credentials exist only on
  the manager.
  - Session storage can be read by any script on the page, so the UI loads
    **no third-party or inline scripts**, and the api serves it with a strict
    `Content-Security-Policy` (`default-src 'self'; script-src 'self';
    object-src 'none'; frame-ancestors 'none'`). A unit test checks the
    header; a UI change that needs an inline script is refused.
- **Typed responses** (Pydantic), so the OpenAPI document is the UI's
  contract.
- **Analytics off** (`analytics.enabled: false`): `/analytics/*` answers 404
  with a setup hint. The existing `/stats/*` routes stay.
- **Telemetry off (T1 only):** the endpoints that read `otel.*`
  (`/analytics/jobs/{id}/trace`, `/analytics/system`) answer **200 with
  `{"available": false, "reason": "telemetry not enabled"}`**, not an
  error, and the UI hides those panels. `ANALYTICS_TELEMETRY_ENABLED` (set by
  the chart from `telemetry.collector.enabled`, or by hand for a customer's
  own collector) says which applies. Sync lag is also on `/analytics/status`
  (read from `analytics_sync_state`, so it works without telemetry).

### 6.2 Endpoints

| Endpoint | Answers | Source |
|---|---|---|
| `GET /analytics/overview?from&to` | jobs, records and failures by outcome; top failing pipelines | `pipeline_hourly` |
| `GET /analytics/pipelines?from&to` | per pipeline: runs, success %, records, p95 job time, last run, sparkline | `executions`, `pipeline_hourly` |
| `GET /analytics/pipelines/{name}/timeseries?metric&interval&from&to` | charts: jobs, records_out, failures, p95_duration | `pipeline_hourly` (≥1 h), `job_outcomes` (<1 h) |
| `GET /analytics/pipelines/{name}/errors?from&to` | top error types, sample message, first/last seen, affected runs | `job_outcomes` |
| `GET /analytics/pipelines/{name}/steps?from&to` | per step p50/p95/p99, records in/out, skip rate | `job_steps` |
| `GET /analytics/pipelines/{name}/skip-reasons?from&to` | reasons × count over time | `job_outcomes`, `job_steps` |
| `GET /analytics/executions?pipeline&state&trigger&from&to&cursor` | all runs, including older than 24 h | `executions` + Postgres |
| `GET /analytics/executions/{id}` | summary, outcome breakdown, duration distribution, slowest jobs | `job_outcomes` |
| `GET /analytics/executions/{id}/jobs?outcome&error_type&cursor` | job search inside a run, after Postgres purged it | `job_outcomes` |
| `GET /analytics/executions/{id}/lineage` | tree of child runs with states (bounded by `PIPELINE_START_MAX_DEPTH`) | `pipeline_starts` + `executions` |
| `GET /analytics/jobs/{job_id}/trace` | the job's span tree (waterfall); "not kept (sampled out)" when `trace_kept` is false, without querying `otel_traces`; `available: false` without telemetry; includes the Kibana logs link when `KIBANA_URL` is set | `otel_traces` by `job_outcomes.trace_id` (**T2**) |
| `GET /analytics/jobs/{job_id}` | the job's outcome, steps and truncated traceback | `job_outcomes`, `job_steps` |
| `GET /analytics/system?from&to` | active workers, DLQ depth, Elasticsearch log lines dropped, CPU/memory per pod; `available: false` without telemetry | `otel_metrics_*` (**T2**) |
| `GET /analytics/status` | sync lag and watermark per stream, last error type, whether telemetry is enabled | `analytics_sync_state` (Postgres) |

### 6.3 Module layout and functions

```
reflowfy/analytics/                       # imports core + store only (layering rule, §9)
  settings.py   AnalyticsSettings.from_env() -> AnalyticsSettings | None      # None = disabled
  client.py     get_client(settings) -> Client  (lazy clickhouse_connect; extra reflowfy[clickhouse])
                ping(client) -> bool
  schema.py     MIGRATIONS: list[Migration(version, sql_single, sql_cluster)]
                ensure_schema(client, settings) -> int ; render_sql(settings) -> str   # --print-sql
  facts.py      (pure) job_outcome_row(job) / job_step_rows(job) / execution_row(execution, totals)
                pipeline_start_row(start) / outcome_of(job)   # trace_id/trace_kept read from stats
  queries.py    overview / pipelines / timeseries / errors / steps / skip_reasons / executions
                execution_detail / execution_jobs / lineage / job_detail / job_trace / system / status
  links.py      (pure) kibana_logs_url(kibana_url, job_id=…, execution_id=…, trace_id=…) -> str | None
  models.py     Pydantic responses + TimeRange, Interval, Metric enums

reflowfy/reflow_manager/
  analytics_sync.py    AnalyticsSync(PeriodicTask): tick() -> SyncReport ; nudge() ; lease + watermark
  analytics_routes.py  /analytics/* router (mounted when enabled; else 404 + hint)
  content_dedup_scheduler.py   purge_expired_executions(..., failed_retention_hours, synced_until)

reflowfy/api/analytics_routes.py     forwards /analytics/* to the manager (token; 404/422 pass-through; 502)
reflowfy/observability/logging.py    ECSJSONFormatter emits trace.id / span.id
reflowfy/observability/tracing.py    resource attrs, step-span helper, JobSpanBuffer processor, shutdown
reflowfy/cli/commands/analytics.py   reflowfy analytics init [--print-sql] | status | backfill --since 24h
deploy/otel-collector/               builder manifest (OCB) + collector config template
```

`reflowfy analytics backfill --since 24h` loads what Postgres still holds when
analytics is first enabled, so the UI is not empty on day one.

### 6.4 Environment variables (all optional)

```bash
ANALYTICS_ENABLED=false                  ANALYTICS_TELEMETRY_ENABLED=false
CLICKHOUSE_URL=https://ch.internal:8443
CLICKHOUSE_USER=reflowfy_writer          CLICKHOUSE_PASSWORD=...        # secret()-aware
CLICKHOUSE_QUERY_USER=reflowfy_reader    CLICKHOUSE_QUERY_PASSWORD=...
CLICKHOUSE_CLUSTER=                      CLICKHOUSE_CA_CERTS=/etc/reflowfy/ch/ca.crt
CLICKHOUSE_DATABASE=reflowfy             CLICKHOUSE_TELEMETRY_DATABASE=otel
ANALYTICS_RETENTION_DAYS=30              ANALYTICS_SYNC_INTERVAL_SECONDS=10
ANALYTICS_SYNC_BATCH=10000               ANALYTICS_SYNC_OVERLAP_SECONDS=30
ANALYTICS_MAX_HOLD_HOURS=72              ANALYTICS_MAX_RANGE_DAYS=30
ANALYTICS_TRACEBACK_MAX_CHARS=4000
FAILED_EXECUTION_RETENTION_HOURS=168
KIBANA_URL=https://kibana.internal       # optional: "View logs in Kibana" links
OTEL_EXPORTER_OTLP_ENDPOINT=http://<release>-otel-collector:4318
# Telemetry retention is set on the collector / table TTLs (Helm telemetry.collector.retention):
# traces 30 days, metrics 30 days by default.
REFLOWFY_TRACE_SAMPLE_RATIO=0.1          REFLOWFY_TRACE_KEEP_ERRORS=true
REFLOWFY_TRACE_SLOW_JOB_SECONDS=         REFLOWFY_TRACE_STEPS=true
REFLOWFY_TRACE_MAX_BUFFERED_SPANS=500
OTEL_EXPORTER_OTLP_HEADERS=Authorization=Bearer <collector token>   # set by the chart
```

---

## 7. How the UI uses it

| Screen | Shows | Source |
|---|---|---|
| Overview | jobs/records per hour, success rate, top failing pipelines, what is running now | `pipeline_hourly` + Postgres (running) |
| Pipelines | per pipeline: runs, success %, records, p95, last run, 7-day sparkline | `executions`, `pipeline_hourly` |
| Pipeline detail | trends, top errors, **slowest steps**, skip reasons | `pipeline_hourly`, `job_outcomes`, `job_steps` |
| Executions history | all runs, filter by pipeline, state, trigger, date | ClickHouse (finished) + Postgres (running) |
| Execution detail | live progress if running; outcome breakdown, slowest jobs, child-run tree; **Retry failed jobs** while in Postgres | Postgres + `job_outcomes` + `pipeline_starts` |
| Job detail | **source → transformations → destinations waterfall**, records per step, retries, error with truncated traceback, "View logs in Kibana" | `otel_traces`, `job_steps`, `job_outcomes`; logs via Kibana link |
| Errors explorer | error types across pipelines, first/last seen, affected runs, link to a failing job's trace | `job_outcomes` |
| System health | workers, DLQ depth, Elasticsearch log lines dropped, CPU/memory per pod (T2 only); **sync lag** (always) | `otel_metrics_*`, `/analytics/status` |

Example, "slowest steps":

```sql
SELECT step_name, mode, count() AS runs,
       quantile(0.5)(duration_ms) AS p50_ms, quantile(0.95)(duration_ms) AS p95_ms,
       sum(records_skipped) AS skipped
FROM reflowfy.job_steps
WHERE pipeline_name = {pipeline:String}
  AND completed_at >= {from:DateTime64} AND completed_at < {to:DateTime64}
GROUP BY step_name, mode
ORDER BY p95_ms DESC
```

**UI rules:**
- Running = Postgres (exact, immediate); finished = ClickHouse, with "synced
  Ns ago".
- Traces are sampled: Job detail says "trace not kept (sampled out)" when
  `trace_kept` is false, and offers no "Open trace" link. Counts, step timings and the error still show from
  `job_outcomes` / `job_steps`, which are never sampled.
- Ranges beyond a table's retention are greyed out.
- Counts are labelled for what they are: "failed jobs" (latest attempt per
  job) versus "failures" (every attempt), §5.5.
- Without telemetry (T1 only) the waterfall and system panels are hidden, not
  shown as errors.
- Static files are served by the api, with no external assets (air-gapped).
- Auth is the one API token (D15), entered once per browser session.
- Logs open in Kibana (D14); without `KIBANA_URL` the link is hidden.

---

## 8. Observability of the feature itself

| What | Log | Metric |
|---|---|---|
| Sync batch | `analytics_synced` (stream, rows, lag_s) | `reflowfy_analytics_rows_synced_total{stream}` |
| Sync failure | `analytics_sync_failed` (error type only, at most once a minute) | `reflowfy_analytics_sync_errors_total{stream}` |
| Lag (**the one alert to set**) | — | `reflowfy_analytics_sync_lag_seconds{stream}` |
| Purge held | `retention_waiting_for_analytics` | — |
| History dropped after max hold | `analytics_history_dropped` (warning) | `reflowfy_analytics_rows_dropped_total{stream}` |
| Query API | `analytics_query` (debug: name, duration, rows) | `reflowfy_analytics_query_seconds{query}` |
| Trace sampling | — | `reflowfy_traces_kept_total{reason}` (error, slow, sampled) |
| Span buffer overflow | `trace_spans_dropped` (debug, count) | `reflowfy_trace_spans_dropped_total` |
| Retry refused before sync | `analytics_retry_waiting_for_sync` (info) | — |
| Retry forced before sync | `analytics_history_skipped` (warning, job count) | `reflowfy_analytics_rows_dropped_total{stream="jobs"}` |

All of these appear on the manager's or worker's existing `/metrics`, so the
collector picks them up too. There is no new job state: job outcomes are
unchanged.

---

## 9. Fit with this repository's rules

- **Layering** (`tests/unit/test_layering.py`): add `"analytics": CONNECTORS |
  SERVICES` to `FORBIDDEN`. Sync and routes live in `reflow_manager`; workers
  never import `analytics`.
- **Optional dependency:** `clickhouse-connect` in a `clickhouse` extra,
  imported lazily (like `s3_source`). If it ships no types, the suppression is
  file-scoped to `analytics/client.py`.
- **Feature gates** (`docs/feature-workflow.md`): one coverage map per phase
  in `docs/features/analytics-*.toml`, each with unit, e2e and distributed
  tests and its observability table.
  - **Unit:**
    - `facts.py` is table-driven from real `JobStats.to_dict()` shapes;
    - SQL and parameters per query;
    - the sync against a fake client: watermark, overlap, pending batch
      resent with the same token after a crash, lease, nudge, purge hold,
      failed retention, backoff;
    - `outcome_of`: `SkipJob` → `skipped`, cancelled with no stats;
    - `retry-failed` answers 409 while a failed job is unsynced, and
      `?force=true` logs and counts;
    - `JobSpanBuffer`: keeps failed/slow/sampled, writes `trace_id` and
      `trace_kept` to stats, caps spans per job;
    - the CSP header on the UI's files;
    - Helm: `retentionDays * 24 < failedExecutionHours` fails rendering; the
      collector token is generated when none is given;
    - spans via an in-memory exporter: batch, per-record, skipped, route,
      fan-out, retries, `SkipJob`, failure; the sampler keeps errors at a 0%
      ratio.
  - **E2E** (`docker-compose.e2e-infra.yml` gains ClickHouse and the
    collector):
    - a run's history survives the 24 h purge and equals the Postgres stats;
    - **a batch inserted twice on a single-node ClickHouse is stored once**
      (`non_replicated_deduplication_window`), and the rollup counts it once;
    - a worker with a skewed clock (faked `completed_at` writer) loses no row;
    - a failed-then-retried job: two rows, counted once as succeeded in the
      execution breakdown;
    - `/analytics/*/trace` and `/analytics/system` with telemetry off;
    - each `/analytics/*` endpoint;
    - a job's spans arrive and `job_outcomes.trace_id` finds them;
    - `/metrics` series arrive;
    - a job's log line in the e2e Elasticsearch carries the same `trace.id`
      as its span in ClickHouse;
    - TTLs follow the configured retention (default 30 days);
    - against the pinned LTS and the latest stable ClickHouse.
  - **Distributed:**
    - ClickHouse counts equal the sink ledger (exactly once);
    - a manager restart mid-sync loses and doubles nothing;
    - a failed job's trace is always kept.
- **Docs:**
  - CLAUDE.md gets an "Analytics (ClickHouse)" section;
  - `docs/observability.md` gets the collector and OTLP paths, correcting the
    "span per run" claim;
  - new `docs/ANALYTICS.md` for customer setup (grants, `--print-sql`,
    sizing).

---

## 10. Phased plan

| Phase | Scope | Exit criterion | Size |
|---|---|---|---|
| **0. Spike** (throwaway branch) | ClickHouse (newest LTS) single node + a small replicated cluster; synthetic load of 30 days; minimal collector image built with OCB; collector with egress blocked; licence scan of the built collector + allowlist (§3.5); Grafana trace view checked on our tables | bytes/row and §6.2 query latency measured; cluster DDL works; nothing phones home; minimum ClickHouse LTS fixed; licence scan passes and `THIRD_PARTY_NOTICES` generated. **Go/no-go.** | 3–4 days |
| **1. Postgres and logging prerequisites** | `steps` in stats, `executions.trigger`, `jobs.completed_at` index, `pipeline_starts` purge and `updated_at`, `FAILED_EXECUTION_RETENTION_HOURS`, database clock for `completed_at`, planning span + trace-link fix, ECS `trace.id` on logs | each change passes its gates on its own; useful even without ClickHouse | ~1–1.5 weeks |
| **2. History sync (T1)** | `analytics/settings, client, schema, facts`; `AnalyticsSync` with lease, watermark, pending batch, nudge, purge hold, `retry-failed` sync check; `reflowfy analytics init/--print-sql/status/backfill`; Helm `clickhouse` + `analytics` values; compose profile | a run's history survives the purge and matches Postgres exactly | 1.5–2 weeks |
| **3. Query API** | `queries.py`, `models.py`, manager + api routers, live/history merge, limits | OpenAPI published; e2e per endpoint; p95 < 500 ms at spike scale | 1–1.5 weeks |
| **4. Collector + traces (T2)** | chart collector (Deployment, Service, Role, NetworkPolicy, generated OTLP token, config), published collector image, scrape annotations, span tree §4.3, `JobSpanBuffer` (+ `trace_id`/`trace_kept` in stats), shutdown flush, probe exclusion | a job's waterfall in `otel_traces` from fetch to every destination; metrics arrive; failed jobs always traced | ~1.5 weeks |
| **5. UI** | separate project on `/analytics/*` + existing live routes; token login; Kibana links | — | — |
| **6. Later, optional** | lower `EXECUTION_RETENTION_HOURS`; Kafka event ingestion for sub-second freshness; `--print-pull-sql` | — | — |

Phase 1 is worth doing whatever is decided about ClickHouse. Phases 2–3
deliver the UI's backend. Phase 4 can run in parallel with phase 3. With logs
staying in Elasticsearch (D14), the earlier OTLP-logs phase is dropped:
phases 1–4 are about 6–7.5 weeks. These sizes are guesses, revised after
phase 0.

---

## 11. Risks

| Risk | Mitigation |
|---|---|
| Customer ClickHouse varies (version, cluster or not, permissions, TLS) | Minimum version in e2e; single and cluster DDL; `--print-sql` for DBAs; `status` command checks grants and connectivity |
| Charts slightly wrong from duplicates (`ReplacingMergeTree` collapses only at merge; materialized views fire on insert) | Exactly-once inserts: a pending batch resent with the same token, `non_replicated_deduplication_window` on every table (single node ignores tokens otherwise); `FINAL` for exact per-run numbers; tests asserting counts equal Postgres |
| Attempts mistaken for jobs | Per-job `argMax` for job outcomes; the rollup only for volume/failure events; UI labels (§5.5, §7) |
| A failure lost by `retry-failed` before it was synced | The route waits for the sync (409), `force` is logged and counted (§5.3) |
| Clock skew between pods | Database clock for every watermark column (§5.2) |
| Unauthenticated OTLP ingest | Token on by default, plus the NetworkPolicy (§3.2) |
| Token in browser session storage read by an injected script | No third-party or inline scripts; strict CSP (§6.1) |
| Two copies of the truth | Clear UI rule (running = Postgres, finished = ClickHouse) and "synced Ns ago" |
| ClickHouse down for long | Purge held up to 72 h, then dropped with a log and metric; telemetry loss is visible in collector metrics |
| Trace volume | Sampling per job with errors and slow jobs always kept; per-record detail as capped events; HTTP spans off |
| Air-gap burden | Only one new image (minimal collector), pinned and listed; ClickHouse stays the customer's |
| Logs and traces in two stores (Elasticsearch, ClickHouse) | Shared `trace.id`, `job_id`, `execution_id`; the UI deep-links to Kibana |
| Tracebacks in history may quote record values from exception messages | Same exposure as Postgres today; truncated and password-masked; covered by ClickHouse retention |
| Scope creep into a general observability product | HyperDX/Grafana stay customer-run (D9); Reflowfy's UI shows Reflowfy-specific views |

---

## 12. Trade-offs

### 12.1 For

- History becomes possible: 30 days by default, longer if configured, with TTL per table, while Postgres stays
  small and fast.
- Analytical scans leave the hot OLTP database.
- High-cardinality data (job and execution ids, step names, error types) is
  fine in ClickHouse, unlike in Prometheus labels.
- Typed per-step data is queryable for the first time.
- One SQL store correlates outcomes, steps, traces and metrics
  (`trace_id`, `execution_id`); logs in Elasticsearch share the same ids.
- OTLP stays the protocol, so customers can send telemetry elsewhere instead.

### 12.2 Against

- Customers must run (or already run) ClickHouse.
- About 6–7.5 weeks of engineering (unmeasured guess) for phases 1–4 including the repository's
  gates, before UI work.
- More moving parts in the manager (sync, lease, purge coordination) and a
  new collector in the chart.
- Eventual consistency inside ClickHouse needs discipline (§5.5).

### 12.3 Alternatives

| Alternative | When it wins | Why not the default |
|---|---|---|
| Improved Postgres (`JSONB` stats, generated columns, an hourly rollup written at completion, longer execution retention, a read replica) | small or medium deployments | job history at 12M rows/day still hurts the OLTP database; rollups add writes to the hot path. Doing `JSONB` for `stats` is worth it regardless. |
| TimescaleDB | the team knows Postgres | often unavailable on managed or operator-run Postgres; still row-based for wide scans |
| Elasticsearch for everything | Elastic already run | costly retention, weak joins, another query language for the UI backend |
| Grafana LGTM (Loki/Tempo/Mimir) | pure ops telemetry | no SQL analytics over domain facts |
| Full ClickStack shipped by Reflowfy | — | operators/CRDs (Helm v2) and HyperDX + MongoDB to ship and patch offline |

---

## 13. Questions resolved (2026-12-16)

| Question | Answer | Recorded as |
|---|---|---|
| Retention in ClickHouse | Configurable, default 30 days | D11 |
| Failed-run retry window | 7 days is enough; configurable | D12 |
| Tracebacks in history | Yes, truncated and masked | D13 |
| Logs | Elasticsearch only | D14 |
| UI auth | One token | D15 |
| ClickHouse version | A current stable LTS | D16 |

Still to settle in phase 0: the exact minimum LTS version, the licence scan
of the Go libraries in our collector build (the collector itself is
Apache-2.0, §3.5), whether Grafana's trace view works on our tables (§4.4),
the trace-link bug confirmed by running it, and the volume and effort
figures (§5.9, §10), which are estimates until then.

## 14. Review against the code (2026-12-16)

Corrections made after reading the design against the code. Each is now part
of the section named.

| # | Problem found | Evidence | Fix (where) |
|---|---|---|---|
| R1 | History took a job's `trace_id` from the payload, but each job is its own trace created in the worker | §4.3, `worker/executor.py::execute_job` | Worker writes `trace_id`, `trace_kept` to `stats` (§4.3, §5.4 #8, §5.5) |
| R2 | `insert_deduplication_token` is ignored on non-replicated tables, so single-node customers would get duplicates | ClickHouse `non_replicated_deduplication_window` defaults to 0 | Setting on every table; e2e on a single node (§5.2, §5.5, §9) |
| R3 | The batch token was not stable across a restart (rows filtered differently, new token) | §5.2 previous design | `pending_batch` in Postgres, resent with the same token (§5.2) |
| R4 | `completed_at` is stamped by the worker's or manager's clock; a slow clock loses rows below the watermark | `worker/job_store.py`, `reflow_manager/job_manager.py` | Database clock; overlap only for commit delay (§5.2, §5.4 #9) |
| R5 | `/retry-failed` erases a failure's stats and error; during a ClickHouse outage it never reaches history | `job_manager.requeue_failed` | 409 until synced, `?force=true` logged and counted (§5.3, §8) |
| R6 | The rollup and breakdowns counted attempts as jobs | §5.5 previous design | Per-job `argMax`; rollup for volume/failure events only; UI labels (§5.5, §7) |
| R7 | "One row per attempt" was wrong for `job_retry`, whose attempts never get `completed_at` | `worker/job_store.py` (retry clears `completed_at`) | Stated; `error_history` column (§5.3, §5.5) |
| R8 | `skipped` is not a Postgres state | `JobStats.stored_state`, `stats.skip_reason` | Derivation rule (§5.5) |
| R9 | `pipeline_starts` rows change status after creation and had no watermark column | `store/models.py::PipelineStart` | `updated_at` column and stream (§5.2, §5.4 #10) |
| R10 | Trace and system endpoints need the collector (T2) but did not say so | §6.2 | `available: false` with T1 only; `/analytics/status` for sync lag (§6.1, §6.2) |
| R11 | `JobTraceSampler` is not a sampler and had no memory cap | OpenTelemetry samplers decide at span start | `JobSpanBuffer` with a per-job cap (§4.3) |
| R12 | Logs of sampled-out jobs point at traces that do not exist | §4.5 | UI shows "Open trace" only when `trace_kept` (§4.5, §7) |
| R13 | `ANALYTICS_BACKEND` vs `analytics.enabled` | §6.4 vs §3.1 | One switch, `ANALYTICS_ENABLED` (§3.1, §6.4) |
| R14 | OTLP ingest open unless a token was set | §3.1 | Token on by default, generated by the chart (§3.1, §3.2) |
| R15 | API token in session storage exposed to injected scripts | §6.1 | Strict CSP, no inline/third-party scripts (§6.1) |
| R16 | Volumes and effort presented as facts | §5.9, §10 | Marked provisional, revised after phase 0 |
| R17 | History could expire before Postgres frees a failed run | `retentionDays` vs `failedExecutionHours` | Chart refuses the combination (§3.1) |

Checked and found correct: cancelled jobs do get `completed_at`
(`job_manager.cancel_unstarted_jobs` sets it), so the `completed_at`
watermark covers them.

## Sources

- ClickStack overview: https://clickhouse.com/docs/clickstack/overview
- ClickStack table schemas: https://clickhouse.com/docs/clickstack/ingesting-data/schemas
- ClickStack Helm (v2): https://clickhouse.com/docs/clickstack/deployment/helm
- ClickStack Helm (v1): https://clickhouse.com/docs/clickstack/deployment/helm-v1
- ClickStack configuration: https://clickhouse.com/docs/clickstack/managing/config
- ClickStack architecture: https://clickhouse.com/docs/clickstack/architecture
- ClickStack deployment options: https://clickhouse.com/docs/clickstack/deployment
- Repository code is cited inline (paths relative to the repository root).
