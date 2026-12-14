# ClickHouse / ClickStack for Reflowfy: logs, metrics, traces and UI analytics

Status: **proposal, not scheduled**. Research and plan only; no code changed.
Date: 2026-12-11.

## 0. TL;DR (the verdict)

**Yes, it is a good idea, with conditions.** Do it if the planned UI needs
history, meaning trends, failures and per-step timings across many executions.
Postgres cannot keep that history, by design or by schema. Use ClickHouse in two
separate layers, each optional, and treat each as a **feature of the
deployment**, not a requirement of the framework:

1. **Telemetry layer (ClickStack):** logs, metrics and traces over OTLP go to the
   ClickStack collector and then to ClickHouse `otel_*` tables, with HyperDX as the
   ops UI. Reflowfy already speaks OTLP for traces, so this is mostly configuration
   plus an OTLP log handler.
2. **Domain analytics layer (Reflowfy's own tables in ClickHouse):** typed
   `executions` / `jobs` / `job_steps` fact tables. The manager syncs them from
   Postgres. They are queried by a new **Analytics Query API** that the future
   Reflowfy UI calls. The UI never talks to ClickHouse directly.

Postgres stays the **source of truth and the live state** (pending, running,
leases, claims, dedup). ClickHouse holds **history and aggregates**. The rule for
the UI is: *live and current comes from Postgres, past and aggregate comes from
ClickHouse.*

**Build the domain layer before the telemetry layer.** It is what the UI needs,
and it is the part Postgres actually cannot do. Telemetry in ClickStack is a
cost and ops improvement over Elastic, not a new capability.

Do **not** do it if the deployment is small, for example a few thousand jobs a
day with only "last 24 h" views. Then Postgres with `JSONB` and a rollup table
is cheaper than running a second database (see §9).

### Revision 2026-12-14: air-gapped product, no operators

Reflowfy ships into **air-gapped** OpenShift clusters. That rules out
ClickHouse Cloud, the ClickStack Helm v2 chart (it installs operators and
cluster-scoped CRDs, and pulls their images), and anything fetched at install
or run time. The plan therefore becomes:

- **Ship in tiers. Each tier is opt-in, and each image must be mirrored and
  patched by the customer:**

  | Tier | Images | Gives |
  |---|---|---|
  | **T1, the default deliverable** | ClickHouse server | L2 history tables and the L3 `/analytics/*` API, which is what the Reflowfy UI needs |
  | T2 | + OpenTelemetry Collector | L1: logs, metrics and traces in ClickHouse |
  | T3 | + HyperDX UI + MongoDB | Ready-made observability UI and alerts (optional, not part of the product) |

- **Plain Kubernetes objects in Reflowfy's own chart.** No operators:
  - ClickHouse is a single-node `StatefulSet`; Keeper is added only if
    replication is ever needed.
  - The collector is a `Deployment`.
  - Every image is configurable as `registry/repository:tag` and pinned to an
    exact tag. The same goes for any vendored chart.
- **No network at runtime.**
  - `clickhouse-connect` is baked into the Reflowfy base image.
  - Schema migrations run from the Reflowfy image (`reflowfy analytics init`).
  - Each component is checked for phone-home (crash reports, usage telemetry,
    update checks, CDN fonts and scripts in the UI) with egress blocked, in the
    spike.

See §5.5 for the details. Where earlier sections mention ClickHouse Cloud or
the ClickStack Helm v2 chart, read them as superseded by this revision.

---

## 1. What exists today (research findings)

### 1.1 Postgres: why analytics on it is hard today

| Finding | Where | Consequence for a UI |
|---|---|---|
| Finished executions **and their jobs are deleted after 24 h** by default (`EXECUTION_RETENTION_HOURS=24`; 0 means keep forever) | `reflow_manager/content_dedup_scheduler.py::purge_expired_executions` | No history beyond a day. "Last 30 days of pipeline X" is impossible, not merely slow. |
| Per-job metrics live in `jobs.stats`, typed `JSON` (not `JSONB`) | `store/models.py::Job.stats` | No index on any field. `SUM(records_output)`, `p95(duration)` or the top `error_type` must parse every row's JSON text. |
| `/stats/pipelines` joins `executions` × `jobs` and groups by pipeline over **all rows** | `reflow_manager/stats_routes.py::get_pipeline_stats` | A full scan of `jobs`. At 500k jobs/h that is about 12M rows/day while retained. It runs on the same database the dispatch loop, the worker claims and the heartbeats write to. |
| `jobs` is hot OLTP: claim (`UPDATE … WHERE state IN`), heartbeat every 30 s per running job, outcome write, lease sweeps, `FOR UPDATE SKIP LOCKED` polls | `worker/job_store.py`, `drive_loop.py`, `start_poller.py` | Analytical scans compete for buffers and I/O with the write path, which is the latency-critical one. Long scans also hold back vacuum (dead tuples from heartbeats). |
| Indexes are on `execution_id`, `state`, `pipeline_name` and `completed_at` (executions). `jobs.completed_at` has none | `models.py`, `database.py` migrations | Time-range queries over jobs are scans. |
| Step timings, skip reasons, step retries and started pipelines are nested dicts inside `stats` | `worker/job_stats.py::JobStats.to_dict` | The analytics a pipeline author wants most ("which transformation is slow", "why are records skipped") are the hardest to query. |

### 1.2 Observability today

| Signal | Today | Code |
|---|---|---|
| Logs | ECS JSON to stdout and/or the user's Elasticsearch (`LOG_DESTINATION`), bulk shipper with drop-oldest | `observability/logging.py`, `elastic_handler.py` |
| Metrics | `prometheus_client` counters, histograms and gauges on `/metrics`, scraped by Prometheus, shown in Grafana | `observability/metrics.py`, `deploy/observability/` |
| Traces | OTel SDK and OTLP/HTTP exporter, enabled by `OTEL_EXPORTER_OTLP_ENDPOINT`, target Elastic APM. FastAPI is auto-instrumented, the `traceparent` rides in Kafka job `metadata`, and the worker has one `process_job` span | `observability/tracing.py`, `worker/executor.py`, `pipeline_runner.build_job_payload` |
| Autoscaling | KEDA scales workers on **Kafka lag**, not on Prometheus | `helm/.../worker.yaml` |

Metric labels are deliberately low-cardinality (pipeline, status, error_type),
so ids are not in metrics. Ids live in logs, in traces and in the job row
(`docs/observability.md`). In ClickHouse, high cardinality is fine, which is
one of the main gains.

### 1.3 ClickStack (verified against the ClickHouse docs, 2026-12-11)

- **Components:** ClickHouse (storage and query), the ClickStack/HyperDX UI, and
  a preconfigured OpenTelemetry Collector ("custom-built, preconfigured … with an
  opinionated schema"). **MongoDB** stores the UI's state: users, dashboards,
  alerts and saved visualisations.
- **Ingest:** OTLP over gRPC on port 4317 and HTTP on port 4318. *"Without OpAMP,
  OIDC, or OTLP_AUTH_TOKEN, the standalone OTLP receiver has no authentication."*
  Options are a static bearer token (`OTLP_AUTH_TOKEN`), OIDC, or per-team
  ingestion keys over OpAMP (port 4320).
- **Tables** (database `default`, changed with
  `HYPERDX_OTEL_EXPORTER_CLICKHOUSE_DATABASE`):
  - `otel_logs`: `PARTITION BY toDate(Timestamp)`,
    `ORDER BY (toStartOfFiveMinutes(Timestamp), ServiceName, Timestamp)`, TTL.
  - `otel_traces`: `ORDER BY (ServiceName, SpanName, toDateTime(Timestamp))`.
  - `otel_metrics_{gauge,sum,histogram,exponential_histogram,summary}`:
    `ORDER BY (ServiceName, MetricName, toStartOfHour(TimeUnix), cityHash64(Attributes), TimeUnix)`.
  - Attributes are `Map(LowCardinality(String), String)`. A native `JSON`
    attribute schema exists but is **beta and "not recommended as the
    default"**. Codecs are ZSTD(3), with Delta on time columns.
  - Default TTL is `720h` (30 days, `HYPERDX_OTEL_EXPORTER_TABLES_TTL`), with
    a separate TTL per signal.
- **Deployment:**
  - An all-in-one Docker image (`clickhouse/clickstack-all-in-one`) for local
    use.
  - Helm chart **v2**, installed in two steps: `clickstack-operators` (CRDs:
    ClickHouse Operator with `ClickHouseCluster`/`KeeperCluster`, MongoDB
    Kubernetes Operator with `MongoDBCommunity`), then `clickstack`.
  - Or an external or ClickHouse Cloud database
    (`clickhouse.enabled: false`, `CLICKHOUSE_ENDPOINT=tcp://host:9440?secure=true`).
  - The production notes suggest managing ClickHouse and the collector
    separately. PVCs survive `helm uninstall`.
- **Alerting:** built into the UI (a `checkAlerts` task every minute; webhook,
  Slack). PromQL support is behind `ENABLE_PROMQL` (default off), and remote write
  is optional.
- **Licence:** the docs say "fully open source" (repo `github.com/ClickHouse/ClickStack`).
  The docs pages did not name the licence. **Check the repo before adopting.**
  ClickHouse itself is Apache-2.0.

---

## 2. Target architecture

```
                               ┌──────────────────────── Reflowfy services ───────────────────────┐
HTTP → API ──► ReflowManager ──┤ Postgres (OLTP, source of truth, live state, 24 h)               │
                 │   ▲          │      │                                                           │
                 │   │ Kafka    │      │ (L2) AnalyticsSync: terminal rows, watermark, idempotent  │
                 ▼   │          │      ▼                                                           │
              Workers ─────────►│ ClickHouse  db `reflowfy`  : executions, jobs, job_steps,        │
                 │              │                              pipeline_starts, rollup MVs         │
                 │ OTLP         │             db `otel`      : otel_logs, otel_traces,             │
   api/manager/worker ─(L1)──► ClickStack OTel Collector ──►   otel_metrics_*                      │
                 /metrics ◄─ scrape (prometheus receiver) ─┘                                       │
                               └───────────────────────────────────────────────────────────────────┘
       Reflowfy UI (future) ──► API  /analytics/*  (L3 Query API: fixed, parameterised queries)
                     └──► deep links ──► HyperDX (logs/traces/metrics search, alerts)
```

### 2.1 The layers ("function layer")

| Layer | Responsibility | Lives in | Writes | Reads |
|---|---|---|---|---|
| L0 OLTP state | Plans, jobs, leases, claims, dedup, schedules | Postgres (unchanged) | manager, worker | manager, API |
| L1 Telemetry | Logs, metrics, traces for operations | ClickStack collector → ClickHouse `otel` db | OTel SDK in every service; collector scrapes `/metrics` | HyperDX, Grafana (ClickHouse datasource), L3 for correlation |
| L2 Domain facts | Typed history of executions, jobs, steps, starts | ClickHouse `reflowfy` db | `AnalyticsSync` on the manager (reads Postgres) | L3 only |
| L3 Query API | Named, parameterised analytical queries returning JSON | `reflowfy/analytics/queries.py` + routers on manager and API | — | the UI, scripts, `reflowfy` CLI |
| L4 UI | Reflowfy-specific pages; deep links to HyperDX for raw logs/traces | future | — | L3 + L0 (live) |

**Why L2 is separate from L1** and not "just logs": domain facts must be
**complete, typed and deduplicated**. A failure count shown in a UI must not
silently miss rows. The telemetry pipeline is **best-effort by design**: the
SDK batch processors drop when their queue is full, as `ElasticLogHandler` does
today. It also stores attributes as `Map(String, String)`, which needs a cast on
every query and has no types. Building the UI on log lines would bake both
problems into every chart.

---

## 3. L1: Telemetry to ClickStack

### 3.1 Traces (configuration, plus small fixes)

The existing OTLP/HTTP exporter works unchanged when pointed at the collector:

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://clickstack-otel-collector:4318
OTEL_EXPORTER_OTLP_HEADERS=authorization=<OTLP_AUTH_TOKEN>   # from a Secret
```

Fixes that apply whatever the backend is (they were the gaps found in the APM
research):

- **Resource attributes:** add `service.version`, `deployment.environment`
  (from `ENVIRONMENT`) and `k8s.pod.name` / `k8s.namespace.name` /
  `k8s.node.name`. Reuse `logging._kubernetes_fields` and `_service_version`.
- **Span attributes on `process_job`:** `reflowfy.execution_id`,
  `reflowfy.job_id`, `reflowfy.pipeline`, `reflowfy.outcome` (the `JobOutcome`
  value), and record counts in and out. Never record values.
- **Child spans:** `fetch`, one per transformation step (from `AppliedStep`),
  `route`, `dedup`, `send`. Do this behind
  `REFLOWFY_TRACE_STEPS=true|false` (default true), because at 500k jobs/h the
  number of spans per job sets storage cost.
- **Errors:** `span.record_exception(e)` and `set_status(ERROR)` on a failed job.
- **Shutdown:** `TracerProvider.shutdown()` on worker drain and manager
  lifespan exit, so the last batch is not lost.
- **Sampling:** keep `parentbased_traceidratio`. Optionally add tail sampling
  in the collector (`tail_sampling` processor: keep 100 % of error traces and
  N % of the rest). That is collector configuration, not Reflowfy code.
- **Children of `start_pipeline`:** a span **link** from the child execution's
  planning span to the parent job's span context, stored on the
  `pipeline_starts` row.

### 3.2 Logs: a new `otlp` destination

- `LOG_DESTINATION` accepts `stdout | elastic | otlp | both`, and a comma list
  (`stdout,otlp`). `both` keeps its meaning (`stdout,elastic`) for backward
  compatibility.
- New `observability/otel_logs.py`:
  - `build_otlp_log_handler(service_name) -> logging.Handler`: an OTel
    `LoggerProvider` with the same Resource as tracing,
    `BatchLogRecordProcessor(OTLPLogExporter())` and the SDK `LoggingHandler`.
  - A filter or adapter that copies the record's bound `log_context` / `extra`
    fields into **log attributes** under their own names (`execution_id`,
    `job_id`, `pipeline_name`, `event` → `event.action`). This mirrors what
    `ECSJSONFormatter` does, so a field is never dropped for missing an
    allowlist.
  - Trace correlation comes for free: the SDK fills `TraceId`/`SpanId` from the
    current span. This **fixes** the current mismatch where logs carry
    `otelTraceID`, which Kibana does not link.
- Drop accounting: the SDK's batch processor drops silently when full. Wrap the
  exporter so dropped and failed exports increment the existing
  `reflowfy_logs_dropped_total`, with a new `destination` label value `otlp`
  (`elastic` for the current handler). This keeps "log loss is visible" true.
- **Check at implementation time:** the Python OTel logs SDK has long lived
  under underscore modules (`opentelemetry.sdk._logs`). Pin a version and wrap
  it in one module so an API move touches one file.

### 3.3 Metrics: scrape, don't rewrite

Keep `prometheus_client` and `/metrics` as they are. Grafana dashboards, any
Prometheus users and the documented metric names keep working. The ClickStack
collector gets a `prometheus` receiver that scrapes the same endpoints
(Kubernetes pod service discovery by annotation, as Prometheus does). The data
lands in `otel_metrics_sum` / `_histogram` / `_gauge`.

- Zero Reflowfy code. Only collector configuration, Helm annotations
  (`prometheus.io/scrape`) and docs.
- Later, optionally, switch to the OTel metrics SDK with OTLP push, to drop the
  worker's separate `METRICS_PORT` server. Not needed now.
- Counters arrive as **cumulative** sums. Rates need `deltaSum` or `runningDifference`
  logic in queries. HyperDX handles this; the L3 API does not read
  `otel_metrics_*` for business numbers, which come from L2.

### 3.4 Elastic stays supported

Elastic users keep `LOG_DESTINATION=elastic` and APM over OTLP. ClickStack is
one more backend, not a replacement. Deprecating the Elastic handler is a
separate later decision (§8, phase 6).

---

## 4. L2: Domain analytics tables

### 4.1 Where facts come from: sync from Postgres (recommended)

| Option | How | Pros | Cons | Verdict |
|---|---|---|---|---|
| **A. Manager-side sync** (`AnalyticsSync`, a `PeriodicTask`) | Read terminal executions and jobs past a watermark; bulk insert into ClickHouse | No worker change. The Postgres row is already the exact, fenced outcome (claim token), so this is exactly what the system decided. Works in local **and** distributed mode. Retry-safe with dedup tokens. | Adds read load on Postgres (an index range scan of recent rows, small). Seconds to a minute of lag. The purge must wait for the sync. | **Choose** |
| B. Workers insert directly | `clickhouse-connect` from each worker after the outcome commit | Lowest lag | Every worker needs ClickHouse credentials and network access. Many small inserts ("too many parts") unless `async_insert`. A crash between the Postgres commit and the ClickHouse insert loses the row. Execution-level facts are not on the worker at all. | No |
| C. Events on Kafka + ClickHouse Kafka engine | Worker publishes `job_finished` to `reflow.events`; ClickHouse consumes | Decoupled, durable buffer | Local mode has no Kafka. A dual write (Postgres + Kafka) with no outbox is inconsistent. A Kafka engine table is more to operate. | Later, if lag must be under a second |
| D. CDC (PeerDB / ClickPipes / `MaterializedPostgreSQL`) | Logical replication | No app code | Replicates the hot table **with heartbeat churn** (an update every 30 s per running job). Needs `wal_level=logical`, often not allowed on managed Postgres or OpenShift. Untyped `stats` JSON still needs parsing. | No |

### 4.2 Sync design (`reflow_manager/analytics_sync.py`)

- **What is synced:**
  - Executions in a terminal state.
  - Jobs in a terminal state (`completed`, `failed`, `deduplicated`,
    `cancelled`).
  - `pipeline_starts` rows.
  - Running executions are **not** synced. Live progress stays a Postgres read.
- **Watermark:** a new Postgres table `analytics_sync_state(stream, watermark_ts, watermark_id)`.
  Each tick reads `WHERE completed_at > :ts OR (completed_at = :ts AND job_id > :id)`
  `ORDER BY completed_at, job_id LIMIT :batch` (default 10 000), inserts the
  batch, then advances the watermark in the same Postgres transaction as the
  read.
- **Needs an index:** `CREATE INDEX IF NOT EXISTS idx_jobs_completed_at ON jobs (completed_at, job_id)`.
  Add it in `database.py` the way the other `IF NOT EXISTS` migrations are, under
  `lock_timeout`.
- **Clock skew:** workers write `completed_at` with their own clock, so a row
  can commit with a `completed_at` older than the watermark. Read with an
  **overlap window** (`ANALYTICS_SYNC_OVERLAP_SECONDS`, default 120). Duplicates
  from the overlap are harmless because the tables deduplicate (below).
- **Idempotent inserts:** each batch is sent with
  `insert_deduplication_token = sha256(stream, first_key, last_key)`, so a
  retried batch after a timeout is not inserted twice. The tables are
  `ReplacingMergeTree(version)`, so the overlap window and re-synced rows
  collapse.
- **A job re-run after `/retry-failed`:** it terminates again with a new
  `completed_at` and is synced again. That is a **new attempt fact**, which is
  correct (see the table design below).
- **Purge coupling (must not be forgotten):** `purge_expired_executions` must
  only delete executions whose `completed_at` is behind the jobs **and**
  executions watermarks when analytics is enabled. Otherwise, with ClickHouse
  down for more than 24 h, history is lost for good. Log `retention_waiting_for_analytics`
  once per sweep while the purge is held back.
- **Backpressure:**
  - If ClickHouse is down, the sync logs `analytics_sync_failed` (at most once a
    minute), backs off 5 s doubling to 60 s like the drive loop, and Postgres
    keeps the rows (the held purge above).
  - Alert on lag. Postgres growth is bounded by how long the lag is tolerated:
    set `ANALYTICS_MAX_HOLD_HOURS` (default 72), after which the purge proceeds,
    logs `analytics_history_dropped` and counts it.
- **One syncer:** the manager may run more than one replica. Take a lease row
  in `analytics_sync_state` (owner + heartbeat), the same pattern as the
  execution driver lease. Not an advisory lock, for the reason recorded in
  CLAUDE.md.

### 4.3 Tables (`reflowfy` database)

Typed columns for everything the UI filters or aggregates on. The `stats` dict
is exploded **at sync time**, not at query time.

```sql
-- One row per terminal job ATTEMPT that reached the DB (a /retry-failed re-run is a 2nd row).
CREATE TABLE reflowfy.job_outcomes (
    job_id               String,
    execution_id         String,
    pipeline_name        LowCardinality(String),
    pipeline_folder      LowCardinality(String),
    outcome              LowCardinality(String),   -- completed|failed|deduplicated|cancelled|skipped
    state                LowCardinality(String),
    error_type           LowCardinality(String),
    error_message        String CODEC(ZSTD(3)),     -- already redacted (mask_url_passwords_in_text)
    batch_number         UInt32,
    attempts             UInt16,
    retry_count          UInt16,
    depth                UInt8,
    records_input        UInt32,
    records_output       UInt32,
    records_skipped      UInt32,
    records_deduplicated UInt32,
    destinations         UInt16,
    destinations_failed_optional UInt16,
    duration_ms          UInt32,
    destination_write_ms UInt32,
    step_retries         Map(LowCardinality(String), UInt16),
    skip_reasons         Map(LowCardinality(String), UInt32),
    started_pipelines    Map(LowCardinality(String), UInt32),   -- target -> runs
    created_at           DateTime64(3, 'UTC'),
    dispatched_at        Nullable(DateTime64(3, 'UTC')),
    completed_at         DateTime64(3, 'UTC'),
    trace_id             String,                    -- from metadata.traceparent: joins to otel_traces
    synced_at            DateTime64(3, 'UTC') DEFAULT now64(3),
    INDEX idx_exec execution_id TYPE bloom_filter GRANULARITY 4,
    INDEX idx_err  error_type   TYPE set(100)     GRANULARITY 4
)
ENGINE = ReplacingMergeTree(synced_at)
PARTITION BY toYYYYMM(completed_at)
ORDER BY (pipeline_name, toStartOfHour(completed_at), job_id, completed_at)
TTL toDateTime(completed_at) + INTERVAL {ANALYTICS_RETENTION_DAYS} DAY;

-- One row per transformation / route step of a job attempt (from transformation_times
-- and the AppliedStep data the worker already has).
CREATE TABLE reflowfy.job_steps (
    job_id String, execution_id String,
    pipeline_name LowCardinality(String),
    step_index UInt16, step_name LowCardinality(String),
    mode LowCardinality(String),                    -- batch|async|per_record|route|validate|skipped
    duration_ms Float32, records_in UInt32, records_out UInt32, records_skipped UInt32,
    completed_at DateTime64(3, 'UTC'), synced_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(synced_at)
PARTITION BY toYYYYMM(completed_at)
ORDER BY (pipeline_name, step_name, toStartOfHour(completed_at), job_id, step_index, completed_at)
TTL toDateTime(completed_at) + INTERVAL {ANALYTICS_RETENTION_DAYS} DAY;

CREATE TABLE reflowfy.executions (
    execution_id String, pipeline_name LowCardinality(String),
    state LowCardinality(String), parent_execution_id String, depth UInt8,
    total_jobs UInt32, jobs_completed UInt32, jobs_failed UInt32,
    jobs_deduplicated UInt32, jobs_cancelled UInt32,
    records_in UInt64, records_out UInt64, records_skipped UInt64,
    rate_limit Nullable(Float32), trigger LowCardinality(String),   -- api|schedule|dlq|start_pipeline|hook
    error_message String CODEC(ZSTD(3)), hook_error String CODEC(ZSTD(3)),
    params_redacted String CODEC(ZSTD(3)),          -- redact_row() output, JSON text
    created_at DateTime64(3,'UTC'), completed_at DateTime64(3,'UTC'),
    synced_at DateTime64(3,'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(synced_at)
PARTITION BY toYYYYMM(created_at)
ORDER BY (pipeline_name, created_at, execution_id)
TTL toDateTime(completed_at) + INTERVAL {ANALYTICS_RETENTION_DAYS} DAY;

CREATE TABLE reflowfy.pipeline_starts ( … parent_execution_id, child_execution_id, target,
    status, records UInt32, depth UInt8, error_message, created_at … )
ENGINE = ReplacingMergeTree(synced_at) ORDER BY (parent_execution_id, child_execution_id);
```

**Rollups for dashboards.** An `AggregatingMergeTree` table
`reflowfy.pipeline_hourly` (pipeline, hour, outcome → `countState`,
`sumState(records_output)`, `quantilesTDigestState(0.5,0.95,0.99)(duration_ms)`)
is fed by a materialized view on `job_outcomes`.

**The rollup trap.** A materialized view fires on **insert**, before
`ReplacingMergeTree` collapses duplicates, so overlap-window re-syncs would be
double counted in the rollup. Mitigations:

- Dedup in the **sync**, not only in the table: keep the last synced keys of the
  overlap window in memory, and in Postgres on restart. This makes the insert
  stream exactly once per job attempt.
- Also set `deduplicate_blocks_in_dependent_materialized_views=1` with the
  dedup token, so a retried batch is not double counted.

The UI's exact numbers for one execution or pipeline come from
`job_outcomes … FINAL` (cheap at that scope). The rollup is used for wide
time-range charts, where a rare duplicate is visible only as noise. Document
this. Do not hide it.

**Redaction:**

- Everything that leaves Postgres goes through the same `redact_row` /
  `mask_url_passwords_in_text` that the routes use (`reflow_manager/redaction.py`).
- `runtime_params` are stored redacted, as text, and never as columns.
- Record contents are never synced. The tables hold counts, types and names
  only.

### 4.4 Size (estimates, to check in the spike)

At 500k jobs/h, about 12M `job_outcomes` rows/day and around 5 steps/job, so
about 60M `job_steps` rows/day.

- With LowCardinality, Delta and ZSTD, rows like these typically compress to
  tens of bytes. Expect **about 0.5–1.5 GB/day for L2 at that rate**.
- 90 days is roughly 50–130 GB on disk.
- `otel_logs` dominates L1: 3–5 lines per job is about 50M lines/day. ClickHouse
  typically stores that several times smaller than Elasticsearch.

These numbers are **estimates, not measurements**. Phase 0 measures them.

---

## 5. L3: Analytics Query API

### 5.1 Principles

- **No SQL from the client.** Each endpoint is a named Python function with a
  fixed SQL template. Every value is a ClickHouse **server-side parameter**
  (`{pipeline:String}`), never formatted into the string. Columns and intervals
  come from allowlisted enums. This is the same lesson as `sql_source`'s bind
  parameters.
- **Bounded:**
  - Every query has a time range, with a default of 24 h and a configurable
    maximum (`ANALYTICS_MAX_RANGE_DAYS`, default 90).
  - Row limits, and keyset cursors for lists.
  - ClickHouse settings per query: `max_execution_time` (10 s) and
    `max_result_rows`, plus `readonly=1` on the query user.
- **Live and history merge rule:** endpoints that list executions return
  Postgres rows for non-terminal executions and ClickHouse rows for terminal
  ones, deduplicated by `execution_id`, so the UI has one list.
- **Same auth as everything else:** behind `REFLOWFY_API_TOKEN`. The API service
  forwards to the manager like `api/schedule_routes.py`, so ClickHouse
  credentials live on the manager only.
- **Responses** are typed with Pydantic models, so the generated OpenAPI is the
  UI's contract.

### 5.2 Endpoints (first set, chosen from the questions a UI must answer)

| Endpoint | Answers | Source |
|---|---|---|
| `GET /analytics/overview?from&to` | Jobs/records/failures per outcome, top failing pipelines | `pipeline_hourly` |
| `GET /analytics/pipelines?from&to` | Per-pipeline table: runs, success %, records, p95 job duration, last run | `executions`, `pipeline_hourly` |
| `GET /analytics/pipelines/{name}/timeseries?metric=jobs\|records_out\|failures\|p95_duration&interval=5m\|1h\|1d&from&to` | Charts | `pipeline_hourly` (≥1h) / `job_outcomes` (<1h) |
| `GET /analytics/pipelines/{name}/errors?from&to` | Top `error_type`, a sample message, first and last seen, affected executions | `job_outcomes` |
| `GET /analytics/pipelines/{name}/steps?from&to` | Per-step p50/p95/p99, records in/out, skip rate: "which transformation is slow" | `job_steps` |
| `GET /analytics/pipelines/{name}/skip-reasons?from&to` | Reasons × count over time | `job_outcomes.skip_reasons` (arrayJoin) |
| `GET /analytics/executions?pipeline&state&from&to&cursor` | History beyond 24 h, merged with live rows | `executions` + Postgres |
| `GET /analytics/executions/{id}` | Summary, job outcome histogram, duration distribution, slowest jobs | `job_outcomes` |
| `GET /analytics/executions/{id}/jobs?outcome&error_type&cursor` | Job search inside a run (after Postgres purged it) | `job_outcomes` |
| `GET /analytics/executions/{id}/lineage` | Tree of `start_pipeline` / `run_pipeline` children with states | `pipeline_starts` + `executions` (recursive, bounded by `PIPELINE_START_MAX_DEPTH`) |
| `GET /analytics/executions/{id}/telemetry-links` | HyperDX URLs for the run's logs and traces (filter `execution_id`, the `trace_id` list) | L1, built as URLs, not proxied |

### 5.3 Functions (module layout and signatures)

```
reflowfy/analytics/                      # imports core + store only (layering rule, see §7)
  __init__.py
  settings.py   AnalyticsSettings.from_env() -> AnalyticsSettings | None   # None = disabled
                fields: url, user, password (secret-aware), database, retention_days,
                        sync_interval_s, batch_size, overlap_s, max_range_days, max_hold_hours
  client.py     get_client(settings) -> ClickHouseClient   # lazy import clickhouse_connect;
                                                           # extra: pip install reflowfy[clickhouse]
                ping(client) -> bool
  schema.py     MIGRATIONS: list[Migration(version:int, sql:str)]
                ensure_schema(client, settings) -> int     # idempotent, versioned
                                                           # (reflowfy.schema_migrations table)
  facts.py      (pure, no I/O)
                job_outcome_row(job: Job) -> dict
                job_step_rows(job: Job) -> list[dict]
                execution_row(execution: Execution, job_totals: dict) -> dict
                pipeline_start_row(start: PipelineStart) -> dict
                trace_id_of(job_payload) -> str            # parses metadata.traceparent
  queries.py    (each: client + validated args -> typed result; one fixed SQL per function)
                overview(client, rng) / pipelines(client, rng) / timeseries(client, name, metric, interval, rng)
                errors(client, name, rng) / steps(client, name, rng) / skip_reasons(client, name, rng)
                executions(client, filters, rng, cursor) / execution_detail(client, id)
                execution_jobs(client, id, filters, cursor) / lineage(client, id, max_depth)
  models.py     Pydantic response models (the UI contract) + TimeRange, Interval, Metric enums

reflowfy/reflow_manager/
  analytics_sync.py    AnalyticsSync(PeriodicTask): tick() -> SyncReport
                       _sync_stream(stream, fetch_fn, to_rows_fn, table) ; lease + watermark helpers
  analytics_routes.py  FastAPI router /analytics/* (mounted only when settings enabled; else 404 + hint)
  content_dedup_scheduler.py  purge_expired_executions(..., hold_until: datetime | None)  # §4.2 coupling

reflowfy/api/analytics_routes.py   forwards /analytics/* to the manager (token, 404/422 pass-through, 502)
reflowfy/observability/otel_logs.py  build_otlp_log_handler(service_name)       # L1 logs
reflowfy/observability/tracing.py    resource attrs, child-span helper, shutdown  # L1 traces
reflowfy/cli/commands/analytics.py   `reflowfy analytics init|status|backfill`    # schema, lag, one-off load
```

`reflowfy analytics backfill --since 24h` loads what Postgres still holds when
analytics is first turned on, so the UI is not empty on day one.

### 5.4 Configuration (all optional; with none set, nothing changes)

```bash
# L2/L3
ANALYTICS_BACKEND=none|clickhouse          # default none
CLICKHOUSE_URL=https://ch:8443             # HTTP interface (clickhouse-connect)
CLICKHOUSE_USER=reflowfy_writer
CLICKHOUSE_PASSWORD=...                    # secret() aware; Helm Secret / existingSecret
CLICKHOUSE_QUERY_USER=reflowfy_reader      # readonly=1 user for L3 (optional; else same user)
CLICKHOUSE_DATABASE=reflowfy
CLICKHOUSE_CA_CERTS= / CLICKHOUSE_VERIFY=true
ANALYTICS_RETENTION_DAYS=90
ANALYTICS_SYNC_INTERVAL_SECONDS=10
ANALYTICS_SYNC_BATCH=10000
ANALYTICS_SYNC_OVERLAP_SECONDS=120
ANALYTICS_MAX_HOLD_HOURS=72
ANALYTICS_MAX_RANGE_DAYS=90
HYPERDX_URL=https://hyperdx.example        # for telemetry deep links (optional)

# L1
LOG_DESTINATION=stdout,otlp
OTEL_EXPORTER_OTLP_ENDPOINT=http://clickstack-otel-collector:4318
OTEL_EXPORTER_OTLP_HEADERS=authorization=...   # from Secret
REFLOWFY_TRACE_STEPS=true
```

Helm: an `analytics:` block (`enabled`, `clickhouse.url`, `existingSecret`,
`retentionDays`, …) on the manager and API only, and `observability.otel.headersSecret`
for all three services. Reflowfy's chart **does not use the ClickStack chart**:
it is an operator-based, two-step install with cluster-scoped CRDs. Instead
the chart gets its own optional, operator-free components (§5.5).

`docker-compose` gains an opt-in profile `analytics`: ClickHouse (T1), and the
collector (T2). HyperDX and MongoDB (T3) go behind a second profile,
`analytics-ui`.

### 5.5 Air-gapped deployment (no operators, no internet)

**Helm values** (all off by default):

```yaml
analytics:
  enabled: false
  clickhouse:
    deploy: true                 # false = use an existing in-network ClickHouse via url
    url: ''                      # when deploy: false
    image: { registry: '', repository: clickhouse/clickhouse-server, tag: '<pinned>' }
    persistence: { size: 200Gi, storageClass: '' }
    resources: { requests: { cpu: '2', memory: 8Gi }, limits: { memory: 16Gi } }
    existingSecret: ''           # writer / reader passwords
  retentionDays: 90
telemetry:
  collector:
    deploy: false                # T2
    image: { registry: '', repository: '<otel collector contrib or clickstack collector>', tag: '<pinned>' }
  hyperdx:
    deploy: false                # T3; needs mongodb
    image: { registry: '', repository: '<hyperdx ui>', tag: '<pinned>' }
  mongodb:
    deploy: false                # or uri: of an existing in-network MongoDB
    image: { registry: '', repository: mongo, tag: '<pinned>' }
```

- **ClickHouse objects:** a `StatefulSet` (1 replica) with a PVC, and a
  `ConfigMap` holding the `config.d`/`users.d` XML:
  - a writer user for the sync, and a `readonly=1` reader user for the L3 API;
  - crash reports and any outbound features off;
  - listen on HTTP 8123 (and 9000 for native clients);
  - a `Service`, and a `NetworkPolicy` that allows only manager pods (and the
    collector at T2) to reach it.
- **OpenShift `restricted-v2` SCC:** the ClickHouse image normally runs as
  UID 101. OpenShift assigns a random UID with GID 0. The spike must prove one
  of these works:
  - the image runs as-is with group-writable data and log dirs;
  - an `initContainer` fixes permissions;
  - Reflowfy publishes a derived image that is `chgrp 0` / `chmod g=u` (the
    pattern the Reflowfy service images already use with `USER 10001`, GID 0).
  - Asking customers for `anyuid` is the last resort.
- **Release bundle:** each Reflowfy release lists exactly which images (with
  digests) the tiers need, so customers can mirror them. A `reflowfy deploy`
  check fails early with a one-line error if an enabled tier's image registry
  is unreachable, consistent with `require_tool`.
- **Backups:** `BACKUP TABLE … TO Disk('backups', …)` to a PVC or in-network
  S3-compatible storage (MinIO), documented and scriptable by
  `reflowfy analytics backup`. The L2 data can also be rebuilt from Postgres
  only within the purge window, so backups matter for history.
- **Upgrades:** ClickHouse version is pinned per Reflowfy release and tested
  together in e2e. Schema migrations are versioned and idempotent and run at
  manager startup (or by `reflowfy analytics init`), with no network needed.

---

## 6. Observability of the feature itself (CLAUDE.md "Observability" rule)

| What | Log | Metric | Stats |
|---|---|---|---|
| Sync batch | `analytics_synced` info (stream, rows, lag_s) | `reflowfy_analytics_rows_synced_total{stream}` | — |
| Sync failure | `analytics_sync_failed` (error type, never the payload; at most once a minute) | `reflowfy_analytics_sync_errors_total{stream}` | — |
| Lag | — | `reflowfy_analytics_sync_lag_seconds{stream}` gauge (now − watermark), the one alert that matters | — |
| Purge held | `retention_waiting_for_analytics` | — | — |
| History dropped after max hold | `analytics_history_dropped` warning | `reflowfy_analytics_rows_dropped_total{stream}` | — |
| OTLP log loss | — | `reflowfy_logs_dropped_total{destination="otlp"}` | — |
| Query API | `analytics_query` debug (name, duration, rows) | `reflowfy_analytics_query_seconds{query}` histogram (`query` is the function name, low cardinality) | — |

There is no new job state and nothing in `JobStats`: the job's outcome is
unchanged.

---

## 7. Fit with this repo's rules

- **Layering** (`tests/unit/test_layering.py`): add `"analytics": CONNECTORS |
  SERVICES` to `FORBIDDEN`. `reflowfy/analytics` imports `core` and `store` only.
  The sync and routes live in `reflow_manager`. Workers never import
  `analytics`, so they need no ClickHouse access.
- **Optional dependency:** a `clickhouse` extra (`clickhouse-connect`), imported
  lazily like `s3_source`'s boto3. `pip install reflowfy` stays as it is today.
- **Type checking:** check whether `clickhouse-connect` ships types. If it does
  not, use a file-scoped suppression in `analytics/client.py` only, as for
  aiokafka. The rest stays strict-clean.
- **Feature gates** (`docs/feature-workflow.md`): one coverage map per phase,
  `docs/features/analytics-*.toml`.
  - **Unit:** `facts.py` is pure, so it gets table-driven tests from real
    `JobStats.to_dict()` shapes. `queries.py` is tested by asserting the SQL and
    parameters, plus a ClickHouse container in e2e. The sync is tested with a
    fake client: watermark, overlap, dedup token, lease, purge hold, backoff.
  - **E2E:** `docker-compose.e2e-infra.yml` gains `clickhouse/clickhouse-server`.
    Tests run a pipeline, wait for the sync, and assert
    `/analytics/executions/{id}` equals the Postgres stats, including after the
    purge.
  - **Distributed:** `tests/e2e_distributed` asserts the counts in ClickHouse
    equal the sink ledger (exactly once), and in chaos runs, that a manager
    restart mid-sync loses and doubles nothing.
- **Docs:**
  - CLAUDE.md gets a short "Analytics (ClickHouse)" section.
  - `docs/observability.md` gets the OTLP and ClickStack path.
  - A new `docs/ANALYTICS.md` covers user setup.

---

## 8. Phased plan

| Phase | Scope | Exit criterion | Rough size |
|---|---|---|---|
| **0. Spike** (throwaway branch) | ClickHouse server (pinned tag) in compose and on an OpenShift test namespace as a plain StatefulSet under `restricted-v2`; hand-write the `job_outcomes` DDL; a script loads 1 day of synthetic `JobStats` (12M rows); run collector + HyperDX with **egress blocked** | Measured bytes/row and §5.2 query latency at 90-day scale; ClickHouse runs under a random UID (or the fix is known); no component needs the internet; licences of ClickHouse, collector, HyperDX, MongoDB confirmed for redistribution. **Go/no-go here.** | 3–4 days |
| **0b. Packaging** | Chart templates of §5.5 (T1 first), pinned image list per release, compose `analytics` profiles, `reflowfy deploy` checks | Fresh air-gapped-style install (registry mirror only) of T1 works end to end | 1 week |
| **1. L2 foundation** | `analytics/settings, client, schema, facts`; `AnalyticsSync` + watermark/lease table + `jobs.completed_at` index; purge coupling; `reflowfy analytics init/status/backfill`; observability rows of §6 | E2E: a run's history survives the 24 h purge and matches the Postgres stats exactly | 1.5–2 weeks |
| **2. L3 Query API** | `queries.py`, `models.py`, manager + API routers, merge with live Postgres rows, auth, limits | OpenAPI published; e2e per endpoint; p95 < 500 ms at the spike's scale | 1–1.5 weeks |
| **3. L1 traces** | Resource attrs, job attributes, child spans (flag), error status, shutdown flush, `start_pipeline` links, headers secret in Helm/compose | A trace in HyperDX goes from `/run` → manager plan → Kafka → worker steps → send; `trace_id` in `job_outcomes` joins it | 1 week |
| **4. L1 logs + metrics** | `otel_logs.py`, `LOG_DESTINATION` lists, drop accounting; collector `prometheus` receiver config + pod annotations; compose `analytics` profile | Logs searchable by `execution_id` in HyperDX with a trace link; metrics charts match Grafana | 1 week |
| **5. UI** (separate project) | Reflowfy UI on the L3 API; HyperDX deep links for raw telemetry | — | — |
| **6. Optional later** | Lower `EXECUTION_RETENTION_HOURS` (e.g. 6 h) now that history lives in ClickHouse, which shrinks hot Postgres; decide on Elastic deprecation; Kafka-event ingestion (option C) if sub-second freshness is needed | — | — |

Phases 1–2 deliver the UI's backend without touching telemetry. Phases 3–4 can
run in parallel with them.

---

## 9. Trade-offs

### 9.1 For

- **History becomes possible.** Postgres purges at 24 h for good reasons
  (`jobs` is hot). ClickHouse keeps 90+ days cheaply, with TTL per table.
- **Postgres gets lighter.** Analytical scans leave the database that runs
  claims, heartbeats and leases. Retention can then be *shortened*, which helps
  vacuum and index size on the hot path.
- **The right shape for the questions.**
  - Group-bys over billions of rows, quantiles and time buckets are
    ClickHouse's core strength.
  - High-cardinality ids are fine, the opposite of Prometheus.
  - Typed per-step and skip-reason data becomes queryable for the first time.
- **One store, one query language for correlation.** `job_outcomes.trace_id` ⋈
  `otel_traces` ⋈ `otel_logs` by `execution_id`, in SQL. "Show the slowest 10 jobs
  of this run with their spans and error logs" is one query, not three UIs.
- **Cost.** Columnar compression typically makes logs and traces far cheaper to
  keep than in Elasticsearch. Check this in phase 0.
- **The OTel-native path already exists.** Traces are OTLP today. ClickStack
  adds a backend without new instrumentation lock-in: the same OTLP goes to
  Elastic APM, Tempo or Datadog.

### 9.2 Against and risks

- **Another stateful system.**
  - ClickHouse, Keeper (for replication) and MongoDB (for HyperDX state) all
    need backups, upgrades and disk monitoring.
  - ClickHouse has its own pitfalls: "too many parts" from small inserts
    (mitigated by batching in the sync and the collector's batching), merges
    competing with queries, and memory limits on heavy group-bys.
  - **This is the biggest cost**, and it lands on whoever runs Reflowfy.
- **Two copies of the truth.** Analytics lags by seconds to a minute and can
  differ from Postgres. The UI must state which is which (the merge rule in
  §5.1) and show "last synced at".
- **Eventual consistency inside ClickHouse.** `ReplacingMergeTree` collapses
  duplicates only at merge time. Correctness needs `FINAL` or `argMax`, and
  rollup materialized views need exactly-once inserts (§4.3). Mistakes here
  produce slightly wrong charts, not errors, which is the dangerous kind.
- **Operator-based install vs OpenShift.** ClickStack Helm v2 needs
  cluster-scoped CRDs and operators. Reflowfy explicitly targets OpenShift
  tenants, who often cannot install them, and the product is air-gapped.
  Mitigation (adopted): Reflowfy's own operator-free templates (§5.5), or an
  existing in-network ClickHouse; Reflowfy only needs a URL.
- **Air-gap burden.** Every extra image is mirrored, scanned and patched by the
  customer offline. That is why the default tier is ClickHouse alone and
  HyperDX + MongoDB are optional.
- **HyperDX maturity.** It is younger than Kibana or Grafana, and the `JSON`
  attribute schema is still beta. Mitigation: the Reflowfy UI depends on L2/L3
  (our schema), not on HyperDX. HyperDX is replaceable by Grafana's ClickHouse
  datasource over the same `otel_*` tables.
- **Telemetry in `Map(String,String)`.** Queries on attributes cast strings and
  scan maps. Fine for search, slower for aggregation. That is why business
  numbers come from L2, not from logs.
- **Framework adoption cost.** Reflowfy is a pip package. If analytics becomes
  required, every user must run ClickHouse. **Keep it opt-in.** With it off,
  `/analytics/*` answers 404 with a setup hint, and the existing `/stats/*`
  routes stay.
- **More surface to secure.** ClickHouse credentials, an unauthenticated OTLP
  receiver unless `OTLP_AUTH_TOKEN` is set, and HyperDX access to logs that may
  hold error messages.
  - Redaction already strips credentials. Record contents are never logged or
    synced, by existing rule.
- **Engineering effort.** About 4–6 weeks for phases 1–4 including the
  repository's gates, before any UI work.

### 9.3 Alternatives considered

| Alternative | When it wins | Why not chosen as the default |
|---|---|---|
| **Postgres, improved**: `stats` → `JSONB` + generated columns, an hourly `pipeline_hourly` rollup table written at job completion, longer retention for executions only, a read replica for the UI | Small or medium deployments; nobody wants another database | Rollups at completion add writes to the hot path. History of *jobs* still hurts at 12M/day. A replica reduces contention but not scan cost. **A good interim step either way:** `JSONB` for `stats` is worth doing regardless. |
| **TimescaleDB** (Postgres extension) | The team knows Postgres; continuous aggregates | Often not available on managed Postgres or OpenShift. Still row-based for wide scans. Mixing a hypertable into the OLTP schema is invasive. |
| **Elasticsearch for everything** (already integrated for logs) | Elastic is already run and paid for | Expensive retention, weak joins, aggregations less flexible than SQL, and a second query language for the UI backend. |
| **Grafana LGTM** (Loki/Tempo/Mimir) | Pure ops telemetry | No SQL analytics over domain facts. The UI's core needs would still need a database. |
| **Separate OLAP without ClickStack** (plain ClickHouse + Grafana) | You want ClickHouse for L2 but not HyperDX/MongoDB | A valid variant: L2/L3 do not depend on ClickStack. **The design keeps this possible on purpose.** |

### 9.4 Recommendation in one line

Build **L2 + L3 on one self-hosted ClickHouse** (high value, Postgres cannot do
it), shipped by Reflowfy's chart without operators. Make L1 **ClickStack-ready
through plain OTLP** (low cost, no lock-in), with the collector as an add-on and
HyperDX optional. Keep everything **opt-in**. Gate everything on the phase-0
measurements, run with egress blocked.

---

## 10. Open questions for you

1. **Deployment target** (air-gapped): does the Reflowfy chart deploy ClickHouse
   itself (§5.5), or do some customers already run an in-network ClickHouse to
   point at? Is HyperDX (T3) wanted at all, or will the Reflowfy UI be the only
   UI?
2. **Retention:** how far back should the UI look (30/90/365 days)? This sizes
   disks and TTLs.
3. **Freshness:** is "within about 10–30 s" enough for history views? Live
   progress stays real-time from Postgres either way.
4. **Elastic:** keep it as a supported log backend long-term, or plan to
   deprecate it once ClickStack works?
5. **UI auth:** is one API token enough, or will the UI need users and roles?
   That affects whether L3 needs per-pipeline access filtering.
6. **Who runs it:** the Reflowfy deployer, or a platform team? That decides
   whether the compose profile and docs are enough, or whether a Helm path is
   needed.

## Sources

- ClickStack overview: https://clickhouse.com/docs/clickstack/overview
- ClickStack table schemas: https://clickhouse.com/docs/clickstack/ingesting-data/schemas
- ClickStack Helm (v2): https://clickhouse.com/docs/clickstack/deployment/helm
- ClickStack configuration: https://clickhouse.com/docs/clickstack/managing/config
- ClickStack architecture: https://clickhouse.com/docs/clickstack/architecture
- Repository code cited inline (paths relative to the repo root).
