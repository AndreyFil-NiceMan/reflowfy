# Observability

> Online: https://reflowfy.dev/operations/observability

Every Reflowfy service (API, ReflowManager, worker) emits three signals, all configured through environment variables:

| Signal | Where it goes | Typical UI |
|--------|---------------|------------|
| Logs | stdout, and optionally your Elasticsearch | Kibana |
| Metrics | Prometheus `/metrics` | Grafana |
| Traces | OpenTelemetry (OTLP), for example Elastic APM | Kibana APM |

On top of that, every job stores its own statistics in its database row, so you can ask "what happened to this job?" after the logs have rotated.

## Logs

Logs are one ECS-shaped JSON object per line:

```json
{
  "@timestamp": "2026-12-14T09:12:03.512Z",
  "log.level": "INFO",
  "message": "Job 6f1c…: enrich skipped 3 records ('customer not found' x3)",
  "event.action": "records_skipped",
  "service.name": "worker",
  "service.environment": "production",
  "execution_id": "4b0e…",
  "job_id": "6f1c…",
  "pipeline_name": "orders_sync",
  "records_skipped": 3
}
```

Every line carries `@timestamp`, `log.level`, `message`, `service.name`, `service.version`, `service.environment` and `host.name`; in Kubernetes also `kubernetes.pod.name`, `kubernetes.namespace` and `kubernetes.node.name`. Inside a job, `execution_id`, `job_id` and `pipeline_name` are bound automatically. A failure adds `error.type`, `error.message` and `error.stack_trace`.

**Filter on `event.action`, not on the message.** It is a stable snake_case name for what happened (`job_completed`, `job_failed`, `records_skipped`, ...).

### Logging from your own code

```python
from reflowfy import get_logger

logger = get_logger(__name__)


def define_destination(self, records, runtime_params):
    logger.info("Routing %d records", len(records), extra={"event": "orders_routed"})
    ...
```

- `get_logger(name)` returns the logger `reflowfy.<name>`, a child of the framework's logger, so your lines get its handlers and fields. In a pytest `caplog` filter use `logger.name`, not `__name__`.
- `extra=` fields are written to JSON log lines (`LOG_JSON=true`, the services' default). The plain-text format, which `reflowfy test` uses unless your shell sets `LOG_JSON`, shows only some of them: run `LOG_JSON=true reflowfy test ...` to see every field.
- Inside a job you do not need to pass `execution_id`, `job_id` or `pipeline_name`: they are already bound.
- Use `info` for decisions someone will ask about later ("why did nothing arrive?") and `debug` for volume.
- **Never log record contents or credentials.** Log counts.
- Do not name an `extra` key after an ECS object (`service`, `host`, `log`, `error`, ...). Such a key is moved to `labels.<key>`, because Elasticsearch would reject the line otherwise.
- Never log per record at high volume: log per job or per batch.

### Shipping logs to Elasticsearch

```bash
LOG_DESTINATION=elastic          # stdout (default) | elastic | both
ELASTIC_LOG_URL=https://your-es:9200
ELASTIC_LOG_USERNAME=elastic     # blank = no auth
ELASTIC_LOG_PASSWORD=your-password
ELASTIC_LOG_INDEX=reflowfy-logs  # daily index reflowfy-logs-YYYY.MM.DD
```

| Variable | Default | Description |
|----------|---------|-------------|
| `LOG_DESTINATION` | `stdout` | `stdout`, `elastic`, or `both`. `elastic` without `ELASTIC_LOG_URL` falls back to stdout, so logs are never lost silently. |
| `LOG_LEVEL` | `INFO` | Standard level name. |
| `LOG_JSON` | `true` | `false` prints text with the same context appended. |
| `ENVIRONMENT` | `local` | Sets `service.environment`; the Helm chart defaults it to `production`. |
| `ELASTIC_LOG_INDEX` | `reflowfy-logs` | Index prefix. |
| `ELASTIC_LOG_FLUSH_DOCS` | `2000` | Batch size of the shipper. |
| `ELASTIC_LOG_FLUSH_SECONDS` | `1` | Longest wait before a batch is shipped. |
| `ELASTIC_LOG_QUEUE_MAX` | `50000` | Lines buffered before the oldest are dropped. |
| `ELASTIC_LOG_VERIFY_CERTS`, `ELASTIC_LOG_CA_CERTS` | `false`, unset | TLS verification of the log cluster. |

The shipper batches on a background thread and never blocks job processing. If Elasticsearch is slow or down, lines are dropped oldest-first and counted in `reflowfy_logs_dropped_total`; a non-zero value means log loss, not job loss. `reflowfy test` ships its logs too (as `service.name: cli`) when `LOG_DESTINATION=elastic` is set.

### Key log events

| `event.action` | Service | Meaning |
|----------------|---------|---------|
| `run_accepted`, `run_undeclared_params` | manager | A run was accepted; it passed params the pipeline does not declare. |
| `plan_start`, `plan_complete`, `plan_aborted`, `plan_abandoned` | manager | Planning progress and its end. |
| `dispatch_stalled` | manager | No progress for 10 minutes. |
| `lease_expired`, `orphaned_jobs_requeued` | manager | Jobs whose worker vanished. |
| `execution_finished` | manager | The run ended. |
| `job_processing`, `job_completed`, `job_failed`, `job_empty` | worker | A job's lifecycle. |
| `job_dropped` | worker | Dropped by `SkipJob` (with `skip_reason`). |
| `records_skipped`, `record_skipped` | worker | Records dropped by `SkipRecord` (the second, per record, only when `extra=` was given). |
| `records_deduplicated`, `job_deduplicated` | worker | Content deduplication dropped records. |
| `job_redelivered`, `job_cancelled` | worker | A delivery skipped because the job was already claimed or cancelled. |
| `step_retry`, `job_retry_scheduled`, `job_retry_exhausted` | worker | [Retries](./retries.md). |
| `transform_declined` | worker | `should_apply_transformation` said no. |
| `records_routed`, `destination_optional_failed` | worker | Per-record destinations and `fan_out`. |
| `pipelines_started`, `pipeline_started`, `pipeline_start_failed` | worker / manager | [Chained runs](./chaining.md). |
| `hook_fired`, `hook_failed` | manager | Lifecycle hooks. |
| `schedule_trigger`, `schedule_paused`, `schedule_still_paused` | manager | [Schedules](./scheduling.md). |
| `auth_rejected` | API / manager | A request without a valid API token. |
| `job_lease_too_short` | manager / worker | The running lease is under 3 heartbeats. |

## Metrics

`GET /metrics` on the API (`:8000`) and the manager (`:8001`); the worker runs a standalone exporter on `METRICS_PORT` (default `9100`). `/metrics` and `/health` stay open even when `REFLOWFY_API_TOKEN` is set.

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `reflowfy_jobs_processed_total` | counter | `pipeline`, `status` | Jobs by outcome (below). |
| `reflowfy_jobs_failed_total` | counter | `pipeline`, `error_type` | Final failures by exception class. |
| `reflowfy_job_processing_duration_seconds` | histogram | `pipeline` | Time per job. |
| `reflowfy_records_processed_total` | counter | `pipeline` | Records sent. |
| `reflowfy_records_skipped_total` | counter | `pipeline`, `transformation` | Records dropped with `SkipRecord`, an invalid `record_type`, or `on_error="skip"`. |
| `reflowfy_records_deduplicated_total` | counter | `pipeline` | Records not sent because another job already sent them. |
| `reflowfy_step_retries_total` | counter | `pipeline`, `step` | Step retries inside jobs. |
| `reflowfy_pipeline_starts_total` | counter | `pipeline`, `target`, `status` | Child runs: `requested`, `dropped`, `started`, `failed`. |
| `reflowfy_pipeline_executions_total` | counter | `pipeline`, `mode` | Executions started. |
| `reflowfy_active_workers` | gauge | | Worker running (1) or stopped (0). |
| `reflowfy_dlq_depth` | gauge | | Pending entries in the DLQ queue. |
| `reflowfy_logs_dropped_total` | counter | | Log lines the Elasticsearch shipper dropped. |

`status` values of `reflowfy_jobs_processed_total`:

| Status | Meaning |
|--------|---------|
| `completed` | Sent its records. |
| `failed` | Failed for good. |
| `skipped` | Dropped with `SkipJob` (stored as `completed` with 0 records). |
| `deduplicated` | Every record had already been sent. |
| `retry_scheduled` | Failed and will run again (`job_retry`). |
| `redelivered` | A second delivery of a job already claimed; skipped. |
| `superseded` | Ran, but lost the job to another worker before saving its outcome. |
| `cancelled` | Its execution was cancelled before it ran. |
| `lease_expired` | Its worker vanished too often (`JOB_MAX_ATTEMPTS`). |
| `invalid` | A Kafka message that is not a job. |

Labels are low-cardinality on purpose. Never put an id, a message or a record value in a label: ids belong in logs and traces.

The scaffolded Docker Compose stack starts Prometheus (`:9090`) and Grafana (`:3000`) with a provisioned **Reflowfy Overview** dashboard.

## Job stats

Each job row has a `stats` JSON, returned by `GET /executions/{id}/jobs`:

| Field | Description |
|-------|-------------|
| `duration_seconds`, `start_time`, `end_time` | Timing. |
| `records_input`, `records_output` | Records fetched and sent. |
| `throughput_records_per_second` | Output rate. |
| `transformation_times` | Seconds per step. |
| `destination_write_time` | Seconds spent sending. |
| `records_skipped`, `record_skip_reasons` | Records dropped and why (`{"reason": count}`). |
| `skip_reason` | Why the job was dropped with `SkipJob`. |
| `records_deduplicated` | Records dropped by content deduplication. |
| `error`, `error_type` | For a failed job: the message and the exception class. |
| `step_retries` | `{step: retries}`, only when a step retried. |
| `retry_count`, `error_history`, `retry_scheduled`, `retry_in_seconds` | Only for a pipeline with `job_retry`. |
| `destinations`, `destinations_failed_optional` | Only for a per-record destination or `fan_out`. |
| `started_pipelines` | `{target: {runs, records}}`, only when the job started child runs. |

The rule throughout: a job that was dropped, deduplicated, skipped or retried never looks like an ordinary success, in logs, job stats **or** metrics.

## Traces

Tracing is off until you set an OTLP endpoint:

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://apm-server:8200
OTEL_TRACES_SAMPLER_ARG=0.1      # 10% head sampling
```

The API and manager are auto-instrumented. The manager opens a span per run and passes the trace context to the worker inside the job message, so a trace continues across the Kafka hop. When the optional `opentelemetry-instrumentation-logging` package is installed, log lines also carry the trace id, linking logs and traces.
