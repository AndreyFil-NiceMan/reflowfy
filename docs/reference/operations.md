# Logs, metrics, history, deployment, settings

## Observability

- **Logs:** `get_logger(__name__)` from `reflowfy`. Inside a worker job the execution, job and pipeline names are already bound. Never log record contents or credentials. `LOG_DESTINATION=elastic` ships logs to Elasticsearch, including from `reflowfy test` (`service.name: cli`).
- **Job stats** (JSON on the job row): records in, out, skipped (with reasons), deduplicated; `skip_reason`; per-step `transformation_times`; `timeline` (when each step ran, how long, and which failed); `step_retries`; `retry_count` and `error_history`; `destinations`; `destinations_failed_optional`; `started_pipelines`.
- **Metrics** (Prometheus at `/metrics`): `reflowfy_jobs_processed_total` with status values such as `completed`, `skipped`, `deduplicated`, `redelivered`, `superseded`, `cancelled`, `record_rate_stopped`, `dedup_waiting`, `retry_scheduled`, `lease_expired`; `reflowfy_jobs_failed_total` (by `error_type`); `reflowfy_records_processed_total`; `reflowfy_records_skipped_total`; `reflowfy_records_deduplicated_total`; `reflowfy_step_retries_total`; `reflowfy_pipeline_starts_total`.
- **Execution stats:** `/executions/{id}/stats` reports checkpoints, `jobs_cancelled`, `jobs_retry_scheduled`, hooks, `parent_execution_id`, `depth`, `child_pipelines`.

- **Traces** (`OTEL_EXPORTER_OTLP_ENDPOINT`): a trace per job with a span per step; failed and slow jobs are kept, others sampled. No record values.
- **History** (`ANALYTICS_ENABLED`, a ClickHouse you run): runs and jobs stay readable in the console and `/analytics/...` after PostgreSQL's copy is purged (`EXECUTION_RETENTION_HOURS`). It lives in one shard: when `CLICKHOUSE_URL` is found to reach servers with different rows, the copy stops (`HistorySplit`) and the log, `analytics status` and the console say so.

## Deployment

- **Local:** `reflowfy run` starts API, manager, Postgres and mock services through Docker Compose in `local` mode.
- **Distributed:** the same images with `EXECUTION_MODE=distributed`, Kafka, and a worker service from `Dockerfile.worker`.
- **Kubernetes and OpenShift:** `reflowfy deploy` installs the packaged Helm chart: API, manager and worker (`--platform openshift` creates Routes; `--platform kubernetes`, for Rancher or any other cluster, an Ingress), with options for registry, project, Kafka (and SASL, username, password or existing secret), namespace, image pull secret, in-cluster Postgres (image, route, password), worker count, tag, topic and group id, log destination and Elasticsearch log credentials. The other settings of `.env` (log level and format, SASL protocol and mechanism, tracing, run history) are sent too. `--env-from-secret NAME` gives every service the keys of a Secret, for the variables your pipelines read; in the chart, `extraEnv` and `extraEnvFrom`. Every setting of the chart (disk, memory, CPU, KEDA, nodes) can go in the project's `deploy/values.yaml`, which beats `.env`; `--values`, `--set` and `--dry-run` as in Helm.
- **KEDA:** autoscale workers from Kafka lag (`--keda`, `--keda-min`, `--keda-max`, `--keda-lag-threshold`).
- **Cluster access:** the pods get no Kubernetes API token; `automountServiceAccountToken: true` under `api`, `reflowManager` or `worker` gives that service one.
- **Worker pod:** 120 s termination grace for draining.
- **Images:** a base image holds the framework; service images install your project from `uv.lock`, run as user 10001 for OpenShift.

## Tunables (environment variables)

`EXECUTION_MODE`, `PIPELINE_MODULE`, `MAX_IN_FLIGHT_JOBS` (1000), `CHECKPOINT_BATCH_SIZE`, `DRIVER_LEASE_SECONDS` (60), `JOB_HEARTBEAT_SECONDS` (30), `JOB_RUNNING_LEASE_SECONDS` (300), `JOB_DISPATCH_LEASE_SECONDS` (3600), `JOB_MAX_ATTEMPTS` (3), `JOB_TIMEOUT_SECONDS` (0: off), `TRANSFORM_CONCURRENCY` (16), `FAILED_RECORDS_MAX_MB` (1024; what `on_error="keep"` may store, all runs together), `DESTINATION_POOL_IDLE_SECONDS` (300), `CONTENT_DEDUP_RETENTION_HOURS` (24), `CONTENT_DEDUP_PURGE_CHUNK_SIZE` (10,000), `EXECUTION_RETENTION_HOURS` (24), `DLQ_ARCHIVE_RETENTION_HOURS` (720), `HOOK_TIMEOUT_SECONDS` (60), `HOOK_SWEEP_INTERVAL_SECONDS` (300), `HOOK_SWEEP_WINDOW_HOURS` (24), `PIPELINE_START_POLL_SECONDS` (2), `PIPELINE_START_MAX_RECORDS` (10,000), `PIPELINE_START_MAX_DEPTH` (10), `REFLOWFY_API_TOKEN`, `DB_SESSION_KEEPALIVES`, `LOG_DESTINATION`, `REFLOWFY_NO_MENU`.
