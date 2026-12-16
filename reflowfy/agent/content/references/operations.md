# Operations: CLI, API, observability, deploy

## CLI

| Command | What it does |
| --- | --- |
| `reflowfy init [path] --name N [--agent claude\|opencode\|both] [--lock/--no-lock]` | Scaffold a project: `src/{pipelines,sources,destinations,transformations,queries}`, `pyproject.toml`, `uv.lock`, Dockerfiles, `.env`, `docker-compose.yml`, starter tests, agent context. |
| `reflowfy new pipeline <name> [--push]` | Scaffold a pipeline and its test. |
| `reflowfy new source \| destination \| transformation <name>` | Scaffold a reusable part. |
| `reflowfy test <pipeline or file>` | Run locally, no Docker. See testing. |
| `reflowfy run [--build] [--detach]` | Local Docker Compose stack in `local` mode. |
| `reflowfy build` | Build and push images (`--registry`, `--project`, `--push/--no-push`, `--no-cache`, `--tag`). |
| `reflowfy deploy` | Helm deploy to Kubernetes or OpenShift. |
| `reflowfy check` | `kubectl get pods`: cluster health only, not pipeline validation. |
| `reflowfy docs [topic]` | Print this documentation: no topic lists them. |
| `reflowfy skill install [path] --agent ...` | Write the agent context into an existing project. |
| `reflowfy version` | Print the version. |

## HTTP API

| Route | Purpose |
| --- | --- |
| `POST /pipelines/[folder/]<name>/run` | Typed run route per pipeline. Optional `mode`, `rate_limit` and `record_rate_limit`. A pipeline in `pipelines/team_a/` is served under a `team_a` tag. |
| `GET /pipelines`, `/pipelines/{name}` | Pipelines with parameters, folder, run path, schedules. |
| `GET /executions/{id}/status` | Public status. |
| `PATCH /executions/{id}/rate-limit` | Change a running run's `rate_limit` and/or `record_rate_limit` (also on the manager). |
| Manager: `POST /run`, `GET /executions/{id}/stats`, `/jobs`, `/errors`, `POST .../pause`, `/resume`, `/cancel`, `/retry-failed` | Run and run control. |
| `GET /overview`, `/pipelines`, `/failures`, `/dlq` (manager stats router) | Aggregates. |
| `GET /health`, `/metrics` | Always open, even with auth on. |
| `/schedules...`, `/dlq/...` | Schedules and the "run later" queue. |

## Logs, stats, metrics

- Logging: `get_logger(__name__)`. Inside a job, execution, job and pipeline names are already bound. Never log record contents or credentials. `LOG_DESTINATION=elastic` ships logs to Elasticsearch.
- Job stats (JSON on the job row): records in, out, skipped (with reasons), deduplicated; `skip_reason`; step timings; `step_retries`; `retry_count`; `destinations`; `started_pipelines`.
- Metrics at `/metrics`: `reflowfy_jobs_processed_total{status}` (`completed`, `skipped`, `deduplicated`, `redelivered`, `superseded`, `cancelled`, `record_rate_stopped`, `retry_scheduled`, `lease_expired`), `reflowfy_jobs_failed_total{error_type}`, `reflowfy_records_processed_total`, `reflowfy_records_skipped_total`, `reflowfy_records_deduplicated_total`, `reflowfy_step_retries_total`, `reflowfy_pipeline_starts_total`.
- Labels are low-cardinality only: never a message, an id or a record value.

## Modes and deployment

- `EXECUTION_MODE=local`: everything in the manager process (default compose stack). `distributed`: Kafka plus worker pods. The same pipeline code runs in both.
- `reflowfy deploy` installs Helm charts for API, manager and worker. Options include registry, project, Kafka (SASL, existing secret), namespace, image pull secret, in-cluster Postgres, workers, tag, topic, group id, log destination, and KEDA autoscaling from Kafka lag (`--keda`, `--keda-min`, `--keda-max`, `--keda-lag-threshold`).
- `reflowfy deploy --help` lists every flag; read it before writing a runbook. It has `--deploy-postgres/--no-deploy-postgres` (the second uses an external database, configured through `.env`), Kafka and log-destination flags, but **no flag for `REFLOWFY_API_TOKEN` or for your pipelines' own `secret("ENV")` variables**. Those reach the pods through the Helm chart values (`auth.apiToken` or `auth.existingSecret` for the API token) or a Kubernetes secret you create; say in your report that you could not verify how they are injected. The scaffold has no `.gitignore` and `reflowfy build` needs `uv.lock` (`uv lock`): add both before committing.
- Images: a base image holds the framework; service images install your project from `uv.lock` and run as user 10001 (OpenShift). `reflowfy build` and `run --build` need `pyproject.toml` and `uv.lock`.
- Workers get 120 s of termination grace to finish the job in hand.

## Environment variables

`EXECUTION_MODE`, `PIPELINE_MODULE` (default `pipelines`), `MAX_IN_FLIGHT_JOBS` (1000), `CHECKPOINT_BATCH_SIZE`, `DRIVER_LEASE_SECONDS` (60), `JOB_HEARTBEAT_SECONDS` (30), `JOB_RUNNING_LEASE_SECONDS` (300), `JOB_DISPATCH_LEASE_SECONDS` (3600), `JOB_MAX_ATTEMPTS` (3), `TRANSFORM_CONCURRENCY` (16), `DESTINATION_POOL_IDLE_SECONDS` (300), `CONTENT_DEDUP_RETENTION_HOURS` (24), `HOOK_TIMEOUT_SECONDS` (60), `PIPELINE_START_POLL_SECONDS` (2), `PIPELINE_START_MAX_RECORDS` (10000), `PIPELINE_START_MAX_DEPTH` (10), `REFLOWFY_API_TOKEN`, `LOG_DESTINATION`, `REFLOWFY_NO_MENU`.

## Dependencies

Use `uv add <package>`: it updates `pyproject.toml` and `uv.lock`. The images install exactly what `uv.lock` pins, so a stale lock fails the build.
