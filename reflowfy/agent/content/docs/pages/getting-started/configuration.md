# Configuration

> Online: https://reflowfy.dev/getting-started/configuration

Reflowfy is configured in two places:

- **`.env`** at your project root, scaffolded by `reflowfy init`. The CLI (`build`, `deploy`)
  and `docker-compose.yml` read it: registry, Kafka, database, KEDA, logging.
- **Environment variables of the services** (API, ReflowManager, worker). Most have sensible
  defaults; tune them in `docker-compose.yml` locally, or on the deployments in Kubernetes.

Pipeline behaviour (parameters, rate limits, retries, deduplication) lives in your pipeline
code, not in environment variables. There is no global default rate limit: a pipeline with no
rate limit runs unlimited.

## The `.env` file

`reflowfy init` writes `.env` with mode `600` and fills a random `POSTGRES_PASSWORD`. It can hold
credentials, so keep it out of git (the scaffold has no `.gitignore`: add one).

**CLI flags override `.env`.** Every deployment variable below has a `reflowfy deploy` (or
`reflowfy build`) flag; a flag, when given, wins. See [`reflowfy deploy`](../cli/deploy.md).

### Images and registry

| Variable | Default | Description |
|---|---|---|
| `REGISTRY` | _(required for build/deploy)_ | Container registry host, e.g. `default-route-openshift-image-registry.apps.example.com` or `ghcr.io/your-org`. |
| `PROJECT` | `reflowfy` | Path segment in image names: `$REGISTRY/$PROJECT/reflowfy-api`. |
| `REFLOWFY_BASE_IMAGE` | `reflowfy-base:latest` | Base image (Reflowfy + its dependencies) the service images build `FROM`. Load it from the GitHub Release tar: `docker load < reflowfy-base-<version>.tar.gz`. |
| `IMAGE_TAG` | _(blank)_ | Tag `reflowfy deploy` deploys. Blank uses the installed Reflowfy version. |
| `PYTHON_IMAGE`, `REFLOWFY_VERSION` | `python:3.11-slim`, _(blank)_ | Only for building the base image itself (maintainers). Ignored when building your service images. |

### Kubernetes / OpenShift

| Variable | Default | Description |
|---|---|---|
| `NAMESPACE` | `reflowfy` | Namespace to deploy into. |
| `IMAGE_PULL_SECRET` | _(blank)_ | Name of an `imagePullSecret` for a private registry. |

### Kafka

Used in `distributed` mode. The services read the same variables, so the manager and workers
reach the broker the chart points them at.

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Broker address(es). Required by `reflowfy deploy`. |
| `KAFKA_TOPIC` | `reflow.jobs` | Topic jobs are dispatched on. Create it on the broker yourself. |
| `KAFKA_GROUP_ID` | `reflowfy-workers` | Workers' consumer group (KEDA watches its lag). |
| `KAFKA_SASL_ENABLED` | `true` | SASL authentication. `false` (or `--no-kafka-sasl`) disables it. |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_PLAINTEXT` | Security protocol with SASL. |
| `KAFKA_SASL_MECHANISM` | `SCRAM-SHA-256` | SASL mechanism. |
| `KAFKA_SASL_USERNAME` | `reflowfy` | SASL username. |
| `KAFKA_SASL_PASSWORD` | `reflowfy` | SASL password; stored by the chart in a `kafka-sasl` secret. Required with SASL unless `KAFKA_SASL_EXISTING_SECRET` is set. |
| `KAFKA_SASL_EXISTING_SECRET` | _(blank)_ | A pre-created secret with `username` and `password` keys, instead of the chart's. |

:::note These are the job queue's settings
`kafka_destination` does not read `KAFKA_SASL_*`. A destination that writes to a SASL cluster
gets its credentials as arguments (`security_protocol`, `sasl_mechanism`, `sasl_username`,
`sasl_password`), for example from `os.environ`. See [Kafka destination](../destinations/kafka.md).
:::

### Database

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | `postgresql://reflowfy:reflowfy@localhost:5432/reflowfy` | Connection string. In Kubernetes it is used only with `DEPLOY_POSTGRES=false` (an external database). |
| `DEPLOY_POSTGRES` | `true` | Deploy PostgreSQL with the chart. `false` uses `DATABASE_URL`. |
| `POSTGRES_IMAGE` | `postgres:15-alpine` | PostgreSQL image (Compose, and the chart when it deploys Postgres). |
| `PGADMIN_IMAGE` | `dpage/pgadmin4:latest` | pgAdmin image (local Compose only). |
| `POSTGRES_ROUTE_ENABLED` | `false` | Expose PostgreSQL through an OpenShift passthrough Route for desktop clients (libpq 17+, `sslnegotiation=direct`). Requires `POSTGRES_PASSWORD`. |
| `POSTGRES_PASSWORD` | _(random per project)_ | Password for the `reflowfy` user and the superuser of the chart's PostgreSQL. The Bitnami chart applies it only when the database is first created. |

### Workers and KEDA

| Variable | Default | Description |
|---|---|---|
| `WORKERS` | `1` | Worker replicas when KEDA is off. |
| `KEDA_ENABLED` | `false` | Scale workers on Kafka consumer-group lag. |
| `KEDA_MIN_REPLICAS` | `0` | Minimum workers (0 = scale to zero when idle). |
| `KEDA_MAX_REPLICAS` | `100` | Maximum workers. |
| `KEDA_LAG_THRESHOLD` | `10` | Consumer lag per replica that triggers a scale-up. |
| `BUSYBOX_IMAGE` | `busybox:1.36` | Init-container image that waits for PostgreSQL and Kafka. |

### Observability

These go to every service (Compose passes them through; `reflowfy deploy` forwards the log
destination and Elasticsearch settings to the chart).

| Variable | Default | Description |
|---|---|---|
| `ENVIRONMENT` | `local` | `service.environment` on every log line. The chart sets `production`. |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING` or `ERROR`. |
| `LOG_JSON` | `true` | ECS JSON lines; `false` for human-readable text. `reflowfy test` prints text unless you set it in your shell. |
| `LOG_DESTINATION` | `stdout` | `stdout`, `elastic` or `both`. The chart defaults to `both`. |
| `ELASTIC_LOG_URL` | _(blank)_ | Elasticsearch URL for shipped logs. |
| `ELASTIC_LOG_INDEX` | `reflowfy-logs` | Index prefix; one index per day (`reflowfy-logs-YYYY.MM.DD`). |
| `ELASTIC_LOG_USERNAME` / `ELASTIC_LOG_PASSWORD` | _(blank)_ | Basic auth; blank means none. |
| `ELASTIC_LOG_VERIFY_CERTS` | `false` | Verify TLS (off so a self-signed ES 8 works). |
| `ELASTIC_LOG_CA_CERTS` | _(blank)_ | CA bundle path when verifying. |
| `ELASTIC_LOG_FLUSH_DOCS` | `2000` | Bulk flush after this many log lines. |
| `ELASTIC_LOG_FLUSH_SECONDS` | `1` | Bulk flush after this many seconds. |
| `ELASTIC_LOG_QUEUE_MAX` | `50000` | Bounded queue; the oldest lines are dropped when full. |
| `ELASTIC_LOG_REQUEST_TIMEOUT` | `10` | Seconds per bulk request. |
| `METRICS_PORT` | `9100` | The worker's Prometheus port (`/metrics`). The API and manager serve `/metrics` on their own port. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | _(blank)_ | OTLP/HTTP endpoint for traces (e.g. Elastic APM `http://apm-server:8200`). Blank disables tracing. |
| `OTEL_SERVICE_NAME` | the service's name | Trace service name. |
| `OTEL_TRACES_SAMPLER` / `OTEL_TRACES_SAMPLER_ARG` | `traceidratio` / `0.1` | Head sampling (10%). |

See [Observability](../operations/observability.md) for what is logged and counted.

## Service environment variables

Set these on the services (the `environment:` of a service in `docker-compose.yml`, or the
deployments in Kubernetes). Defaults are what the code uses when a variable is unset.

### All services

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | `postgresql://reflowfy:reflowfy@localhost:5432/reflowfy` | PostgreSQL shared by every service. |
| `PIPELINE_MODULE` | `pipelines` | Package your pipelines are discovered from (with its sibling `sources/`, `destinations/`, `transformations/`). |
| `REFLOWFY_API_TOKEN` | _(blank)_ | API and manager: when set, every route except `/health` and `/metrics` requires `Authorization: Bearer <token>`. Give both services the same value. See [Secrets and auth](../core-concepts/secrets-and-auth.md). |
| `DB_SESSION_KEEPALIVES` | `true` | Ask PostgreSQL to probe each connection with TCP keepalives, so a killed process's session (and its locks) is dropped in about a minute. Set `false` behind PgBouncer, which rejects the startup options. |
| `DB_KEEPALIVE_IDLE_SECONDS` / `DB_KEEPALIVE_INTERVAL_SECONDS` / `DB_KEEPALIVE_COUNT` | `30` / `10` / `3` | The keepalive timings. |
| Your own variables | | Anything a pipeline reads with `secret("ENV")` or `os.environ`. A source's `secret()` is resolved where the source is built: set it on the manager (which plans) **and** the workers. |

### API (`reflowfy-api`, port 8000)

| Variable | Default | Description |
|---|---|---|
| `API_HOST` | `0.0.0.0` | Bind address. |
| `API_PORT` | `8000` | Port. |
| `REFLOW_MANAGER_URL` | `http://localhost:8001` | Where runs are forwarded. |

### ReflowManager (port 8001)

| Variable | Default | Description |
|---|---|---|
| `HOST` / `PORT` | `0.0.0.0` / `8001` | Bind address and port. |
| `EXECUTION_MODE` | `distributed` | `local` runs jobs in the manager process; `distributed` sends them to Kafka. A run's `mode` overrides it. The scaffolded Compose file sets `local`. |
| `MAX_IN_FLIGHT_JOBS` | `1000` | Jobs per execution kept `dispatched`/`running` at once; the window is topped up as jobs finish. |
| `CHECKPOINT_BATCH_SIZE` | `1000` | Jobs saved per planning batch (reported as "checkpoints" in stats). |
| `DRIVER_LEASE_SECONDS` | `60` | How long another manager waits before taking over an execution whose dispatch loop stopped heartbeating. |
| `JOB_LEASE_SWEEP_SECONDS` | `60` | How often expired job leases are checked. |
| `JOB_RUNNING_LEASE_SECONDS` | `300` | A `running` job with no worker heartbeat for this long goes back to `pending`. |
| `JOB_DISPATCH_LEASE_SECONDS` | `3600` | A `dispatched` job no worker claimed for this long is sent again. |
| `JOB_MAX_ATTEMPTS` | `3` | Claims per job before a lost-worker job is marked `failed`. (Errors are retried by a pipeline's `job_retry`, not by this.) |
| `HOOK_TIMEOUT_SECONDS` | `60` | Time a lifecycle hook may run. |
| `HOOK_SWEEP_INTERVAL_SECONDS` / `HOOK_SWEEP_WINDOW_HOURS` | `300` / `24` | Recovery of hooks a dead manager never fired. |
| `PIPELINE_START_POLL_SECONDS` | `2` | How often runs requested by `start_pipeline` / `pipeline_destination` are started. |
| `PIPELINE_SCHEDULER_POLL_INTERVAL_SECONDS` | `30` | How often cron schedules are checked. |
| `DLQ_POLL_INTERVAL_SECONDS` | `900` | How often the "run later" queue is checked. |
| `DLQ_DEFAULT_DELAY_MINUTES` | `60` | Delay for a queued run that gives none. |
| `DLQ_MAX_RETRIES` | `5` | Attempts to start a queued run before it is given up. |
| `CONTENT_DEDUP_RETENTION_HOURS` | `24` | How long deduplication hashes are kept. |
| `CONTENT_DEDUP_SWEEP_INTERVAL_SECONDS` | `3600` | How often expired hashes and executions are purged. |
| `CONTENT_DEDUP_PURGE_CHUNK_SIZE` | `10000` | Rows deleted per transaction. |
| `EXECUTION_RETENTION_HOURS` | `24` | **Finished executions and their jobs are deleted this many hours after they end.** `0` keeps them forever. |

In `local` mode the manager also runs the jobs, so the worker settings below apply to it too.

### Worker (`reflowfy-worker`)

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `KAFKA_GROUP_ID`, `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_*` | see `.env` | The job queue. |
| `KAFKA_SESSION_TIMEOUT_MS` | `10000` | A worker killed without leaving the group keeps its partitions this long. |
| `KAFKA_HEARTBEAT_INTERVAL_MS` | `3000` | Consumer-group heartbeat. |
| `KAFKA_MAX_POLL_INTERVAL_MS` | `3600000` | Longest a job may take between polls before the broker rebalances. |
| `JOB_HEARTBEAT_SECONDS` | `30` | How often a running job's lease is refreshed. Keep `JOB_RUNNING_LEASE_SECONDS` at least three heartbeats (both services warn at startup otherwise). |
| `TRANSFORM_CONCURRENCY` | `16` | Default records in flight for per-record steps and per-record destinations without their own `concurrency=`. |
| `DESTINATION_POOL_IDLE_SECONDS` | `300` | Pooled Kafka producers / HTTP clients unused this long are closed. |
| `PIPELINE_START_MAX_RECORDS` | `10000` | Records one job may push to one started run. |
| `PIPELINE_START_MAX_DEPTH` | `10` | Deepest chain of pipelines starting pipelines. |
| `METRICS_PORT` | `9100` | Prometheus `/metrics` port. |

### CLI

| Variable | Description |
|---|---|
| `REFLOWFY_NO_MENU` | Set (to anything but `0`/`false`/`no`) to turn off `reflowfy test`'s arrow-key picker and use typed prompts. |
| `REFLOWFY_BASE_IMAGE` | Base image for `reflowfy build`. |
| `LOG_JSON`, `LOG_LEVEL`, `LOG_DESTINATION` | Logging of `reflowfy test` (it logs as `service.name: cli`). |

The CLI loads `.env` from the current directory before every command.

## See also

- [`reflowfy init`](../cli/init.md): writes `.env`.
- [`reflowfy deploy`](../cli/deploy.md): reads it; flags override it.
- [Docker Compose](../deployment/docker-compose.md) and [Kubernetes](../deployment/kubernetes.md).
- [Executions](../operations/executions.md): leases, the dispatch window and rate limits.
