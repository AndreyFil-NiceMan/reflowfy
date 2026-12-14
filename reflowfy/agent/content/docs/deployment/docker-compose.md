# Docker Compose (Local)

> Online: https://reflowfy.dev/deployment/docker-compose

`reflowfy init` writes a `docker-compose.yml` that runs Reflowfy on your machine for development:
PostgreSQL, pgAdmin, the ReflowManager and the API, built from your project.

## Before you start

- Docker with Compose v2 (BuildKit is on by default).
- The Reflowfy base image, loaded once per version:
  `docker load < reflowfy-base-<version>.tar.gz`
  (see [Installation](../getting-started/installation.md#the-base-image-for-docker-builds)).
- `pyproject.toml` and `uv.lock` in the project (`reflowfy init` makes both; `uv lock` refreshes
  the lock).

## Start and stop

```bash
# Build and start (rebuild after every code change)
reflowfy run --build          # add -d to run in the background

# Or with Compose directly
docker compose up --build -d

# Stop
docker compose down

# Stop and wipe PostgreSQL (executions, jobs, schedules)
docker compose down -v
```

Your code is copied into the images, so a pipeline change needs a rebuild. For the edit-and-rerun
loop, [`reflowfy test`](../cli/test.md) is faster: it needs no Docker at all.

## Services

| Service | Port | Description |
|---|---|---|
| `postgres` | 5432 | PostgreSQL 15 (`reflowfy` / `reflowfy`, database `reflowfy`), data in the `postgres_data` volume |
| `pgadmin` | 5050 | pgAdmin (`admin@admin.com` / `admin`) |
| `reflow-manager` | 8001 | Orchestrator. `EXECUTION_MODE: local`: it plans **and runs** the jobs in-process |
| `api` | 8000 | Typed run routes, Swagger UI at `/docs` |

The stack has **no Kafka and no worker**: Kafka settings are ignored in `local` mode. Call the
run routes with `?mode=local`, because the API's `mode` parameter defaults to `distributed`:

```bash
curl -X POST "http://localhost:8000/pipelines/my_pipeline/run?mode=local"
curl http://localhost:8000/executions/<execution_id>/status
curl http://localhost:8001/executions/<execution_id>/stats
```

## Images

Each service is built from its `Dockerfile.<service>`:

```dockerfile
ARG REFLOWFY_BASE_IMAGE=reflowfy-base:latest
FROM ${REFLOWFY_BASE_IMAGE}
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-install-project --no-install-package reflowfy --inexact
COPY src/ src/
ENV PYTHONPATH=/app/src:/app PIPELINE_MODULE=pipelines
USER 10001
CMD ["python", "-m", "reflowfy.reflow_manager.app"]   # api: reflowfy.api.app, worker: reflowfy-worker
```

- Dependencies come from `uv.lock` only (no `requirements.txt`). `--locked` fails the build when
  the lock is stale: run `uv lock` after editing `pyproject.toml`, or use `uv add`.
- Reflowfy itself comes from the base image; `REFLOWFY_BASE_IMAGE` in `.env` picks which one.
- The dependency layer is cached until `pyproject.toml` or `uv.lock` changes.
- Containers run as the non-root user `10001` (group `0`).

## Environment

The Compose file passes these from `.env` (with defaults) to the API and the manager:

| Variable | Default | Notes |
|---|---|---|
| `REFLOWFY_API_TOKEN` | _(empty: no auth)_ | When set, both services require `Authorization: Bearer <token>` (except `/health`, `/metrics`). |
| `ENVIRONMENT` | `local` | Tag on every log line. |
| `LOG_DESTINATION` | `stdout` | `stdout`, `elastic` or `both`. |
| `LOG_LEVEL` / `LOG_JSON` | `INFO` / `true` | |
| `ELASTIC_LOG_*` | | Log shipping to Elasticsearch. |
| `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_TRACES_SAMPLER_ARG` | _(empty)_, `0.1` | Tracing. |
| `POSTGRES_IMAGE`, `PGADMIN_IMAGE`, `REFLOWFY_BASE_IMAGE` | | Images. |

The manager also gets `DATABASE_URL`, `PIPELINE_MODULE: pipelines`, `EXECUTION_MODE: local`; the
API gets `REFLOW_MANAGER_URL: http://reflow-manager:8001`. Anything else (your pipelines'
`secret("ENV")` variables, [tuning variables](../getting-started/configuration.md#service-environment-variables))
goes into the service's `environment:` block, or a `docker-compose.override.yml`:

```yaml
# docker-compose.override.yml (picked up by docker compose automatically)
services:
  reflow-manager:
    environment:
      ORDERS_DB_URL: postgresql://app:secret@host.docker.internal:5432/orders
      MAX_IN_FLIGHT_JOBS: "200"
```

## Trying distributed mode locally

To run jobs over Kafka on real workers, as in production, switch the manager to `distributed` and
add a worker. You need a Kafka broker the containers can reach, with the job topic created. An
example override:

```yaml
# docker-compose.override.yml
services:
  reflow-manager:
    environment:
      EXECUTION_MODE: distributed
      KAFKA_BOOTSTRAP_SERVERS: my-kafka:9092

  worker:
    build:
      context: .
      dockerfile: Dockerfile.worker
      args:
        REFLOWFY_BASE_IMAGE: ${REFLOWFY_BASE_IMAGE:-reflowfy-base:latest}
    depends_on:
      reflow-manager:
        condition: service_healthy
    environment:
      DATABASE_URL: postgresql://reflowfy:reflowfy@postgres:5432/reflowfy
      KAFKA_BOOTSTRAP_SERVERS: my-kafka:9092
      KAFKA_TOPIC: reflow.jobs
      KAFKA_GROUP_ID: reflowfy-workers
      PIPELINE_MODULE: pipelines
    ports:
      - "9100:9100"      # worker /metrics
    networks:
      - reflowfy-network
```

```bash
docker compose up -d --build worker reflow-manager
curl -X POST "http://localhost:8000/pipelines/my_pipeline/run"   # mode=distributed
```

Use `--build`: Compose otherwise reuses a stale worker image. More workers in the same group
share the topic's partitions (one consumer per partition at most). See
[Execution modes](../core-concepts/execution-modes.md).

## Health

```bash
curl http://localhost:8001/health      # manager
curl http://localhost:8000/health      # API
docker compose ps
docker compose logs -f reflow-manager  # job logs (local mode) and console_destination output
```

`reflowfy check` is for a Kubernetes deployment, not for this stack.
