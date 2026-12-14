# Introduction

> Online: https://reflowfy.dev/intro

**Reflowfy** is a horizontally scalable framework for moving and transforming data.

You write a **pipeline**: a Python class that says where records come from (Elasticsearch, SQL,
an HTTP API, S3, or records pushed to it), which **transformations** to apply, and where to send
the result (Kafka, an HTTP API, the console, or another pipeline). Reflowfy cuts the work into
independent **jobs**, runs them on a pool of workers, tracks every job in PostgreSQL, and handles
the operational parts for you: rate limits, retries, deduplication, pause/resume/cancel,
schedules, and recovery when a pod dies.

Reflowfy is distributed as a `pip` package with a CLI (`reflowfy`) that scaffolds a project,
tests a pipeline on your laptop, runs the stack in Docker Compose, and deploys it to Kubernetes
or OpenShift with Helm (KEDA-autoscaled workers).

## Architecture

```mermaid
flowchart LR
    Client["Client<br/>POST /pipelines/.../run"]

    subgraph Services["Reflowfy services (same package, your code auto-discovered)"]
        API["API<br/>(FastAPI, :8000)"]
        Manager["ReflowManager<br/>(:8001)<br/>plans jobs, rate limits,<br/>dispatch loop, schedules"]
        Workers["Workers 0..N<br/>(KEDA-scaled)"]
    end

    PG[("PostgreSQL<br/>executions, jobs,<br/>schedules, dedup")]
    Kafka{{"Kafka<br/>reflow.jobs"}}
    Src[("Sources<br/>Elastic / SQL / API / S3")]
    Dest["Destinations<br/>Kafka / HTTP / pipelines"]

    Client --> API --> Manager
    Manager <--> PG
    Manager -->|"job descriptors<br/>(distributed mode)"| Kafka --> Workers
    Workers <-->|"claim, heartbeat,<br/>outcome"| PG
    Workers -->|"fetch own slice"| Src
    Workers --> Dest
```

Three services share one package and one PostgreSQL database. Each one discovers your
pipelines at startup; they talk to each other only through PostgreSQL and Kafka.

1. A client calls the **API**: one typed route per pipeline, `POST /pipelines/<name>/run`
   (or `POST /pipelines/<folder>/<name>/run` for a pipeline in a subfolder of `pipelines/`).
   The API validates the parameters and forwards the run to the **ReflowManager**.
2. The manager creates an **execution**, asks the pipeline's source to **split** the work into
   slices, and saves one **job** per slice in PostgreSQL.
3. A dispatch loop sends jobs as they are needed (at most `MAX_IN_FLIGHT_JOBS` in flight, at the
   pipeline's rate limit, if it has one).
4. A **worker** claims the job, rebuilds the source slice from the job's descriptor and
   **fetches only that slice itself** (records read from a source never travel through
   Kafka; only a `PushPipeline`'s pushed records ride inside their jobs), runs the
   transformations, and writes to the destination. It reports the outcome and per-job stats to
   PostgreSQL.
5. When every job has finished, the execution ends `completed` or `failed`, and its lifecycle
   hooks fire.

PostgreSQL is the source of truth: a restarted manager resumes its executions, a job whose
worker disappeared is re-run once its lease expires, and a redelivered Kafka message never runs a
job twice.

### Local and distributed mode

The same pipeline code runs in two **execution modes** (the `EXECUTION_MODE` variable on the
manager, or `?mode=` on a run):

| Mode | How jobs run | Used by |
|---|---|---|
| `local` | In the manager process, no Kafka and no worker pods | `reflowfy run` (the scaffolded Docker Compose stack) |
| `distributed` | Sent to Kafka topic `reflow.jobs`, run by a pool of workers | `reflowfy deploy` (Kubernetes / OpenShift) |

`reflowfy test` goes one step further: it runs a pipeline through the worker's own per-job code
in your terminal, with no Docker, Kafka or database at all.

:::note You provide the Kafka topic
In distributed mode Reflowfy does not create the job topic. Create it on your broker
(default `reflow.jobs`, set with `KAFKA_TOPIC` / `--kafka-topic`) before running pipelines. Its
partition count caps how many workers can consume at once.
:::

## Features

- **Sources:** Elasticsearch (snapshot or range windows), SQL with bound parameters, HTTP APIs,
  S3, your own `BaseSource` / `AsyncSource` subclasses, or records pushed to a `PushPipeline`.
- **Transformations:** batch or per-record, sync or `async`, with options, concurrency, timeouts,
  `on_error="skip"`, and `should_apply_transformation` to skip a step.
- **Destinations:** Kafka (batched, with keys and headers), HTTP API (per job or per record),
  console, a destination chosen per record (`@destination(per_record=True)`), several at once
  (`fan_out`), or another pipeline (`pipeline_destination`).
- **Typed parameters and records:** declare a pipeline's parameters once as a `TypedDict`;
  validation, defaults, CLI prompts and the OpenAPI routes follow. Optionally validate records
  against a `TypedRecord` at runtime.
- **Reliability:** step retries, automatic job retries (`job_retry`), job leases, per-record
  content deduplication, rate limits, pause / resume / cancel / retry-failed.
- **Orchestration:** cron schedules (pausable), a "run later" queue, one pipeline starting
  another (`start_pipeline`), and lifecycle hooks when an execution ends.
- **Observability:** structured logs (stdout and/or Elasticsearch), Prometheus metrics, and
  per-job stats stored on every job.
- **Testing:** `reflowfy test` for a live preview, `reflowfy.testing` and a pytest plugin for
  offline tests, and recorded fixtures that replay offline.
- **Security:** `secret("ENV")` for credentials, redaction of stored rows, and an optional bearer
  token on the API (`REFLOWFY_API_TOKEN`).
- **Agent-friendly:** the documentation ships inside the package (`reflowfy docs`), and
  `reflowfy init` installs a skill for coding agents.

## Key concepts

- **Pipeline:** connects a source (or pushed records) to transformations and destinations.
- **Execution:** one run of a pipeline with its parameters.
- **Job:** one slice of an execution, run by one worker. Jobs are independent.
- **Source / Transformation / Destination:** where records come from, what happens to them,
  where they go.

## Where to go next

- **New to Reflowfy?** [Installation](getting-started/installation.md), then the
  [Quick Start](getting-started/quick-start.md).
- **Understand the model:** [Pipeline basics](core-concepts/pipelines/pipeline-basics.md),
  [PushPipeline](core-concepts/pipelines/push-pipeline.md),
  [Execution modes](core-concepts/execution-modes.md).
- **Connectors:** [Sources](sources/elasticsearch.md) and [Destinations](destinations/kafka.md).
- **Running in production:** [Executions](operations/executions.md),
  [Retries](operations/retries.md), [Observability](operations/observability.md),
  [Kubernetes](deployment/kubernetes.md).
- **Testing:** [Testing pipelines](testing/testing-pipelines.md) and
  [`reflowfy test`](cli/test.md).
- **CLI:** [CLI reference](cli/init.md) and [Configuration](getting-started/configuration.md).
