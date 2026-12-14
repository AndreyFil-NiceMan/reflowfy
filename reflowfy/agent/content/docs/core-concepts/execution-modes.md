# Execution Modes

> Online: https://reflowfy.dev/core-concepts/execution-modes

Reflowfy runs the same pipeline code in two modes. They differ only in where a job is executed:

- **local**: the ReflowManager runs every job itself, in-process. No Kafka, no workers.
- **distributed**: the ReflowManager sends each job to Kafka, and a pool of workers runs them.

In both modes the manager plans the execution into jobs and keeps their state in PostgreSQL, and
each job goes through the same steps: fetch its slice, transform, send.

For trying a pipeline without any services at all, use [`reflowfy test`](../cli/test.md): it runs
the pipeline in your terminal through the same job core the workers use.

## Local mode

`EXECUTION_MODE=local`. This is what the Docker Compose stack scaffolded by `reflowfy init` uses:
PostgreSQL, the ReflowManager (port 8001), the Reflowfy API (port 8000) and pgAdmin (port 5050).

```mermaid
flowchart TD
    C["POST /pipelines/.../run"] --> A["Reflowfy API :8000"]
    A --> M["ReflowManager :8001<br/>plans and runs jobs in-process"]
    M --> D["Destinations"]
    M <--> P[("PostgreSQL<br/>executions, jobs")]
```

```bash
reflowfy run --build   # first time (builds the images)
reflowfy run -d        # start in the background
```

Open Swagger at `http://localhost:8000/docs` and run a pipeline with `mode=local`:

```bash
curl -X POST "http://localhost:8000/pipelines/my_pipeline/run?mode=local"
```

Best for: full local end-to-end testing before deploying.

## Distributed mode

`EXECUTION_MODE=distributed`. The manager writes one message per job to the Kafka topic
`reflow.jobs`; workers consume them and run the jobs. With KEDA enabled, the worker count scales
on the consumer group's lag.

```mermaid
flowchart TD
    C["POST /pipelines/.../run"] --> A["Reflowfy API"]
    A --> M["ReflowManager<br/>plans, rate-limits, dispatches"]
    M -->|"reflow.jobs"| K[["Kafka"]]
    K --> W1["Worker"]
    K --> W2["Worker"]
    K --> W3["Worker ..."]
    W1 & W2 & W3 --> D["Destinations"]
    M <--> P[("PostgreSQL")]
    W1 & W2 & W3 -->|"job status, stats"| P
```

```bash
reflowfy build    # build and push the images
reflowfy deploy   # Helm install of the API, manager and workers
```

See [Kubernetes deployment](../deployment/kubernetes.md) and [`reflowfy deploy`](../cli/deploy.md).

Best for: production, large datasets, parallel processing at scale.

## Choosing the mode per run

`EXECUTION_MODE` on the manager is the default. Each run can also choose:

- The pipeline run route, `POST /pipelines/[folder/]<name>/run`, takes a `mode` query parameter,
  `local` or `distributed`, which defaults to **`distributed`**. On the local Compose stack (no
  Kafka, no workers) pass `mode=local`.
- The manager's `POST /run` takes `"mode"` in its body; left out, `EXECUTION_MODE` applies.

## What travels to a worker

A job message carries a **description of the job's slice**, not its records:

```json
{
  "schema_version": 2,
  "execution_id": "6f1c...",
  "job_id": "a93e...",
  "pipeline_name": "user_sync",
  "source": {"type": "ElasticSource", "config": {"index": "users", "...": "..."}},
  "job_params": {"tenant": "acme"},
  "metadata": {"batch_number": 3, "...": "..."}
}
```

The worker rebuilds the source from `source`, fetches just that slice, then looks the pipeline up
by name in its own copy of your project and calls `define_transformations` and
`define_destination` on the real records. No transformations or destinations are sent over Kafka.
This has a few consequences:

- **Every service needs your code.** The API, manager and worker images all contain your project
  and discover the same pipelines at startup.
- **A source must be rebuildable from its config.** The built-in sources are. A custom source is
  checked when the run is planned; see [Custom sources](../sources/custom-sources.md).
- **Credentials are not serialized.** Use `secret("ENV_VAR")` in a source config: only the
  variable's name travels, and the worker reads the value from its own environment. Set the
  variable on the manager and the workers. See [Secrets and API auth](./secrets-and-auth.md).
- **Records you plan yourself do travel.** Lists of records returned from `define_jobs`, and a
  `PushPipeline`'s pushed records, are carried in the job message. Keep jobs well under Kafka's
  message size limit (1 MB by default).

Workers reject messages with another `schema_version`.

## Workers

- **One run per job.** Before running a job, a worker claims it in PostgreSQL. A second delivery of
  the same job (a Kafka redelivery after a rebalance, a re-send) sees it already claimed and is
  skipped.
- **Graceful shutdown.** On `SIGTERM` a worker stops taking new messages, finishes the job in hand,
  commits it, and leaves the consumer group. A second signal exits at once. The Helm chart gives
  workers `terminationGracePeriodSeconds: 120`.
- **Crashed workers.** A running job sends a heartbeat. If a worker dies (or a job outlives the
  grace period and is killed), the job is put back in the queue once its heartbeat is about 5
  minutes old and runs again from the start, so it may re-send what it had already written. See
  [Executions](../operations/executions.md) and [Deduplication](../operations/deduplication.md).

## Choosing a mode

| | `reflowfy test` | Local mode (`reflowfy run`) | Distributed mode (`reflowfy deploy`) |
|---|---|---|---|
| Docker required | No | Yes | Yes (cluster) |
| Kafka required | No | No | Yes |
| PostgreSQL | No | Yes | Yes |
| Where jobs run | Your terminal | Inside the ReflowManager | Worker pool |
| Scale | One process | One container | Many workers, autoscaled with KEDA |
| Use for | Development, CI | Local end-to-end testing | Production |
