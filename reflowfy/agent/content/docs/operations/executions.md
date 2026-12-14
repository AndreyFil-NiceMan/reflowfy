# Executions and Run Control

> Online: https://reflowfy.dev/operations/executions

Every time a pipeline runs, Reflowfy creates an **execution**: one row in PostgreSQL that owns the run's parameters, rate limit and state. The manager plans the execution into **jobs** (one per slice of the source), dispatches them, and workers report each job's outcome back to the database. PostgreSQL is the source of truth, so a run survives restarts of the manager, the workers and the database itself.

This page covers the states a run goes through, the HTTP endpoints that start and control it, and the settings that keep it alive.

## States

### Execution states

| State | Meaning |
|-------|---------|
| `pending` | Created, not yet planned. |
| `running` | Planning and/or dispatching. |
| `paused` | Nothing new is sent; jobs already in flight finish. |
| `completed` | Every job has finished. A run with some failed jobs still ends `completed` once nothing is left to do; check the failed count. |
| `failed` | The run failed (or was force-failed). |
| `cancelled` | Stopped with `/cancel`. |

`completed`, `failed` and `cancelled` are terminal. Every transition is a compare-and-set in the database, so concurrent requests (a cancel racing the end of a run, a pause racing completion) never overwrite each other: the loser gets a `409`.

### Job states

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> dispatched: sent
    pending --> running: claimed by a worker
    dispatched --> running: claimed by a worker
    running --> completed
    running --> failed
    running --> deduplicated: every record already sent
    running --> pending: job_retry / lease expired
    pending --> cancelled
    dispatched --> cancelled
```

- A job dropped with `SkipJob` is stored `completed` with 0 records (and counted as `skipped` in metrics).
- `deduplicated` appears only with [content deduplication](./deduplication.md).
- `running → pending` happens when [`job_retry`](./retries.md) schedules a retry, or when a worker disappeared and its lease expired.

## Starting a run

### Through the API service

Every registered pipeline gets a typed route on the API service (port `8000` in the scaffolded stack):

```bash
curl -X POST "http://localhost:8000/pipelines/orders_sync/run?region=eu&mode=local"
```

- **Scalar parameters** (`str`, `int`, `float`, `bool`, and anything with `choices`) are query parameters.
- **List and dict parameters** (for example a `PushPipeline`'s `records`) go in the JSON body.
- `mode` is `local` or `distributed` (default `distributed`). `local` runs the jobs inside the manager process; `distributed` sends them to Kafka for the worker pool. The local Docker stack has no workers, so use `mode=local` there.
- `rate_limit` overrides the pipeline's rate, in jobs per minute.

A pipeline in a subfolder (`pipelines/team_a/orders.py`) is served at `/pipelines/team_a/orders_sync/run`. `GET /pipelines` lists every pipeline with its parameters, folder and run path.

### Directly on the manager

The manager (port `8001`) has one generic route:

```bash
curl -X POST http://localhost:8001/run \
  -H "Content-Type: application/json" \
  -d '{
        "pipeline_name": "orders_sync",
        "runtime_params": {"region": "eu"},
        "rate_limit": 600,
        "mode": "local"
      }'
```

| Field | Type | Description |
|-------|------|-------------|
| `pipeline_name` | `str` | Required. The pipeline's `name`. |
| `runtime_params` | `dict` | The pipeline's parameters. |
| `rate_limit` | `float` | Jobs per minute; `0` means unlimited. Must be `>= 0`. |
| `mode` | `"local"` \| `"distributed"` | Defaults to the manager's `EXECUTION_MODE`. |
| `execution_id` | `str` | Optional; your own id. A duplicate answers `409`. |
| `enable_duplicate_records` | `bool` | Overrides the pipeline's [deduplication](./deduplication.md) setting for this run. |

The answer is `202 Accepted` with the `execution_id`; planning and dispatch continue in the background. An unknown pipeline answers `404` and invalid parameters `422` right away, rather than failing later. A parameter the pipeline does not declare is ignored and reported in the response's `warnings` (so a typo like `totl=5` does not run silently on defaults).

## Inspecting a run

| Route | Service | Returns |
|-------|---------|---------|
| `GET /executions/{id}/status` | API | State, total/completed/failed jobs, success rate, error message. |
| `GET /executions/{id}/stats` | Manager | Full statistics (below). |
| `GET /executions/{id}/jobs?state=&limit=&offset=` | Manager | Job rows, oldest first. Page with `limit`/`offset` on large runs. |
| `GET /executions/{id}/errors` | Manager | Failed jobs with error messages and tracebacks. |
| `GET /stats/overview`, `/stats/pipelines`, `/stats/pipelines/{name}`, `/stats/failures` | Manager | Aggregates across runs. |

`/executions/{id}/stats` includes:

- `state`, `total_jobs`, and job counts: `jobs_pending`, `jobs_dispatched`, `jobs_running`, `jobs_completed`, `jobs_failed`, `jobs_cancelled`, `jobs_retry_scheduled`, `deduplicated_jobs`;
- `checkpoints` (jobs are saved in groups of `CHECKPOINT_BATCH_SIZE`) and `current_checkpoint`;
- `runtime_params` (credentials masked; a push run shows `records` as `{"count": n}`), `rate_limit`, `error_message`;
- `parent_execution_id`, `depth` and `child_pipelines` (see [Chaining pipelines](./chaining.md));
- `hooks`: when the [lifecycle hook](./chaining.md#lifecycle-hooks) fired, finished, and its error if any.

Every row the API returns hides credentials: declared secret fields, credential-named keys (`password`, `token`, `Authorization`, ...) and passwords inside URLs.

Finished executions and their jobs are deleted after `EXECUTION_RETENTION_HOURS` (default `24`; `0` keeps them forever).

## Controlling a run

| Action | Route (manager) | Effect |
|--------|-----------------|--------|
| Pause | `POST /executions/{id}/pause` | Stops sending within about a second; jobs in flight finish. `409` if not running. |
| Resume | `POST /executions/{id}/resume` | Marks it `running` and starts a new dispatch loop. |
| Cancel | `POST /executions/{id}/cancel` | Moves the run to `cancelled` and marks every job no worker has started `cancelled`. `409` if already finished. |
| Retry failed | `POST /executions/{id}/retry-failed[?error_contains=text]` | Requeues the failed jobs (optionally only those whose error contains the text), reopens the run and restarts dispatch. `409` while paused. |
| Force state | `PATCH /executions/{id}/state` | Administrative override: only `failed` (with `error_message`) or `cancelled`, from a non-terminal state. |

Notes:

- **Cancel** cannot interrupt a job that is already `running`; it finishes, so a little more data may be delivered after the call returns. Messages already in Kafka for cancelled jobs are skipped by the workers. The response includes `cancelled_jobs`.
- **Retry failed** re-runs each job from the start, so a job that failed after a partial write sends those records again, unless the run uses [`enable_duplicate_records = False`](./deduplication.md).
- **Force state** refuses every other state with `422`: `completed` is set by the system, `paused`/`running` by `/pause` and `/resume`, a retry by `/retry-failed`.
- **Pause during planning** cannot stop the planner halfway (its position in the source lives in memory): planning finishes, and nothing is dispatched until `/resume`.

```bash
curl -X POST http://localhost:8001/executions/$ID/pause
curl -X POST http://localhost:8001/executions/$ID/resume
curl -X POST "http://localhost:8001/executions/$ID/retry-failed?error_contains=timeout"
curl -X PATCH http://localhost:8001/executions/$ID/state \
  -H "Content-Type: application/json" \
  -d '{"state": "failed", "error_message": "upstream outage, abandoned"}'
```

## How a run is dispatched

Planning and dispatch are two phases:

1. **Planning.** The manager runs the source's `split()` (or your `define_jobs`) and saves the jobs to PostgreSQL as it goes. Large sources stream: planning 2M documents does not hold them in memory.
2. **Dispatch.** One continuous loop per execution keeps up to `MAX_IN_FLIGHT_JOBS` jobs `dispatched` or `running` at a time, topping the window up as jobs finish. Each send first takes a rate-limit token.

The dispatch loop:

- has **no batch timeout**: slow or stopped workers never fail the run; it logs a warning every 10 minutes without progress instead;
- retries database errors with backoff (5 s doubling to 60 s), so a PostgreSQL restart only pauses dispatch;
- is held by **one manager at a time** through a heartbeated lease on the execution. If that manager dies, another takes over after `DRIVER_LEASE_SECONDS`. A manager restarting with the same hostname (a container restart) frees its own old leases at startup and resumes at once.

### Worker claims and redelivery

Before running a job a worker **claims** it in the database (`pending`/`dispatched → running`). Any other delivery of the same job (a Kafka redelivery after a rebalance, a re-send after a lease expired) finds it already claimed and is skipped, so a job never runs twice at the same time. The claim also fences the worker's later writes: a worker that stalled past its lease and lost the job to another worker sends nothing more and writes nothing.

On `SIGTERM` a worker **drains**: it stops taking messages, finishes and commits the job in hand, then leaves the consumer group. The Helm chart gives workers 120 seconds of termination grace.

### Leases and heartbeats

A running job's worker heartbeats every `JOB_HEARTBEAT_SECONDS`. The dispatch loop sweeps for jobs whose worker vanished:

- `running` with no heartbeat for `JOB_RUNNING_LEASE_SECONDS` → back to `pending` (re-run), or `failed` after `JOB_MAX_ATTEMPTS` claims;
- `dispatched` but never claimed for `JOB_DISPATCH_LEASE_SECONDS` → sent again.

A long job is never mistaken for a dead one as long as it heartbeats; a killed worker is noticed after about 5 minutes with the defaults. Keep the running lease at least three heartbeats long: both services log `job_lease_too_short` at startup otherwise.

### If the manager dies while planning

A plan cannot be continued, because the source's position is not saved. An execution whose manager stopped mid-planning is marked `failed` with *"The manager stopped while planning this execution… run it again"* once its planning lease has expired. Start a new run.

### Elasticsearch restarts

With the default `window_mode="snapshot"`, every job of an Elasticsearch run reads one point-in-time opened at planning. An Elasticsearch restart (or workers stopped longer than `pit_keep_alive`) destroys it, and every remaining job fails. For long runs use `window_mode="range"`, where each job opens its own point-in-time and only the jobs in flight fail; re-run them with `/retry-failed`. See [Elasticsearch source](../sources/elasticsearch.md).

## Rate limits

Rate limits are in **jobs per minute**. The rate for an execution is resolved in this order:

1. the `rate_limit` passed to the run request;
2. the rate already stored on the execution (when a restarted manager resumes it);
3. `define_rate_limit(runtime_params)` on the pipeline (returning `None` falls through);
4. the pipeline's `rate_limit` attribute.

Nothing set means **unlimited**; there is no global default.

```python
from reflowfy import AbstractPipeline, RuntimeParams


class EnvParams(RuntimeParams, total=False):
    env: str


class OrdersSync(AbstractPipeline[EnvParams]):
    name = "orders_sync"
    rate_limit = 120  # jobs per minute, unless overridden

    def define_rate_limit(self, runtime_params: EnvParams) -> float | None:
        if runtime_params.get("env") == "production":
            return 600
        return None  # fall back to rate_limit
```

The token bucket is **per execution**, so two runs of the same pipeline at once each get their own rate. The resolved rate is stored on the execution when it is planned.

## Environment variables

| Variable | Default | Description |
|----------|---------|-------------|
| `EXECUTION_MODE` | `local` in the scaffolded compose | `local` or `distributed`, the manager's default mode. |
| `MAX_IN_FLIGHT_JOBS` | `1000` | Jobs `dispatched` or `running` at once per execution. |
| `CHECKPOINT_BATCH_SIZE` | `1000` | Jobs saved per planning group. |
| `DRIVER_LEASE_SECONDS` | `60` | How long before another manager takes over an execution's dispatch. |
| `JOB_HEARTBEAT_SECONDS` | `30` | Worker heartbeat interval for a running job. |
| `JOB_RUNNING_LEASE_SECONDS` | `300` | A running job without a heartbeat this long is re-run. |
| `JOB_DISPATCH_LEASE_SECONDS` | `3600` | A dispatched job never claimed this long is sent again. |
| `JOB_MAX_ATTEMPTS` | `3` | Claims before a job whose worker keeps vanishing is failed. |
| `JOB_LEASE_SWEEP_SECONDS` | `60` | How often the dispatch loop sweeps for expired leases. |
| `EXECUTION_RETENTION_HOURS` | `24` | Finished executions and jobs older than this are deleted; `0` keeps them. |
