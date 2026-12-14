# Pipeline Basics

> Online: https://reflowfy.dev/core-concepts/pipelines/pipeline-basics

A pipeline is the top-level unit of work in Reflowfy. It wires together three things:

```
Source → Transformations → Destination
```

Every run of a pipeline is called an **execution**. The ReflowManager plans the execution by
splitting the work into independent **jobs**, and each job is processed on its own: by a worker
pool over Kafka in distributed mode, or inside the manager in local mode (see
[Execution Modes](../execution-modes.md)).

## How a pipeline runs

```mermaid
flowchart LR
    R["POST /run"] --> M["ReflowManager<br/>plans jobs"]
    M -->|"one message per job"| W["Worker"]
    W --> F["fetch the job's slice"]
    F --> T["transformations"]
    T --> D["destination"]
```

1. **Planning (manager).** `define_source` returns a source, and the source's `split()` cuts the
   work into jobs (one Elasticsearch window, one SQL id range, one batch of pushed records...).
   Alternatively `define_jobs` builds the jobs itself. Every job is saved in PostgreSQL.
2. **Dispatch (manager).** Jobs are sent out, respecting the pipeline's rate limit.
3. **Execution (worker).** For each job the worker rebuilds the job's slice of the source and
   fetches just those records, then calls `define_transformations` and applies the steps in
   order, then calls `define_destination` and sends the result.

Because a job carries only a description of its slice (not the records), jobs are small and any
worker can pick up any job.

## Two kinds of pipeline

### AbstractPipeline: the pipeline pulls its records

[`AbstractPipeline`](./abstract-pipeline.md) is the standard pipeline. It reads its records from
a source it defines: Elasticsearch, SQL, an HTTP API, S3, or a [custom source](../../sources/custom-sources.md).
Reflowfy splits the source into jobs and runs them in parallel.

Use it for:

- scheduled syncs (cron-triggered, fully automated)
- large datasets (an index, a table, a bucket)
- any run where the pipeline knows where to read from

### PushPipeline: the records are pushed to it

[`PushPipeline`](./push-pipeline.md) has its records sent in by the caller: `{"records": [...]}`
in the `/run` body, or from another pipeline. Reflowfy splits the list into jobs of
`records_per_job` (default 100). The pushed records can be the data itself, or keys (IDs) that
each job uses to fetch its data.

Use it for:

- processing a list of objects a caller already has
- per-ID lookups (`GET /users/{id}` for a list of IDs)
- the second stage of a chain, fed by another pipeline

`PushPipeline` replaces the old `IdBasedPipeline`.

## Key concepts

**`runtime_params`**: one flat dict passed to every hook. It holds the run's parameters (declared
as a typed dict, see [Pipeline Parameters](./pipeline-parameters.md)) plus reserved execution keys
such as `execution_id`, `pipeline_name` and `batch_number`. A transformation may write a key into
it for a later step to read.

**Job**: one independent unit of work: a slice of the source, plus the params it runs with. A job
is retried, deduplicated, counted and logged on its own.

**`rate_limit`**: caps how many jobs per **minute** are dispatched. Unset means unlimited. See
[Executions](../../operations/executions.md).

**`schedules`**: named cron triggers for automatic runs. See
[Scheduling](../../operations/scheduling.md).

**Typed records**: optional runtime checks of the records against a `TypedDict`. See
[Typed Records](./typed-records.md).

## See also

- [AbstractPipeline](./abstract-pipeline.md): attributes, hooks and auto-registration
- [PushPipeline](./push-pipeline.md): pipelines whose records are pushed in
- [Pipeline Parameters](./pipeline-parameters.md): typed `runtime_params`
- [Execution Modes](../execution-modes.md): local vs distributed
