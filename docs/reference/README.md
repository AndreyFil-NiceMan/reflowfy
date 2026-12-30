# What Reflowfy does

For who plans, reviews or uses a feature: what a user can do, not how the code does it. Read this
page, then only the files of the features you need.

## Which file

| Feature | Read | What is in it | How the code works (`.claude/rules/`) |
|---|---|---|---|
| Defining a pipeline | [pipelines.md](pipelines.md) | settings, hooks, helpers | `authoring.md` |
| Parameters | [parameters.md](parameters.md) | types, defaults, dates and time zones, reserved keys | `authoring.md` |
| Sources and cutting into jobs | [sources.md](sources.md) | built-in and own sources, windows, `define_jobs` | `sources.md` |
| Transformations | [transformations.md](transformations.md) | steps, options, dropping records, checks | `transformations.md` |
| Destinations and fan-out | [destinations.md](destinations.md) | what a pipeline can return, each connector, per record | `destinations.md`, `connectors.md` |
| Retries | [runs.md](runs.md) | the three layers, what is never retried | `retries.md` |
| Rate limits and parking | [limits-and-duplicates.md](limits-and-duplicates.md) | jobs and records per minute, parked jobs | `rate-limits.md` |
| Duplicate protection | [limits-and-duplicates.md](limits-and-duplicates.md) | `enable_duplicate_records`, `dedup_key` | `dedup-and-queues.md` |
| Stopping and retrying a run | [runs.md](runs.md) | pause, cancel, retry failed, states, end-of-run hooks | `dispatch.md`, `services.md` |
| DLQ | [schedules-and-dlq.md](schedules-and-dlq.md) | runs queued for later | `dedup-and-queues.md` |
| Schedules | [schedules-and-dlq.md](schedules-and-dlq.md) | cron, pause and resume | `dedup-and-queues.md` |
| Pipelines that start pipelines | [combining-pipelines.md](combining-pipelines.md) | `start_pipeline`, `PushPipeline`, chaining | `push-and-start.md` |
| Secrets | [security.md](security.md) | `secret()`, the API token, what is hidden | `security.md` |
| `reflowfy test` and the testing toolkit | [testing.md](testing.md) | `reflowfy.testing`, fixtures; the command is in [cli.md](cli.md) | `testing-kit.md`, `cli-and-charts.md` |
| Local and distributed mode | [operations.md](operations.md) | the two modes, images, settings | `services.md` |
| HTTP API | [api-and-console.md](api-and-console.md) | routes | `api-and-console.md` |
| Web console | [api-and-console.md](api-and-console.md) | pages, Archaeologist | `api-and-console.md` |
| Logs, metrics and history | [operations.md](operations.md) | logs, job stats, metrics, traces, ClickHouse | `history-and-telemetry.md` |
| Deploy and upgrade | [operations.md](operations.md) | `reflowfy deploy`, Helm, KEDA | `cli-and-charts.md` |
| The docs site | [README.md](../README.md) | the reflowfy-docs repository |  |

## The words

| Concept | What it is |
| --- | --- |
| Pipeline | A Python class (`AbstractPipeline` or `PushPipeline`) with a `name`. It registers itself automatically when the module is imported. |
| Source | Where records come from: Elasticsearch, SQL, S3, an ID-based HTTP API, mock data, or your own class. Its `split()` decides how work is cut into jobs. |
| Job | One independent slice of work: a narrowed source descriptor plus metadata. No records travel on Kafka. |
| Transformation | A step that changes the records of a job: batch or per record, sync or async. |
| Record | Any JSON-like value. What a source gives is `{"data": {...}}`: `elastic_source` puts the document there, `sql_source` the row by column name. A step may return any other shape. |
| Destination | Where records go: Kafka, RabbitMQ, IBM MQ, HTTP API, S3, console, another pipeline, or a destination chosen per record. |
| Execution | One run of a pipeline, with state `pending`, `running`, `paused`, `completed`, `failed` or `cancelled`. |
| Manager | Plans jobs, rate-limits, dispatches, and recovers. Workers and the manager only meet through Postgres and Kafka. |

**How one run flows.** `POST /run` reaches the API, which forwards to the manager. The manager runs `define_jobs` (default: your source's `split()`), saves the jobs to Postgres, then dispatches them (Kafka in `distributed` mode, in-process in `local` mode). A worker claims a job, rebuilds the source slice, calls `fetch()`, applies the transformations resolved from `define_transformations`, resolves `define_destination`, sends, and records the outcome.

**Two execution modes.** `local` runs everything in the manager process (the default docker-compose stack). `distributed` uses Kafka and real workers. The same pipeline code runs in both, and `/run` can pick the mode per call.

**Everything importable from `reflowfy`.** Pipelines and params: `AbstractPipeline`, `PushPipeline`, `PipelineParameter`, `ScheduledRun`, `RuntimeParams`, `Param`. Records: `Record`, `Records`, `TypedRecord`, `Transformations`, `Destinations`. Sources: `elastic_source`, `sql_source`, `s3_source`, `id_based_api_source`, `mock_source`, `BaseSource`, `AsyncSource`. Destinations: `kafka_destination`, `rabbitmq_destination`, `ibm_mq_destination`, `api_destination`, `s3_destination`, `console_destination`, `fan_out`, `pipeline_destination`, `BaseDestination`, `RecordDestination`, `PipelineDestination`. Decorators and classes: `transformation`, `destination`, `BaseTransformation`, `AsyncTransformation`, `RecordTransformation`, `SyncRecordTransformation`. Planning: `job`, `chunk`. Chaining: `start_pipeline`, `run_pipeline`. Config and secrets: `secret`, `RetryConfig`, `JobRetryConfig`, `load_query`, `load_query_text`, `literal`. Support: `ExecutionSummary`, `pipeline_registry`, `get_logger`. Errors: `PipelineError`, `SkipJob`, `SkipRecord`, `RecordValidationError`, `SourceError`, `DestinationError`, `PermanentDestinationError`, `RecordDestinationError`, `TransformationError`, `StepOutputError`, `SecretError`, `SourceRoundTripError`, `SourceContractError`, `SqlTemplateError`, `PipelineStartError`.

## Keeping it right

- One file per area, 8 KB at most: split a file that grows past it, and add its row above.
- A feature goes in the file of its area in the same change. `tests/unit/test_reference_docs.py`
  fails when a name an author can import, set, implement or type is missing, a file is too long or
  in no table, or a link is broken.
- What a user can do goes here; how it works inside, in `.claude/rules/`; why, in git.
