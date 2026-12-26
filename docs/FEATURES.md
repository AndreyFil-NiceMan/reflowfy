# Reflowfy: Complete Feature Reference

Version 1.1.12 · as of 2026-12-10

## 1. What Reflowfy is

Reflowfy moves and transforms data at scale: a pipeline pulls records from a **source**, passes them through **transformations**, and writes them to one or more **destinations**. The work is cut into independent **jobs**, dispatched over Kafka to a pool of workers, with PostgreSQL holding all execution state. This document lists every authoring feature and every way pipelines connect to each other. Sections 2 to 6 cover building one pipeline; section 7 covers combining pipelines; section 8 covers running, testing and operating them.

| Concept | What it is |
| --- | --- |
| Pipeline | A Python class (`AbstractPipeline` or `PushPipeline`) with a `name`. It registers itself automatically when the module is imported. |
| Source | Where records come from: Elasticsearch, SQL, S3, an ID-based HTTP API, mock data, or your own class. Its `split()` decides how work is cut into jobs. |
| Job | One independent slice of work: a narrowed source descriptor plus metadata. No records travel on Kafka. |
| Transformation | A step that changes the records of a job: batch or per record, sync or async. |
| Destination | Where records go: Kafka, HTTP API, console, another pipeline, or a destination chosen per record. |
| Execution | One run of a pipeline, with state `pending`, `running`, `paused`, `completed`, `failed` or `cancelled`. |
| Manager | Plans jobs, rate-limits, dispatches, and recovers. Workers and the manager only meet through Postgres and Kafka. |

**How one run flows.** `POST /run` reaches the API, which forwards to the manager. The manager runs `define_jobs` (default: your source's `split()`), saves the jobs to Postgres, then dispatches them (Kafka in `distributed` mode, in-process in `local` mode). A worker claims a job, rebuilds the source slice, calls `fetch()`, applies the transformations resolved from `define_transformations`, resolves `define_destination`, sends, and records the outcome.

**Two execution modes.** `local` runs everything in the manager process (the default docker-compose stack). `distributed` uses Kafka and real workers. The same pipeline code runs in both, and `/run` can pick the mode per call.

**Everything importable from `reflowfy`.** Pipelines and params: `AbstractPipeline`, `PushPipeline`, `PipelineParameter`, `ScheduledRun`, `RuntimeParams`, `Param`. Records: `Record`, `Records`, `TypedRecord`, `Transformations`, `Destinations`. Sources: `elastic_source`, `sql_source`, `s3_source`, `id_based_api_source`, `mock_source`, `BaseSource`, `AsyncSource`. Destinations: `kafka_destination`, `rabbitmq_destination`, `ibm_mq_destination`, `api_destination`, `s3_destination`, `console_destination`, `fan_out`, `pipeline_destination`, `BaseDestination`, `RecordDestination`, `PipelineDestination`. Decorators and classes: `transformation`, `destination`, `BaseTransformation`, `AsyncTransformation`, `RecordTransformation`, `SyncRecordTransformation`. Planning: `job`, `chunk`. Chaining: `start_pipeline`, `run_pipeline`. Config and secrets: `secret`, `RetryConfig`, `JobRetryConfig`, `load_query`, `load_query_text`, `literal`. Support: `ExecutionSummary`, `pipeline_registry`, `get_logger`. Errors: `PipelineError`, `SkipJob`, `SkipRecord`, `RecordValidationError`, `SourceError`, `DestinationError`, `PermanentDestinationError`, `RecordDestinationError`, `TransformationError`, `StepOutputError`, `SecretError`, `SourceRoundTripError`, `SourceContractError`, `SqlTemplateError`, `PipelineStartError`.

## 2. Defining a pipeline

A pipeline subclasses `AbstractPipeline[MyParams]` and sets a `name`. Registration is automatic at class-definition time. If `__init__` raises, registration is silently skipped, so the pipeline just does not appear. Discovery imports every module under `PIPELINE_MODULE` (default `pipelines`) plus sibling `sources/`, `destinations/` and `transformations/` folders. A pipeline in `pipelines/team_a/x.py` is served at `/pipelines/team_a/<name>/run` under a `team_a` Swagger tag.

### Class attributes and constructor arguments

| Attribute | Default | What it does |
| --- | --- | --- |
| `name` | required | Unique pipeline id; used in URLs, metrics and chaining. |
| `description` | empty | Shown in Swagger. |
| `rate_limit` | none (unlimited) | Jobs per minute. Also an `__init__` argument. |
| `config` | empty dict | Free-form pipeline configuration. |
| `enable_duplicate_records` | `True` | `False` turns on per-record content dedup (section 6). |
| `dedup_key` | none | Field name, or `staticmethod(lambda record, params: ...)`, naming what identifies a record. Needs `enable_duplicate_records = False`. |
| `job_retry` | none | A `JobRetryConfig`: retry failed jobs with backoff. |
| `record_type` | none | A `TypedRecord[...]` checked right after fetch. |
| `on_invalid_record` | `"fail"` | `"skip"` drops invalid records instead of failing the job. |
| `validate_steps` | `False` | Check each step's output against its return annotation. |
| `schedules` | empty | List of `ScheduledRun(name, cron, params)`, 5-field cron, validated at class definition. |

### Hooks you can implement

| Hook | Required | Runs where | Purpose |
| --- | --- | --- | --- |
| `define_source(runtime_params)` | one of source or jobs | manager | Return a source (or a list of records). Its `split()` cuts the jobs. In a `PushPipeline`: `define_source(records, runtime_params)`. |
| `define_jobs(runtime_params)` | one of source or jobs | manager | Own the splitting: return or `yield` jobs, each a record list, a source, or `job(records, **params)`. Streamed lazily. |
| `define_transformations(records, runtime_params)` | yes | worker | Return the ordered step list for this job. May be `async def`. |
| `define_destination(records, runtime_params)` | yes | worker | Return one destination, a list, `fan_out(...)`, a bare per-record class, or a bare `PushPipeline` class. May be `async def`. |
| `define_parameters()` | no | manager | Hand-written parameter list; otherwise derived from the params TypedDict. |
| `define_rate_limit(runtime_params)` | no | manager | Per-run rate limit; overridden by the `/run` value. |
| `should_apply_transformation(transformation, runtime_params, records)` | no | worker | Return `False` to decline a step for this job. May be `async def`. |
| `on_execution_complete(summary, runtime_params)` | no | manager | Fires once when the run ends `completed`. |
| `on_execution_failed(summary, runtime_params)` | no | manager | Fires once when the run ends `failed`. |
| `on_execution_cancelled(summary, runtime_params)` | no | manager | Fires once when the run is `cancelled`. |

Only `define_transformations`, `define_destination` and `should_apply_transformation` may be async. The other hooks raise `TypeError` at class definition if written as `async def`. `define_transformations` and `define_destination` run once per step and once per job on the worker, so they see the real fetched records.

### Helper methods on every pipeline

- `self.load_query("file.sql")` and `self.load_query_text(...)`: read a template from the project's `queries/` folder (found by walking up, subfolders searched). `.json` is parsed to a dict. Also module-level `reflowfy.load_query` / `load_query_text` for plain and decorated functions: the `queries/` folder above the calling file, then `./queries` and `./src/queries`.
- Any source can be read inside a transformation or `define_transformations`: `source.fetch(runtime_params)` in a `def`, `await source.fetch_async(runtime_params)` in an `async def`. It honours the source's `retry=`, the job's fetches share connections, and a fetch in `define_transformations` is made once per job.
- `literal(value)`: a value from outside put into a source's query as data, never rendered as a template. Records, pushed records and runtime params are marked already.
- `get_all_parameters()`, `validate_parameters(params)`, `apply_defaults(params)`, `resolve(params)`, `get_transformation_names()`, `get_runtime_parameters()`, `is_scheduled`, `to_dict()`.
- `resolve(params)` returns a `ResolvedPlan` value and stores nothing on the pipeline instance. Never keep per-execution state on the instance: the registered instance is shared by concurrent runs.

### Parameters

Parameters are declared once, as a type, and validation, defaults, CLI prompts and OpenAPI routes all follow from it:

```python
class MyParams(RuntimeParams, total=False):
    env: Required[Literal["dev", "prod"]]          # required, fixed choices
    limit: Annotated[NotRequired[int], Param("max rows", default=100)]

class MyPipeline(AbstractPipeline[MyParams]):
    name = "mine"
```

- Supported parameter types: `str`, `int`, `float`, `bool`, `list`, `dict`. A `Literal[...]` becomes `choices`. Lists and objects can be given as JSON or loose text.
- `PipelineParameter(name, description, required, param_type, default, choices)` is the hand-written form, with `validate`, `coerce` and `to_dict`.
- A pipeline with no params of its own uses `AbstractPipeline[RuntimeParams]`. An unsubscripted `AbstractPipeline` still works and hooks get `Any`.
- TypedDicts are closed: declare any extra key your own code writes into `runtime_params`.
- Reserved keys always available through `.get()`: `execution_id`, `batch_id`, `pipeline_name`, `created_at`, `batch_number`, `total_batches`, `retry_count`, `is_retry`, `pushed_records`, `skip_reason`, `skip_extra`. `records` exists only during planning of a `PushPipeline`.
- `define_source` and `define_jobs` run before the execution context exists, so reserved keys are absent there.

### Typing helpers

`Record` (`Dict[str, Any]`), `Records`, `TypedRecord[T]` (`{"data": T}`, subclassable), `Transformations`, `Destinations`. Prefer `@transformation` functions over `BaseTransformation` subclasses when you want your params type checked inside the step. The package ships `py.typed`.

## 3. Sources and job planning

### Built-in sources

| Factory | Key arguments | Notes |
| --- | --- | --- |
| `elastic_source` | `url`, `index`, `base_query`, `scroll`, `size`, `auth`, `verify_certs`, `docs_per_job`, `max_slices`, `pit_keep_alive`, `window_mode`, `retry` | `{{ param }}` templates in the query. `docs_per_job=N` plans `ceil(count/N)` jobs from one `search_after` pre-scan. Handles composite aggregations. |
| `sql_source` | `connection_url`, `query`, `id_column`, `time_column`, `batch_size`, `params`, `retry`, plus engine kwargs | `{{ value }}` becomes a bind parameter. Identifiers need `{{ name \| ident }}`. Lists become expanding binds. With `id_column`, `split()` cuts id ranges. |
| `s3_source` | `bucket`, `prefix`, `file_pattern`, `page_size`, `read_content`, `content_type`, `aws_access_key_id`, `aws_secret_access_key`, `region_name`, `endpoint_url`, `retry` | Needs optional `boto3`. Loaded on first use. `prefix` accepts templates. |
| `id_based_api_source` | `base_url`, `endpoint_template`, `ids`, `batch_size`, `method`, `headers`, `auth_type`, `auth_token`, `response_key`, `body`, `params`, `health_check_enabled`, `retry` | `{id}` in the template means one request per id. No `{id}` means one batch request with a body you build. Reads `pushed_records` in a `PushPipeline`. |
| `mock_source` | `data`, `batch_size` | In-memory data for tests and demos. `generate_sample_data(count)` helper. |
| `StaticSource` | `records` | What a `PushPipeline` uses when it has no `define_source`. A bare record list returned from `define_source` becomes one. |

### Elasticsearch window modes

- `window_mode="snapshot"` (default): all jobs read one point-in-time opened at planning, in exact `docs_per_job` windows. An Elasticsearch restart, or workers stopped longer than `pit_keep_alive` (30 minutes), fails every remaining job.
- `window_mode="range"`: windows are value ranges of the first `sort` key, and each job opens its own 5-minute PIT. A restart fails only jobs in flight; re-run them with `retry-failed`. Window sizes are approximate and live changes may or may not appear. Use it for long runs. On a numeric or date sort field the windows are cut from histogram counts (a few aggregation requests; 3M docs plan in ~1 s instead of ~1 min, also for 30 000 jobs); a keyword sort field falls back to the pre-scan. Documents without the sort field get one job of their own (a warning is logged when there are more than 2 × `docs_per_job` of them).

### Planning: how a run is cut into jobs

- **Default:** `define_jobs` calls `define_source`, and the source's `split()` yields narrowed sources, one per job.
- **Override `define_jobs`** to own the cut. Each element you return or `yield` is one job: a list of records, a `BaseSource`, or `job(records, **params)`. Yielding keeps memory constant for millions of jobs.
- `chunk(rows, size=N)` slices a list into job-sized lists.
- `job(records, **params)` gives one job its own params (tenant, shard, id). They merge into that job's `runtime_params` only.
- Jobs are written to Postgres in checkpoint groups of `CHECKPOINT_BATCH_SIZE`, in inserts of at most about 4 MiB (`PLAN_FLUSH_BYTES`); `plan_complete` is set only after the last job is saved.
- Records returned from `define_jobs` are saved in PostgreSQL with the job and travel inside its Kafka message. A job too large for a Kafka message (1 MiB by default) is sent as a reference, and the worker reads its records from PostgreSQL. Return re-fetching sources for large payloads all the same: they keep the database small. Upgrade the workers before the manager: an older worker skips such a message, and the job is sent again after `JOB_DISPATCH_LEASE_SECONDS`.

### Writing your own source

Subclass `BaseSource` (or `AsyncSource` for `async def fetch_async`). The subclass registers itself in `SourceFactory` under its class name, and every service discovers it on startup.

| Member | Role |
| --- | --- |
| `fetch(runtime_params, limit=None)` | Required. Return a list, tuple, `None`, or any iterable (a generator works). Anything else raises `SourceContractError`. |
| `health_check()` | Required. |
| `split(runtime_params)` | Optional. Yield narrowed sources, one per job. Default is one job. |
| `from_config(config)` | Rebuilds the source on the worker. Default `cls(**config)`, or `cls(config)` for the old signature. |
| `resolve_parameters`, `get_runtime_parameters` | Template resolution hooks. |
| `secret_fields` | Names credential keys so they are redacted. |
| `with_retry(RetryConfig)` or a `retry` class attribute | In-job retry of fetch. |

Planning proves the config round-trips (`SourceRoundTripError` if not). Reusable sources are plain functions returning a configured source; `reflowfy new source <name>` scaffolds one.

### Secrets

`secret("ENV_NAME")` holds the value of an environment variable but serializes as `{"$secret": "ENV_NAME"}`, so the credential never travels in a job message. Each worker reads it from its own environment: locally from `.env.pipelines` (`reflowfy test` and docker compose), on a cluster from the Secret named by `reflowfy deploy --env-from-secret`. A literal credential in a source config logs `literal_secret_serialized`.

## 4. Transformations

Steps run in the order `define_transformations` returns them. The runner re-resolves the list before every step, so a step may add later ones, but a re-resolution may only append: dropping or renaming a step that already ran fails the job with `TransformationError`. A list may hold decorated classes bare (`[add_tax, mul(factor=2)]`).

### Ways to write a step

| Form | Signature | Behavior |
| --- | --- | --- |
| `@transformation` (batch) | `f(records, runtime_params, **options) -> records` | Runs once per job. Sync functions run in a thread. |
| `@transformation` on `async def` | same | Awaited on the job's loop. |
| `@transformation(per_record=True)` on `async def` | `f(record, runtime_params, **options) -> record \| list \| None` | Every record awaited, `concurrency` at a time (default `TRANSFORM_CONCURRENCY`, 16). Order kept. |
| `@transformation(per_record=True)` on `def` | same | `SyncRecordTransformation`: records in order in one thread. |
| `BaseTransformation` subclass | `apply(records, runtime_params)` | For a step with its own constructor state. |
| `AsyncTransformation` subclass | `async def apply_async(...)` | Async batch step with state. |
| `RecordTransformation` subclass | `async def apply_record(...)`, plus `setup()` and `teardown()` | One shared client per job (an `httpx.AsyncClient` costs about 40 ms to build). |

The decorator works bare or called, and the name defaults to the function name (it is the metric label and must be unique).

### Decorator knobs (keyword-only)

| Knob | Applies to | Effect |
| --- | --- | --- |
| `name` | all | Step name in logs, metrics, `reflowfy test`. |
| `per_record` | all | Switches granularity. |
| `concurrency` | per-record `async def` | Records in flight. |
| `timeout` | `async def` | Seconds per record, or for the whole batch; becomes `TimeoutError`. Cannot stop code that blocks (logged as `step_blocks_event_loop`). Raises `TypeError` on a sync `def`. |
| `on_error` | per-record | `"fail"` (default) fails the job. `"skip"` drops the record, reason is the exception type name. |
| `retry` | all | A `RetryConfig` for in-job retries of this step. |

Knobs that cannot apply raise `TypeError` at decoration, not mid-job.

### Options

Parameters after `(records, runtime_params)` are options given when the step is built: `def multiply(records, params, *, factor)` is used as `multiply(factor=2)`. An unknown or missing option raises `TypeError` inside `define_transformations`. Options are kept on the instance as `.options`.

### The per-record return contract

A per-record step returns one dict, a list of dicts (one in, many out; `[]` drops it), or `None` (silent drop). Anything else (tuple, string, scalar, a list holding a non-dict) fails the job with `RecordContractError`, and `on_error="skip"` does not hide that.

### Controlling flow from inside a step

| Raise | Effect |
| --- | --- |
| `SkipRecord("why", extra={...})` | Drops that record with a counted reason. `extra` goes to a `record_skipped` log line only, never to stats or labels. Only valid in per-record steps. |
| `SkipJob("why", extra={...})` | Drops the whole job: no write, no failure. Allowed in `fetch`, any transformation, `define_transformations` and `define_destination`. Recorded as `completed` with 0 records and counted as `skipped`. |
| `TransformationError` | Fails the job. A bare exception is wrapped with the step name and the exact `culprit_index`. |

### Conditional steps

`should_apply_transformation(transformation, runtime_params, records)` on the pipeline runs before each step. Returning `False` keeps the step's position but does not run it; it is reported as mode `skipped`. If the hook raises, the job fails naming the step.

### Record validation (opt-in)

- `record_type = TypedRecord[Order]` checks records right after fetch, using pydantic in strict validate-only mode (records are never rewritten).
- `on_invalid_record = "fail"` raises `RecordValidationError`; `"skip"` drops with a reason like `invalid data.amount: missing`.
- `validate_steps = True` checks every step's output against its return annotation (`-> List[X]`, `-> X | None`, or an `output_type` class attribute). A mismatch always fails the job with `StepOutputError`.

### Other details

- Steps are sequential. Concurrent records of one step share `runtime_params`: read it, do not write it.
- `reflowfy new transformation <name>` scaffolds one.
- Starting another pipeline from a step is covered in section 7.

## 5. Destinations

`define_destination(records, runtime_params)` runs once per job and returns where the records go.

### What it can return

| Return value | Meaning |
| --- | --- |
| One destination | All records go there. |
| A list, or `fan_out(d1, d2, optional=[d2])` | Every record goes to each destination. Optional ones may fail without failing the job. |
| A bare `@destination(per_record=True)` class, or called with options | Each record chooses its own destination. |
| A bare `PushPipeline` class | Shorthand for `pipeline_destination(cls.name)`: the records start a run of that pipeline (section 7). |
| A list mixing routers and fixed destinations | Each record goes where the router chooses and to the others. |

### Built-in destinations

| Factory | Key arguments | Notes |
| --- | --- | --- |
| `kafka_destination` | `bootstrap_servers`, `topic`, `compression_type` (gzip), `retry_config`, `security_protocol`, `sasl_mechanism`, `sasl_username`, `sasl_password`, `lag_health_check_enabled`, `consumer_group_id`, `lag_threshold`, `lag_check_timeout`, `value_field`, `key`, `headers`, extra producer config | A job's messages go as one batch, all acks awaited together. `key` and `headers` take `{field}` templates or a function of the record. Optional consumer-lag health check. |
| `ibm_mq_destination` | `queue_manager`, `conn_name`, `channel`, `queue`, `username`, `password`, `cipher_spec`, `key_repository`, `key_repository_password`, `certificate_label`, `value_field`, `properties`, `persistent` (True), `retry_config` | One JSON message per record on an IBM MQ queue, committed in units of work of 500; a retry goes on from the first unit not written. `properties` takes `{field}` templates or a function of the record. Needs `reflowfy[ibmmq]` and IBM's MQ redistributable client. |
| `api_destination` | `url`, `method`, `headers`, `auth_type`, `auth_token`, `timeout`, `params`, `body`, `retry_config`, `health_check_enabled`, `dedup_identity`, `per_record`, `params_field`, `body_field` | Default is one request per job with `body` verbatim. `per_record=True` sends one request per record with `{field}` placeholders in url, params and headers. |
| `s3_destination` | `bucket`, `prefix`, `content_type` (json, jsonl, csv), `per_record`, `key`, `body_field`, `compression_type`, `extra_args`, `retry_config`, S3 credentials and endpoint, other `boto3.client` arguments | Needs `boto3`. One object per job, or per distinct `prefix` with `{field}` placeholders, named by the destination. `per_record=True` writes one object per record at `key`. |
| `console_destination` | `pretty_print`, `max_records_display`, `retry_config` | Prints records; for development. |
| `pipeline_destination` | `name`, `params`, `rate_limit` | Sends records as the pushed input of another `PushPipeline` (section 7). |

### API destination details

- 4xx other than 408, 425 and 429 raises `PermanentDestinationError` and is not retried. 5xx, 408, 425, 429 and connection errors are retried, and a `Retry-After` header replaces the backoff (capped by `max_wait_seconds`).
- Error messages carry no response body (`HTTP 404 Not Found (application/json, 812 bytes)`).
- A per-record request that is missing a placeholder field fails the job before any request is made, naming the record position.
- `params_field="query"` merges `record["query"]` over `params`; `body_field="x"` sends only `record["x"]`. `headers` can also be a function `record -> dict`.
- With dedup on, pass `dedup_identity` when the body carries the records.

### Kafka destination details

- `value_field="data"` sends `record["data"]` as the message value.
- `key="{customer_id}"` keeps one customer's messages on one partition, in order.
- `headers={"tenant": "{tenant_id}"}` or a function returning `{name: str | bytes | None}`. All headers for all records are built before the first send, so a bad record writes nothing.
- There is no `concurrency=` argument (removed in 1.1.4). Unknown producer settings are dropped with a one-time warning.

### One templating engine

`{field}` and `{data.region}` (dotted paths into nested dicts) are filled the same way everywhere: Kafka headers and key, API url, params and headers. Nothing is evaluated. A missing field raises `TemplateError` (a `ValueError`, not retried).

### A destination per record: `@destination(per_record=True)`

`@destination(name=None, per_record=True, on_error="fail"|"skip", concurrency=None, timeout=None)` turns a function `(record, runtime_params, **options) -> destination` (sync or async) into a router class.

- Records whose destinations share class, config and retry settings share one connection. 200 records over 3 topics open 3 producers.
- Routing is a reported step of the job (mode `route`), done before dedup and before the first send.
- `SkipRecord` skips with a reason; `on_error="skip"` skips any other exception by type name; `"fail"` raises `RecordDestinationError` naming the record position.
- `fan_out(by_region(env="x"), d2)` combines routers and fixed destinations. A skip from any router drops the record from the whole fan-out.
- `optional=[...]` marks destinations whose failure is logged and counted (`destinations_failed_optional`) but does not fail the job.
- A warning (`destination_per_record`) fires when 10 or more records each build their own destination: use templates instead.

### Connection pooling

Producers and HTTP clients are shared per worker event loop, keyed by cluster, credentials and client settings. Idle connections close after `DESTINATION_POOL_IDLE_SECONDS` (300). A failed connection is evicted so the retry builds a new one. Health checks are cached for 30 seconds per target. One request budget caps concurrency across all groups of a job.

### Writing your own destination

Subclass `BaseDestination` and implement `send(records, metadata)`. Optional: `health_check()`, `health_key()`, `identity_config()` (what makes two destinations the same for dedup), `close()`. Retries come from `retry_config` through `send_with_retry`. `reflowfy new destination <name>` scaffolds a reusable factory.

## 6. Reliability and run control

### Three layers of retry

| Layer | Configured with | Scope | Default |
| --- | --- | --- | --- |
| Step retry | `RetryConfig(max_attempts, min_wait_seconds, max_wait_seconds, multiplier, retry_on, never_retry)` | One call inside the job, right away. On `elastic_source(retry=)` (and the other sources), `source.with_retry(cfg)`, `@transformation(retry=)`, and destinations' `retry_config=`. | Off for sources and transformations; destinations default to 3 attempts. |
| Job retry | `job_retry = JobRetryConfig(max_retries, backoff_seconds, multiplier, max_backoff_seconds, retry_on, never_retry)` | A whole failed job goes back to `pending` after a backoff. Decided by the worker. | Off. |
| Lease recovery | `JOB_RUNNING_LEASE_SECONDS`, `JOB_DISPATCH_LEASE_SECONDS`, `JOB_MAX_ATTEMPTS` | A job whose worker disappeared. | Always on. |

- Error matching follows the cause chain. `never_retry` always wins. `SkipJob` and `SkipRecord` are never retried.
- Default never-retry set: `RecordValidationError`, `StepOutputError`, `PermanentDestinationError`, `KeyError`, `TypeError`, `ValueError` (so `TemplateError`).
- A retried job sees `runtime_params["retry_count"]` and `is_retry`. A retry re-sends what the first run had written unless dedup is on.

### Rate limiting

One token bucket per execution, in Postgres. Precedence: `/run` `rate_limit` override, then the rate stored on the execution, then `define_rate_limit(params)`, then the `rate_limit` attribute. Nothing set means unlimited. The bucket row is deleted when the execution ends.

### Content deduplication

Set `enable_duplicate_records = False` and each record is hashed (pipeline, record identity, destination identity minus credentials, per-job params) and claimed in `processed_records`. Records already claimed by another job are dropped. A job with nothing new ends `deduplicated`; a partial one ends `completed` with `records_deduplicated`. `dedup_key` (field name or `staticmethod` callable) narrows the identity when a step stamps volatile fields. Claims expire after `CONTENT_DEDUP_RETENTION_HOURS` (24). A destination whose body carries the records needs `dedup_identity`.

### Run control

| Action | Endpoint | Effect |
| --- | --- | --- |
| Start | `POST /run` (or `/pipelines/<name>/run`) | Body is the parameters; optional `mode` (`local` or `distributed`) and `rate_limit`. Returns an execution id. |
| Pause | `POST /executions/{id}/pause` | Stops sending; in-flight jobs finish. |
| Resume | `POST /executions/{id}/resume` | Starts a new dispatch loop. |
| Cancel | `POST /executions/{id}/cancel` | Marks unstarted jobs `cancelled`; running jobs finish. A finished run answers 409. |
| Retry failed | `POST /executions/{id}/retry-failed?error_contains=` | Requeues failed jobs, reopens the run, restarts its loop. |
| Force state | `PATCH /executions/{id}/state` | Only `failed` or `cancelled`, from a non-terminal state. Everything else answers 422. |

### What keeps a run alive

- **Dispatch loop:** keeps up to `MAX_IN_FLIGHT_JOBS` (default 1000) jobs in flight, no batch timeout, retries database errors with backoff, warns every 10 minutes without progress.
- **Driver lease:** one loop per execution, heartbeated; another manager takes over after `DRIVER_LEASE_SECONDS` (60).
- **Planning crash recovery:** a run whose manager died mid-plan is marked `failed` with a clear message; plans cannot be continued.
- **Worker claim fencing:** a claim token guards every worker write, so a stalled worker cannot overwrite a job another worker now owns (`job_claim_lost`, status `superseded`).
- **Graceful drain:** on SIGTERM a worker finishes the job in hand, commits, and leaves the group.
- **Compare-and-set transitions:** execution state changes cannot overwrite each other.
- **Pause during planning:** planning finishes, nothing dispatches until resume.

### Job states

`pending`, `dispatched`, `running`, `completed`, `failed`, `deduplicated`, `cancelled`. A job dropped by `SkipJob` is `completed` with 0 records, counted as `skipped`.

### Lifecycle hooks

`on_execution_complete`, `on_execution_failed`, `on_execution_cancelled` receive an `ExecutionSummary` (job counts for completed, failed, deduplicated, cancelled and skipped; records in, out, skipped and deduplicated; retries; duration; error message; up to five failed jobs' errors; `parent_execution_id`) and the run's params with defaults.

- At most once per execution; a sweeper recovers hooks a dead manager never fired.
- Run in a daemon thread with a `HOOK_TIMEOUT_SECONDS` (60) limit. A hook exception or timeout is stored in `hook_error` and never changes the execution state.
- `reflowfy test` never fires them.

### Secrets and API auth

- `REFLOWFY_API_TOKEN` on the API and manager makes every route except `/health` and `/metrics` require `Authorization: Bearer <token>` (Helm: `auth.apiToken` or `auth.existingSecret`).
- Stored rows are returned through `public_row`, which hides declared credential fields, any credential-named key at any depth, and URL passwords.

## 7. Combining pipelines

Reflowfy has four built-in ways for one pipeline to trigger another, plus scheduling and shared building blocks. Each differs in who asks, when the child starts, and what it receives.

| Mechanism | Called from | Child starts | Child receives | Parent affected by child failure? |
| --- | --- | --- | --- | --- |
| `start_pipeline(name, records=, params=, rate_limit=)` | A transformation or `define_destination` | After the asking job succeeds | `records` for a `PushPipeline`, or `params` for any pipeline | No. The child is marked `failed`. |
| `pipeline_destination(name, params=, rate_limit=)` | `define_destination`, `fan_out`, or a per-record router | After the job succeeds (same commit) | The records the job sends, as pushed input | No |
| Bare `PushPipeline` class returned from `define_destination` | `define_destination` | Same as `pipeline_destination(cls.name)` | The records the job sends | No |
| `run_pipeline(name, params, ...)` | `on_execution_complete`, `on_execution_failed`, `on_execution_cancelled` (or any manager-side code) | Right away, in its own thread | Params only | No. The hook cannot change the parent's state. |
| `ScheduledRun` / `/dlq/schedule` | Declared on the class, or via the API | At the cron time or due time | Fixed params | Not applicable |

### 7.1 `start_pipeline`: ask for a child run from inside a job

`start_pipeline(name, *, records=None, params=None, rate_limit=None)` from a transformation or `define_destination` requests a run of another pipeline once this job succeeds. The parent's params are not passed on.

- **Checked at the call:** target registered (project discovery runs once if not); push vs not (`records` only for a `PushPipeline`, `params` for the rest); `records` not nested in `params`; params JSON and valid for the target; records non-empty and JSON; at most `PIPELINE_START_MAX_RECORDS` (10,000) records per run per job; chain no deeper than `PIPELINE_START_MAX_DEPTH` (10). A failed check raises `PipelineStartError` (a `PipelineError` and `ValueError`, never retried).
- **Buffered per job:** requests with the same target, params and rate limit merge into one run with records concatenated. A retried or `on_error="skip"`ped call asks once. Requests made inside `define_destination` are dropped before dedup re-resolves it.
- **Saved with the job:** the request is written as a `pipeline_starts` row in the same transaction that marks the job `completed`, with a deterministic child execution id, so a job run twice starts each child once. A failed, dropped (`SkipJob`) or fully deduplicated job starts nothing.
- **Started by the manager:** the start poller (`PIPELINE_START_POLL_SECONDS`, default 2) claims pending rows with `SKIP LOCKED`, stages and starts the child. A child that cannot start is marked `failed` with an error; the parent job is untouched.
- **Lineage:** the child records `parent_execution_id` and `depth`; the worker sees `metadata["pipeline_depth"]`. `/executions/{id}/stats` shows `depth` and `child_pipelines` (counts and the first 100 runs with their states).

### 7.2 `pipeline_destination`: a pipeline as a destination

The records a job sends become the pushed input of a run of another `PushPipeline`.

- Build it in `define_destination`: `pipeline_destination("enrich_orders", params={...}, rate_limit=...)`. The target is checked there.
- Returning the bare `PushPipeline` class (alone or in a list) is the same as `pipeline_destination(cls.name)`.
- Works inside `fan_out`, inside a list with other destinations, and from a `@destination(per_record=True)` router. Records routed to the same target and params group into one run.
- `send` adds a start request through the same limits and the same commit as `start_pipeline`; `health_check` is always true; its identity for dedup is `{pipeline, params}`.
- Example fan-out: `[by_region, pipeline_destination("audit")]` writes each record where the router chooses and also starts the audit run.

### 7.3 `run_pipeline`: chain after an execution ends

`from reflowfy import run_pipeline`, then `run_pipeline(name, params, parent_execution_id=None, rate_limit=None, execution_id=None, mode=None)`. It validates like `/run`, creates the execution, and plans and dispatches it in its own thread, returning the new id at once. Called from a hook it records the hook's execution as `parent_execution_id`.

- Use it in `on_execution_complete` to run a follow-up pipeline, or in `on_execution_failed` to launch a repair or alert pipeline.
- Hooks fire once per execution end, so a chained run starts once. A lost hook is never re-run after it was claimed.
- It lives on the manager, so `reflowfy test` does not run it.

### 7.4 `PushPipeline`: the pipeline built to be a child

An `AbstractPipeline` pulls records from its source. A `PushPipeline` has them pushed in: the `/run` body is `{"records": [...]}` (any JSON objects).

| Aspect | Behavior |
| --- | --- |
| `records_per_job` | Default 100. Each job gets that many records. |
| No `define_source` | Each job's records travel as its data (a `StaticSource`). The worker sets `runtime_params["pushed_records"]` to a deep copy of the job's share. |
| With `define_source` | The pushed records say what to fetch. `define_source(records, runtime_params)` is called once per job with its share of them, as pushed: whole (`r["data"]["id"]`) from another pipeline's `pipeline_destination`. `records_per_job = 1` makes that one call per record. The form up to 1.2.0, `define_source(runtime_params)`, still runs. |
| `define_jobs` overridden | You own planning and read `params["records"]`. |
| Validation | `records` must be a non-empty list. Do not declare it in `define_parameters`. |
| Hooks that see it | Only `define_jobs` reads `records`. No job receives it. |
| Scaffold | `reflowfy new pipeline <name> --push` |

PushPipeline replaced the old `IdBasedPipeline` on 2026-12-08, with no alias: `input_ids` is now `records`, `current_ids` is `pushed_records`, `ids_batch_size` is `records_per_job`.

### 7.5 Scheduling and deferred runs

- **`schedules = [ScheduledRun(name, cron, params)]`:** several named 5-field cron triggers per pipeline, each with its own params. Names must be unique and cron valid, or the class fails to define.
- **Pause and resume:** `POST /schedules/{pipeline}/pause` and `/resume`, or `/schedules/{pipeline}/{schedule}/pause` and `/resume`, with an optional `{"reason": ...}`. The flag is `paused`, separate from `enabled`, so a restart does not undo a pause. A manual `/run` still works on a paused schedule. Resume sets `next_run_at` to the next cron time from now.
- **Inspect:** `GET /schedules`, `/schedules/{pipeline}`, `/schedules/{pipeline}/stats`, `/archive/jobs`.
- **DLQ queue ("run this later"):** despite the name, nothing fills it automatically. `POST /dlq/schedule` queues runtime params for a pipeline to run when due. Due jobs of one pipeline are grouped by identical params, one execution per distinct set. Manage with `GET /dlq/jobs`, `GET /dlq/jobs/{id}`, `DELETE /dlq/jobs/{id}`, `POST /dlq/jobs/{id}/dispatch`, `POST /dlq/pipelines/{name}/dispatch`. Statuses: `pending`, `completed`, `cancelled`.
- The cron scheduler and DLQ both start runs through the same stage-then-commit path as `/run`, so a crash cannot start a run while its row still looks due.

### 7.6 Combining inside one pipeline

| Pattern | How |
| --- | --- |
| Chain of steps | List several transformations; mix sync, async, per-record and batch freely. |
| Many jobs, different params | `define_jobs` yields `job(records, tenant=...)` per job. |
| Several sources in one plan | `define_jobs` yields a mix of record lists and different `BaseSource` objects. |
| Every record to several places | `define_destination` returns a list or `fan_out(...)`. |
| Each record to a different place | `@destination(per_record=True)` router, optionally combined in `fan_out`. |
| Optional side destinations | `fan_out(main, side, optional=[side])`. |
| Step toggled by data | `should_apply_transformation`. |

### 7.7 Shared building blocks

Reusable sources, destinations and transformations are plain functions or decorated classes in the sibling `sources/`, `destinations/` and `transformations/` folders, auto-discovered on every service. Any pipeline can import and use them. `reflowfy new source|destination|transformation <name>` scaffolds each.

### 7.8 Patterns that need no special API

These follow from the destinations above rather than from a dedicated feature: an `api_destination` pointed at another pipeline's `/pipelines/<name>/run` route, a `kafka_destination` feeding a topic another system consumes, and an external orchestrator calling `/run` for each stage and polling `/executions/{id}/stats`. They give no parent/child lineage, no shared transaction and no depth limit, unlike 7.1 and 7.2.

### 7.9 Testing chains

`reflowfy test` runs child pipelines at the call (default `--follow-starts`), indented under `start_pipeline -> X (depth n, k records)`. A child failure fails the command. It notes where production would differ, for example calls merged into one run. `--no-follow-starts` only lists them. `reflowfy.testing` exposes `started_pipelines` on job and pipeline results without running them.

## 8. Running, testing and operating

### The `reflowfy` CLI

| Command | What it does |
| --- | --- |
| `reflowfy init [path] --name --lock/--no-lock` | Scaffold a project: `src/pipelines`, `sources`, `destinations`, `transformations`, `queries`, `pyproject.toml`, `uv.lock`, three Dockerfiles, `.env`, `docker-compose.yml`, starter tests. |
| `reflowfy new pipeline <name> [--push]` | Scaffold a pipeline and its test. `--push` makes a `PushPipeline`. |
| `reflowfy new source \| destination \| transformation <name>` | Scaffold a reusable component. |
| `reflowfy test <pipeline or file>` | Run a pipeline locally, no Docker (below). |
| `reflowfy run [--build] [--detach]` | Start the local Docker Compose stack. |
| `reflowfy build` | Build and push images (`--registry`, `--project`, `--push/--no-push`, `--no-cache`, `--tag`). |
| `reflowfy deploy` | Helm deploy to Kubernetes or OpenShift (below). |
| `reflowfy check` | `kubectl get pods`: cluster health only. |
| `reflowfy version` or `-v` | Print the version. |

### `reflowfy test`

Fetches a capped sample through the same execution core the worker uses, applies the steps, and reports what each did (`5 -> 2 records (-3)`). A failing step names itself, the failing record index and the line. Exit code is non-zero on failure, so it works as a CI gate. The exception: when only some jobs of a `PushPipeline` fail, the exit code is 0 (`"ok": false` in `--json`); pass `--fail-fast` in CI.

| Flag | Effect |
| --- | --- |
| `--dry-run` | Print records instead of sending them. |
| `-l, --limit N` | Cap records fetched (default 100). |
| `-v`, `-vv` | Each job's steps, step timings and `runtime_params`; `-vv` shows every record and full tracebacks. |
| `-p, --param k=v` | Set a parameter without a prompt (repeatable). |
| `--no-input` | Never prompt; fail on a missing required parameter. |
| `--json` | Machine-readable report on stdout; pipeline prints go to stderr. |
| `--fail-fast` | On a push pipeline, stop at the first failed job. |
| `--save-fixture FILE`, `--fixture FILE`, `--update-fixture` | Record, replay and refresh a fixture of the run. |
| `--redact`, `--ignore`, `--freeze-step`, `--max-body-kb` | Fixture controls: hide values, ignore fields, freeze a step's recorded output, cap stored bodies. |
| `--follow-starts / --no-follow-starts` | Run the children of `start_pipeline` and `pipeline_destination` (default) or only list them. |

Parameters with `Literal` choices are picked with arrow keys in a terminal (`REFLOWFY_NO_MENU=1` keeps the typed prompt).

### HTTP API

| Route | Purpose |
| --- | --- |
| `POST /pipelines/[folder/]<name>/run` | Generated per pipeline with a typed body and Swagger docs. Optional `mode` and `rate_limit`. |
| `GET /pipelines`, `GET /pipelines/{name}` | List pipelines with parameters, folder, run path, schedules, retry config. |
| `GET /executions/{id}/status` | Public status. |
| Manager: `POST /run`, `/executions/{id}/stats`, `/jobs`, `/errors`, `/pause`, `/resume`, `/cancel`, `/retry-failed`, `PATCH /state` | Run and run control (section 6). |
| Manager stats: `GET /overview`, `/pipelines`, `/pipelines/{name}`, `/failures`, `/dlq` | Aggregate dashboards. |
| `GET /health`, `GET /metrics` | Always open, even with auth on. |
| Schedules and DLQ routes | Section 7.5. |

### Testing toolkit: `reflowfy.testing`

Install with `pip install "reflowfy[test]"`. Everything runs through the worker's own per-job core with no services.

| Tool | Use |
| --- | --- |
| `run_pipeline(name, params=, records=, jobs=, source=, destination=, send=, limit=, allow_network=, source_stubs=)` | Whole pipeline on your records. Returns a `PipelineResult` with `ok`, `sent`, per-job `JobResult`, and `started_pipelines`. |
| `apply_transformation(...)` and `StepResult` | One step through the real runner. |
| `make_records`, `record`, `make_params` | Build inputs. |
| `CaptureDestination`, `Sent` | Where records go instead of the real destination. |
| `mock_network`, `Session`, `MockHttp`, `MockSources` | Replay, record or pass through outside calls (httpx, requests, urllib3, elasticsearch, boto3, aiohttp). An unanswered call raises `UnmockedCallError`. |
| `assert_ok`, `assert_sent`, `assert_skipped`, `assert_job_dropped`, `assert_valid_records` | Assertions. |
| `load_fixture`, `record_fixture`, `run_fixture`, `assert_matches_fixture`, `diff_fixture`, `update_fixture`, `PipelineFixture`, `FixtureError` | Fixtures recorded from `reflowfy test --save-fixture`. |
| pytest plugin `reflowfy_pytest` | Fixtures `mock_http` and `mock_source`. |

### Observability

- **Logs:** `get_logger(__name__)` from `reflowfy`. Inside a worker job the execution, job and pipeline names are already bound. Never log record contents or credentials. `LOG_DESTINATION=elastic` ships logs to Elasticsearch, including from `reflowfy test` (`service.name: cli`).
- **Job stats** (JSON on the job row): records in, out, skipped (with reasons), deduplicated; `skip_reason`; per-step `transformation_times`; `timeline` (when each step ran, how long, and which failed); `step_retries`; `retry_count` and `error_history`; `destinations`; `destinations_failed_optional`; `started_pipelines`.
- **Metrics** (Prometheus at `/metrics`): `reflowfy_jobs_processed_total` with status values such as `completed`, `skipped`, `deduplicated`, `redelivered`, `superseded`, `cancelled`, `record_rate_stopped`, `dedup_waiting`, `retry_scheduled`, `lease_expired`; `reflowfy_jobs_failed_total` (by `error_type`); `reflowfy_records_processed_total`; `reflowfy_records_skipped_total`; `reflowfy_records_deduplicated_total`; `reflowfy_step_retries_total`; `reflowfy_pipeline_starts_total`.
- **Execution stats:** `/executions/{id}/stats` reports checkpoints, `jobs_cancelled`, `jobs_retry_scheduled`, hooks, `parent_execution_id`, `depth`, `child_pipelines`.

### Deployment

- **Local:** `reflowfy run` starts API, manager, Postgres and mock services through Docker Compose in `local` mode.
- **Distributed:** the same images with `EXECUTION_MODE=distributed`, Kafka, and a worker service from `Dockerfile.worker`.
- **Kubernetes and OpenShift:** `reflowfy deploy` installs packaged Helm charts for API, manager and worker (`--platform openshift` creates Routes; `--platform kubernetes`, for Rancher or any other cluster, an Ingress), with options for registry, project, Kafka (and SASL, username, password or existing secret), namespace, image pull secret, in-cluster Postgres (image, route, password), worker count, tag, topic and group id, log destination and Elasticsearch log credentials. The other settings of `.env` (log level and format, SASL protocol and mechanism, tracing, run history) are sent too. `--env-from-secret NAME` gives every service the keys of a Secret, for the variables your pipelines read; in the chart, `extraEnv` and `extraEnvFrom`. Every setting of the chart (disk, memory, CPU, KEDA, nodes) can go in the project's `deploy/values.yaml`, which beats `.env`; `--values`, `--set` and `--dry-run` as in Helm.
- **KEDA:** autoscale workers from Kafka lag (`--keda`, `--keda-min`, `--keda-max`, `--keda-lag-threshold`).
- **Worker pod:** 120 s termination grace for draining.
- **Images:** a base image holds the framework; service images install your project from `uv.lock`, run as user 10001 for OpenShift.

### Tunables (environment variables)

`EXECUTION_MODE`, `PIPELINE_MODULE`, `MAX_IN_FLIGHT_JOBS` (1000), `CHECKPOINT_BATCH_SIZE`, `DRIVER_LEASE_SECONDS` (60), `JOB_HEARTBEAT_SECONDS` (30), `JOB_RUNNING_LEASE_SECONDS` (300), `JOB_DISPATCH_LEASE_SECONDS` (3600), `JOB_MAX_ATTEMPTS` (3), `JOB_TIMEOUT_SECONDS` (0: off), `TRANSFORM_CONCURRENCY` (16), `DESTINATION_POOL_IDLE_SECONDS` (300), `CONTENT_DEDUP_RETENTION_HOURS` (24), `CONTENT_DEDUP_PURGE_CHUNK_SIZE` (10,000), `EXECUTION_RETENTION_HOURS` (24), `DLQ_ARCHIVE_RETENTION_HOURS` (720), `HOOK_TIMEOUT_SECONDS` (60), `HOOK_SWEEP_INTERVAL_SECONDS` (300), `HOOK_SWEEP_WINDOW_HOURS` (24), `PIPELINE_START_POLL_SECONDS` (2), `PIPELINE_START_MAX_RECORDS` (10,000), `PIPELINE_START_MAX_DEPTH` (10), `REFLOWFY_API_TOKEN`, `DB_SESSION_KEEPALIVES`, `LOG_DESTINATION`, `REFLOWFY_NO_MENU`.
