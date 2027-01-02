# Reflowfy

**A horizontally scalable data movement and transformation framework**

[![Read the docs](https://img.shields.io/badge/Read_the_docs-2450b8?style=for-the-badge)](https://andreyfil-niceman.github.io/reflowfy-docs/)

Reflowfy enables you to build pipelines that fetch data from sources, apply custom transformations, and send results to destinations—all with millions+ record scalability.

## 🎯 Key Features

- **Modern DX**: Two decorators — `@transformation` (whole batch, or `per_record=True`) and `@destination(per_record=True)` — and plain functions for reusable sources and destinations.
- **Auto-Discovery**: Pipelines and components are automatically discovered and registered — no manual `__init__.py` tracking required.
- **Horizontally Scalable**: Process millions of records in parallel using Apache Kafka.
- **Kubernetes-Native**: KEDA autoscaling from 0 to N workers based on queue lag.
- **Order-Independent**: Maximum parallelism without coordination overhead.
- **Two Execution Modes**: Local testing and distributed production execution.
- **Reliable by default**: job leases and redelivery checks, opt-in automatic retries, per-record deduplication, and executions you can pause, resume, cancel and retry.
- **Testable**: `reflowfy test` and `reflowfy.testing` run a pipeline exactly as a worker would, with no Docker and no network.

## 🏗 Architecture

```
User Request
    ↓ HTTP
API (FastAPI) ────→ ReflowManager Service (port 8001)
    │                    ↓
    │                PostgreSQL (state + checkpoints)
    │                    ↑                   ↓
    │                    │               Kafka Producer (rate limited) → Kafka Topic (reflow.jobs)
    │                    │                   ↓
    └─→ Execution Tracking               Worker Pool (KEDA scaled)
                                             ↓
                                        Destinations
```

**Components:**

- **ReflowManager**: Orchestrates jobs, enforces rate limits, and tracks state.
- **PostgreSQL**: Central source of truth for execution state and checkpoints.
- **Kafka**: Reliable job queue for load balancing.
- **Workers**: Consumers that process jobs and report status directly to PostgreSQL.
- **KEDA**: Autoscales workers based on Kafka lag.

## 🚀 Quick Start

Get up and running in minutes using the CLI scaffolding tools.

### 1. Install

```bash
pip install reflowfy
```

### 2. Initialize Project

Create a new project directory with sample pipelines, components, and Docker configurations:

```bash
reflowfy init my_project
cd my_project
```

This generates a standard project structure:

```text
my_project/
├── src/
│   ├── pipelines/      # Define pipelines here
│   ├── sources/        # Reusable source factories (plain functions)
│   ├── destinations/   # Reusable destination factories, per-record routers
│   ├── transformations/ # Reusable @transformation logic
│   └── queries/        # Query templates
├── pyproject.toml      # Project dependencies (uv)
├── uv.lock             # Locked versions — commit it
├── Dockerfile.api / Dockerfile.reflow-manager / Dockerfile.worker
├── .dockerignore
├── .env                # Reflowfy's settings (.env.pipelines: what your pipelines read)
└── docker-compose.yml
```

Dependencies are managed with [uv](https://docs.astral.sh/uv/): `uv add <package>` updates
`pyproject.toml` and `uv.lock`. The images install exactly what `uv.lock` pins
(`uv sync --locked`, so a stale lock fails the build), on top of the reflowfy base
image, and run as the non-root user `10001`. `reflowfy init` runs `uv lock` for you
when uv is installed. Building needs BuildKit (the default in Docker 23+ / compose v2).

### 3. Generate Components

Quickly scaffold new components:

```bash
reflowfy new pipeline user_sync
reflowfy new pipeline enrich_orders --push   # records are pushed to it, see below
reflowfy new source production_elastic
reflowfy new destination data_lake_s3
reflowfy new transformation flatten_json
```

### 4. Test a Pipeline (no Docker)

The fastest loop while writing a pipeline. Fetches a capped sample through the
same execution core the worker uses, applies your transformations, and reports
what each step did to the batch:

```bash
reflowfy test my_pipeline --dry-run
```

```
✓ Fetched 5 records
  ✓ my_pipeline_filter_active_users  5 → 2 records  (-3)
  ✓ my_pipeline_uppercase_names      2 → 2 records  (±0)
```

When a transformation raises, it tells you which one, what it received, and the
record that caused it — instead of a framework traceback:

```
❌ Transformation #2 failed: uppercase_last
   KeyError: 'last_name'

   Failing record (record 8 of 12):
     {"id": 7, "first_name": "user7", "active": true}

   Where:
     pipelines/my_pipeline.py:36 in apply
```

| Flag | What it does |
| ---- | ------------ |
| `--dry-run` | Print records instead of writing to the destination |
| `-l, --limit N` | Cap records fetched (default 100) |
| `-v`, `-vv` | Add each job's steps, step timings, `runtime_params` and full tracebacks; `-vv` shows every record |
| `-p, --param k=v` | Set a parameter without being prompted (repeatable) |
| `--no-input` | Never prompt; fail if a required parameter is missing |
| `--json` | Machine-readable report, for CI |
| `--fail-fast` | For a push pipeline with several jobs, stop at the first failed job and exit non-zero |

It exits non-zero when the run fails, so `reflowfy test <name> --no-input --json`
works as a CI gate. A push pipeline previews one report per job, so when several jobs
ran, one failed job is reported but does not by itself fail the run — pass
`--fail-fast` for the strict reading. A file path works in place of the name.

A parameter with a fixed set of values (`Literal["dev", "staging", "prod"]`) is
picked from a list in a terminal: ↑/↓ (or `k`/`j`) move, Enter picks, Esc cancels.
The cursor starts on the default, and an optional parameter with no default has a
`(leave unset)` row. The same list picks the pipeline when a file holds several.
Without a terminal (piped input, CI) you type the value, or its row number
(`2` → `staging`); `REFLOWFY_NO_MENU=1` keeps the typed prompt in a terminal too.

#### Write tests for it

`reflowfy.testing` runs a pipeline inside pytest, through the same code the worker
runs, with no Docker, Kafka or network. `reflowfy init` and `reflowfy new pipeline`
write a starter test for you.

```bash
pip install "reflowfy[test]"
pytest
```

```python
from reflowfy.testing import run_pipeline

def test_orders_are_taxed(mock_http):
    mock_http.get("https://crm.internal/customers/7", json={"tier": "gold"})

    result = run_pipeline("orders", params={"region": "eu"},
                          records=[{"id": 1, "amount": 10.0, "customer_id": 7}])

    assert result.ok
    assert result.sent[0]["tax"] == 2.0 and result.sent[0]["tier"] == "gold"
```

Or record one real run and let pytest replay it offline from then on:

```bash
reflowfy test orders --limit 50 --save-fixture basic --redact email
pytest                      # tests/fixtures/orders/basic.json::test_fixture[basic]
```

Full guide: [docs/TESTING_PIPELINES.md](docs/TESTING_PIPELINES.md).

### 5. Run Locally

Start the full stack (API, Manager, Worker, Kafka, Postgres) locally using Docker Compose:

```bash
# Verify everything builds
reflowfy run --build

# Run in background
reflowfy run -d
```

### 6. Deploy

Deploy to OpenShift/Kubernetes with a single command:

```bash
reflowfy deploy
```

---

## 🧠 Core Concepts: The Modern DX

Reflowfy keeps its authoring surface small:

| You write | How |
|---|---|
| A reusable source or destination configuration | a plain function returning `elastic_source(...)`, `kafka_destination(...)`, … |
| A step over the whole batch | `@transformation` |
| A step over each record (filter, map, explode, enrich) | `@transformation(per_record=True)` |
| A destination chosen per record | `@destination(per_record=True)` |
| A step or destination with its own state (a client, a cache) | subclass `BaseTransformation` / `RecordTransformation` / `RecordDestination` |

### 1. Define Reusable Sources and Destinations

A plain function that returns a configured connector is all it takes. Put it in your
`sources/` or `destinations/` directory and import it from any pipeline.

```python
# sources/prod_elastic.py
import os
from reflowfy import BaseSource, elastic_source

def prod_elastic(**overrides) -> BaseSource:
    return elastic_source(
        url=os.getenv("ELASTIC_URL"),
        index="production-logs",
        **overrides
    )

# destinations/prod_kafka.py
from reflowfy import kafka_destination

def prod_kafka(**overrides):
    return kafka_destination(
        bootstrap_servers="kafka:9092",
        topic="processed-events",
        **overrides
    )
```

No decorator is needed for this: a plain function is all it takes.

#### Choosing a destination

| You need | Use |
|---|---|
| One topic, one message per record | `kafka_destination(...)` |
| A RabbitMQ queue or exchange, one message per record | `rabbitmq_destination(...)` |
| One IBM MQ queue, one message per record | `ibm_mq_destination(...)` |
| One request per job, a body you build | `api_destination(url=..., body=...)` |
| One endpoint, one request per record | `@destination(per_record=True)` returning `api_destination(url=".../{id}")` |
| What a message holds varies per record | `{field}` templates or functions (below) |
| *Where* it goes varies per record — topic, cluster, region, credentials | `@destination(per_record=True)` returning one of the above |

The rule: **`@destination(per_record=True)` decides where a record goes; templates decide what each
message looks like.**

#### Per-record values: one template syntax everywhere

`{field}` is replaced by `record["field"]`; `{data.region}` walks nested dicts (records from a
source are `{"data": {...}}`). A record missing a field fails the job **before anything is
sent**, naming the record's position, never its values. Wherever a template is accepted, a
function of the record works too.

```python
kafka_destination(
    bootstrap_servers="kafka:9092",
    topic="events",
    key="{customer_id}",                      # message key: one customer, one partition, in order
    value_field="data",                       # send record["data"] as the message value
    headers={"tenant": "{tenant_id}"},        # or a function: lambda r: {"type": r["type"]}
)

@destination(per_record=True)                                 # one request per record
def to_users(record, runtime_params):
    return api_destination(
        url="https://api.example.com/users/{data.user_id}",   # URL-encoded
        params={"version": "{version}"},
        headers={"X-Tenant": "{tenant_id}"},
        body=record["payload"],                               # left out: the whole record
    )
```

- `kafka_destination` sends each job's messages as **one batch**: all handed to the producer,
  acks awaited together. Order on a partition is kept.
- A per-record `api_destination` keeps **16 requests in flight** per job
  (`TRANSFORM_CONCURRENCY`), so they may land out of order; make the endpoint idempotent.
- Neither destination takes `concurrency=` any more (removed in 1.1.4): to set a limit, use
  `@destination(per_record=True, concurrency=N)`.

#### A destination per record: `@destination(per_record=True)`

When the records of one job go to different places — another topic, another cluster, other
credentials — choose the destination per record. The function is called once for every record
with `(record, runtime_params)` and returns that record's destination, built exactly as you
build one today:

```python
# destinations/by_region.py
import os
from reflowfy import destination, kafka_destination, secret

CLUSTERS = {"eu": "kafka-eu:9092", "us": "kafka-us:9092"}

@destination(per_record=True, on_error="skip")
def by_region(record, runtime_params):
    region = record["region"]
    return kafka_destination(
        bootstrap_servers=CLUSTERS[region],
        topic=f"orders-{region}-{runtime_params.get('env', 'dev')}",
        sasl_username=os.environ["KAFKA_USER"],
        sasl_password=secret(f"KAFKA_PASSWORD_{region.upper()}"),
    )

# in the pipeline
def define_destination(self, records, runtime_params):
    return by_region
```

- **Connections are shared per job.** Records whose destinations have the same class and
  config share one; beyond that, one Kafka producer serves every topic of a cluster (per
  credentials), one HTTP client every request to a host, and each cluster or host is
  health-checked once. Building a destination is cheap: none connects before its first send.
- **One limit:** `concurrency` (default `TRANSFORM_CONCURRENCY`, 16) is the job's whole budget —
  per-record API requests in flight across *all* its destinations together, destinations sent
  to at once, and records routed at once by an `async def` function. `concurrency=1` sends
  one request at a time, in order. A Kafka destination is one batch and needs no limit.
- Every record is routed before anything is sent. A failing record fails the job with nothing
  written (`record_destination 'by_region' failed on record 37 of 200: KeyError`) — unless
  `on_error="skip"`, which skips it with the exception's type as the reason.
  `raise SkipRecord("unknown region")` skips a record either way; `SkipJob` drops the job.
  `timeout=` bounds each record of an `async def` function and follows `on_error`.
- Skips are reported like a per-record transformation's: the job's `records_skipped` /
  `record_skip_reasons`, `reflowfy_records_skipped_total{transformation="by_region"}`, and a
  log line. The job's `stats` also show how many `destinations` it wrote to.
- Each destination is sent with its own retries, so a failing one does not re-send those
  already written. Order is kept within a destination, not across them.
- Put only *where* in the function's f-strings (host, region, topic, credentials) and
  per-record values in templates — `api_destination(url=f"https://{record['region']}.api.com/users/{{id}}")`
  groups by region and URL-encodes the id. A job that builds a destination per record logs a
  one-time warning saying so.
- The destination's name (in logs, metrics and errors) is the function's;
  `@destination("other_name", per_record=True)` sets another.
- Keyword arguments given in `define_destination` — `by_region(env="prod")` — are passed
  on to every call; a function without options can be returned bare (`return by_region`).
  Filter records in a transformation, not here: returning anything but a
  destination fails the job.

### 2. Create Reusable Transformations

One decorator, `@transformation`, in your `transformations/` directory. By default the
function gets the whole batch; with `per_record=True` it gets one record at a time.

```python
# transformations/clean_names.py
from typing import List, Optional

from reflowfy import Record, Records, RuntimeParams, SkipRecord, transformation

@transformation
def clean_names(records: Records, runtime_params: RuntimeParams) -> Records:
    """Normalize user names."""
    for record in records:
        if "name" in record:
            record["name"] = record["name"].strip().title()
    return records

@transformation(per_record=True)
def active_only(record: Record, runtime_params: RuntimeParams) -> Optional[Record]:
    return record if record.get("active") else None          # None drops the record

@transformation(per_record=True)
def one_per_item(record: Record, runtime_params: RuntimeParams) -> List[Record]:
    return [{**record, "item": i} for i in record["items"]]  # a list replaces it

@transformation(per_record=True, concurrency=32, timeout=10, on_error="skip")
async def enrich(record: Record, runtime_params: RuntimeParams, *, region: str) -> Record:
    if record.get("test"):
        raise SkipRecord("test account")                     # dropped, reason counted
    return {**record, "profile": await lookup(region, record["user_id"])}  # your own async call
```

- The step's name (logs, metrics, `reflowfy test`) is the function's;
  `@transformation("other_name")` sets another. Names are unique.
- `def` or `async def`, either way. A per-record `def` runs its records in order in a thread;
  a per-record `async def` runs `concurrency` of them at once (default
  `TRANSFORM_CONCURRENCY`, 16). `timeout` bounds each record's call, or the whole batch.
  `concurrency` and `on_error` exist only per record, and `concurrency`/`timeout` only for
  `async def`; anything else fails when the module is imported, saying why.
- Parameters after `(records|record, runtime_params)` are options: `enrich(region="eu")`.
  A step without options is listed bare (`clean_names`) or called (`clean_names()`).

_(Subclass `BaseTransformation`, `RecordTransformation` or `SyncRecordTransformation` for
a step with its own state — say, an HTTP client opened once per job in `setup()`)._

### 3. Build a Pipeline

Pipelines connect your sources, transformations, and destinations. Subclass `AbstractPipeline` and map your components.

**Pipelines are auto-registered** upon interpretation — no manual registry calls needed!

```python
# pipelines/user_sync_pipeline.py
from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    BaseSource,
    Records,
    RuntimeParams,
    Transformations,
)
from sources.prod_elastic import prod_elastic
from destinations.prod_kafka import prod_kafka
from transformations.clean_names import clean_names

class UserSyncPipeline(AbstractPipeline[RuntimeParams]):
    # The auto-registration system uses this exact name:
    name = "user_sync_pipeline"
    rate_limit = 3000  # jobs per minute

    def define_source(self, runtime_params: RuntimeParams) -> BaseSource:
        # Override the base query for this specific pipeline
        return prod_elastic(
            base_query={"query": {"match": {"type": "user_signup"}}}
        )

    def define_transformations(
        self, records: Records, runtime_params: RuntimeParams
    ) -> Transformations:
        # Steps without options are listed bare; others are called with them
        return [clean_names, active_only]

    def define_destination(
        self, records: Records, runtime_params: RuntimeParams
    ) -> BaseDestination:
        return prod_kafka()

# ✅ That's it! The pipeline is automatically discovered.
```

#### A pipeline you push records to: `PushPipeline`

An `AbstractPipeline` pulls its records from the source it defines. A `PushPipeline` has them
pushed in: the caller sends a list of JSON objects and the pipeline splits it into jobs of
`records_per_job` (default 100).

```python
from reflowfy import PushPipeline, RuntimeParams, kafka_destination

class EnrichOrders(PushPipeline[RuntimeParams]):
    name = "enrich_orders"
    records_per_job = 100

    def define_transformations(self, records, runtime_params):
        return [add_tax]                 # records are the pushed objects themselves

    def define_destination(self, records, runtime_params):
        return kafka_destination(topic="orders")
```

```bash
curl -X POST http://localhost:8000/pipelines/enrich_orders/run \
  -H "Content-Type: application/json" -d '{"records": [{"id": 1, "amount": 10}]}'
```

To fetch with the pushed records instead (a user per ID, say), implement
`define_source(self, records, runtime_params)`: it is called once per job with that job's share,
`ids=[r["id"] for r in records]`. The whole list is `runtime_params["records"]`, which only
`define_jobs` sees.

#### Starting another pipeline from a job

A transformation (or `define_destination`) can start another pipeline. The run starts once
the job succeeds; a job that fails or is dropped starts nothing, and a job that runs again
does not start it twice.

```python
from reflowfy import start_pipeline, transformation

@transformation
def find_new_customers(records, runtime_params):
    new = [r["customer"] for r in records if r.get("is_new")]
    if new:
        start_pipeline("onboard_customers", records=new)       # a PushPipeline: its input
    start_pipeline("daily_report", params={"region": "eu"})     # any other pipeline: params only
    return records
```

Calls in one job with the same target and params become one run, with their records
concatenated. The parent's params are not passed on. Records must be JSON, at most
`PIPELINE_START_MAX_RECORDS` (10 000) per run per job; a chain of pipelines starting
pipelines stops at `PIPELINE_START_MAX_DEPTH` (10). A mistake (unknown pipeline, invalid params)
fails the job at the call.

To send a job's records to a `PushPipeline`, make it the destination:

```python
from reflowfy import pipeline_destination

def define_destination(self, records, runtime_params):
    return pipeline_destination("enrich_orders", params={"region": "eu"})
    # or simply: return EnrichOrders   (the PushPipeline class, when it needs no params)
```

It works like any destination: in a list or `fan_out` beside a Kafka topic, or returned per
record by a `@destination(per_record=True)` function. `reflowfy test` runs the started
pipeline right where it was asked (nested in the output, `↳ pipeline_destination →
enrich_orders`), and says where production would differ (production merges a job's requests
to one target into one run, after the job succeeds). `--no-follow-starts` only lists them
(`→ would start enrich_orders (2 records)`); in a test,
`run_pipeline(...).started_pipelines`. `/executions/{id}/stats` lists the child runs
(`child_pipelines`).

### 4. Logging and Errors

**Logging.** Get a logger at module level with `get_logger(__name__)`. There is no `self` to reach for — it works the same in a transformation, a source factory, or a plain helper:

```python
# transformations/clean_names.py
from reflowfy import transformation, get_logger

logger = get_logger(__name__)

@transformation
def clean_names(records, context):
    logger.info("Normalizing %d names", len(records))
    return records
```

Every line is automatically stamped with `execution_id`, `job_id` and `pipeline_name` — you never pass them yourself:

```json
{"@timestamp": "2026-08-05T09:12:44Z", "log.level": "info",
 "logger": "reflowfy.transformations.clean_names",
 "message": "Normalizing 250 names",
 "execution_id": "exec-7f3a", "job_id": "job-0012", "pipeline_name": "user_sync_pipeline"}
```

Control it with env vars: `LOG_LEVEL` (default `INFO`), `LOG_JSON` (default `true`; `reflowfy test` defaults to `false` for readable terminal output), and `LOG_DESTINATION` (`stdout` | `elastic` | `both`).

**Errors.** Raise from any `define_*` hook or transformation to fail the job. Use `PipelineError` to mark a deliberate failure:

```python
from reflowfy import PipelineError, get_logger

logger = get_logger(__name__)

class UserSyncPipeline(AbstractPipeline[RuntimeParams]):
    name = "user_sync_pipeline"

    def define_destination(
        self, records: Records, runtime_params: RuntimeParams
    ) -> BaseDestination:
        if not records:
            raise PipelineError("nothing survived transformation")
        return prod_kafka()
```

The job is marked `failed` and the message, exception type and full traceback are stored on the job record. Unexpected errors are wrapped so the message names the step that failed:

```
PipelineError: define_destination of pipeline 'user_sync_pipeline' raised KeyError: 'KAFKA_URL'
```

The original exception stays reachable as `err.original_error`. Also available: `SourceError`, `DestinationError`, `TransformationError`.

> **A pipeline that fails to construct is not registered.** If your `__init__` raises, the pipeline can't be built, so it won't appear — but the traceback is logged at ERROR on startup, and the later lookup tells you why:
> `Pipeline 'user_sync' not found in registry (it failed to register: KeyError: 'ELASTIC_URL')`

### 5. Run and Control Executions

Every pipeline gets a run route on the API (port 8000): `POST /pipelines/<name>/run`, or
`POST /pipelines/<folder>/<name>/run` for a pipeline in a subfolder of `pipelines/`:

```bash
curl -X POST "http://localhost:8000/pipelines/user_sync_pipeline/run?mode=distributed&rate_limit=600&env=prod" \
  -H "Content-Type: application/json" -d '{}'
```

Scalar pipeline parameters (`env=prod`) are query parameters; list and dict ones (a
PushPipeline's `records`) go in the JSON body. Swagger at `/docs` shows each pipeline's route.

The ReflowManager (port 8001) takes the same run directly, and controls it afterwards:

```bash
curl -X POST http://localhost:8001/run -H "Content-Type: application/json" \
  -d '{"pipeline_name": "user_sync_pipeline", "runtime_params": {}, "mode": "distributed"}'
# -> {"execution_id": "...", ...}

GET  /executions/{id}/status        # state and job counts
GET  /executions/{id}/stats         # records, skips, retries, hooks, timings
GET  /executions/{id}/jobs          # every job with its stats JSON
GET  /executions/{id}/errors        # failed jobs and their errors
POST /executions/{id}/pause         # stop dispatching; jobs in flight finish
POST /executions/{id}/resume
POST /executions/{id}/cancel        # jobs not yet started are cancelled
POST /executions/{id}/retry-failed  # requeue failed jobs (optionally ?error_contains=...)
```

`mode` is `local` (in-process, no workers) or `distributed` (Kafka and the worker pool);
`rate_limit` is jobs per minute. Set `REFLOWFY_API_TOKEN` on the API and the manager and every
route but `/health` and `/metrics` requires `Authorization: Bearer <token>`.

### 6. Pipeline Behaviour

All of these are opt-in and set on the pipeline class.

**Dropping records and jobs.** Inside a per-record transformation, return `None` to drop a record
silently or `raise SkipRecord("why")` to drop it with a reason; `raise SkipJob("why")` anywhere in
a job drops the whole job without failing it. Both are counted on the job's stats and in metrics.
Both take `extra=`, the same fields a logger call takes, for what the reason must not hold:

```python
raise SkipRecord("user inactive", extra={"user_id": record["user_id"]})  # a record_skipped line
raise SkipJob("tenant disabled", extra={"tenant": params["tenant"]})      # on the job_dropped line
```

A `SkipRecord` with `extra` gets an info line of its own (one per record); without it, skips are
only counted. The fields go to logs only, never to stats or metric labels.

**Retries.** A worker that disappears has its job re-run automatically (leases). To retry jobs
that *fail*, set `job_retry`; bad data and bugs (`KeyError`, validation errors, HTTP 4xx) are
never retried:

```python
from reflowfy import JobRetryConfig

class UserSyncPipeline(AbstractPipeline[RuntimeParams]):
    name = "user_sync_pipeline"
    job_retry = JobRetryConfig(max_retries=2, backoff_seconds=30)
```

That re-runs the whole job later. To retry just the call that failed, right away and inside the
job, give the step a `RetryConfig` — sources, transformations and destinations take the same one:

```python
from reflowfy import RetryConfig

elastic_source(..., retry=RetryConfig(max_attempts=4))               # or any_source.with_retry(...)

@transformation(per_record=True, retry=RetryConfig(max_attempts=3))  # only the failing record
async def enrich(record, runtime_params): ...

kafka_destination(..., retry_config=RetryConfig(max_attempts=5))     # 3 attempts by default
```

Sources and transformations retry timeouts, connection errors and `SourceError`/`DestinationError`
by default (never `KeyError`/`TypeError`/`ValueError`); destinations retry a `DestinationError`
other than an HTTP 4xx. `retry_on=` / `never_retry=` change that. Retries show up as `step_retry`
log lines, `step_retries` in the job's stats and `reflowfy_step_retries_total{pipeline, step}`.

**Rate limit.** `rate_limit = 600` (jobs per minute), or compute it in
`define_rate_limit(params)`; `?rate_limit=` on the run overrides both. Nothing set means unlimited.

**Deduplication.** `enable_duplicate_records = False` makes workers skip records already sent to the
same destination (across executions, for 24 h). `dedup_key = "order_id"` decides what identifies a
record.

**Validating records.** `record_type = TypedRecord[Order]` checks every fetched record against a
TypedDict (`on_invalid_record = "skip"` drops bad ones instead of failing the job), and
`validate_steps = True` checks each step's output against its return annotation.

**Schedules.** `schedules = [ScheduledRun(name="nightly", cron="0 2 * * *", params={...})]`,
on the clock of the pipeline's `timezone` (Israel time unless it names another).
Pause the cron runs from the API without a redeploy, and resume them later:

```bash
curl -X POST localhost:8000/schedules/my_pipeline/pause -d '{"reason": "db migration"}' \
     -H 'Content-Type: application/json'                      # every schedule of the pipeline
curl -X POST localhost:8000/schedules/my_pipeline/nightly/pause   # one named schedule
curl -X POST localhost:8000/schedules/my_pipeline/resume          # next run: next cron time
curl localhost:8000/schedules                                     # paused, paused_at, paused_reason
```

A pause stops only the scheduler: a manual run still works, and the pause survives restarts.

**Lifecycle hooks and chaining.** `on_execution_complete(summary, params)`,
`on_execution_failed(...)` and `on_execution_cancelled(...)` run once when an execution ends;
`run_pipeline("next_pipeline", params)` inside a hook starts a follow-up run linked to this one.

---

## 🔌 Built-in Connectors

### Sources

- **Elasticsearch** (`elastic_source`): `docs_per_job=N` plans one job per N documents over a point
  in time; `window_mode="range"` gives each job its own range of the first sort key, for long
  runs that must survive an Elasticsearch restart.
- **SQL** (`sql_source`): every `{{ value }}` in the query is a bind parameter, written unquoted
  (`WHERE day >= {{ day }}`); table and column names go through `{{ name | ident }}`. Split by ID
  range.
- **HTTP API** (`id_based_api_source`): fetches IDs in batches, with offset/cursor pagination and
  several auth strategies.
- **S3** (`s3_source`, needs `boto3`): splits a bucket by prefix.

Keep credentials out of job messages with `secret("ENV_VAR")`: the worker reads the variable
from its own environment. Put the variable in `.env.pipelines` beside `.env`, one `KEY=value`
per line without quotes: `reflowfy test` and `docker compose` (2.24 or newer) read it, and on a
cluster it becomes a Secret (see [Kubernetes Deployment](#-kubernetes-deployment)).

A source of your own subclasses `BaseSource` (`fetch` may return a list or `yield`
its records) or `AsyncSource` (`async def fetch_async`, awaited on the worker):

```python
class Rows(BaseSource):
    def fetch(self, runtime_params, limit=None):
        for row in cursor_for(self.config):
            yield {"id": row.id}

class Users(AsyncSource):
    async def fetch_async(self, runtime_params, limit=None):
        async with httpx.AsyncClient() as client:
            return (await client.get(self.config["url"])).json()
```

### Destinations

- **Kafka** (`kafka_destination`): one message per record, sent as one batch per job; per-record
  `key=` and `headers=` (templates or functions), `value_field=`.
- **RabbitMQ** (`rabbitmq_destination`, needs `reflowfy[rabbitmq]`): one message per record to a
  queue or an exchange, with publisher confirms; per-record `routing_key=` and `headers=`.
- **HTTP** (`api_destination`): one request per job with a body you build, or, returned from a
  `@destination(per_record=True)` function, one request per record with `{field}` URL, query and header templates. 4xx is not retried;
  5xx, 429 and connection errors are, honouring `Retry-After`.
- **S3** (`s3_destination`, needs `boto3`): one object per job (JSON, JSON lines or CSV, optionally
  gzipped, `{field}` partitions in `prefix=`), or `per_record=True` for one object per record at
  its own `key=`. Works with S3-compatible stores (`endpoint_url=`).
- **IBM MQ** (`ibm_mq_destination`): one message per record on a queue, in units of work, with
  TLS and per-record message properties. Needs `reflowfy[ibmmq]` and IBM's MQ client library.
- **Console** (`console_destination`): structured output for local debugging.

- **Another pipeline** (`pipeline_destination`, or a `PushPipeline` class): the job's records
  become the pushed input of a run of that pipeline.

Return a list (or `fan_out(a, b, optional=[b])`) from `define_destination` to send every record
to several destinations, or a `@destination(per_record=True)` function to choose one per record.

## ⚙️ Configuration

Services are configured with environment variables. The ones you are most likely to set:

| Variable | Used by | Default | What |
|---|---|---|---|
| `DATABASE_URL` | manager, worker | — | PostgreSQL connection |
| `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC` | manager, worker | `reflow.jobs` topic | Kafka (plus `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_*`) |
| `KAFKA_GROUP_ID` | manager, worker | `reflowfy-workers` | the workers' consumer group; the manager reports its lag |
| `EXECUTION_MODE` | manager | `distributed` | `local` runs jobs in-process, without Kafka |
| `PIPELINE_MODULE` | all | `pipelines` | where pipelines are discovered |
| `REFLOWFY_API_TOKEN` | API, manager | unset | bearer token required on every route but `/health`, `/metrics` |
| `TRANSFORM_CONCURRENCY` | worker | `16` | default records in flight for per-record steps and destinations |
| `MAX_IN_FLIGHT_JOBS` | manager | `1000` | jobs dispatched but not finished, per execution |
| `PIPELINE_START_MAX_RECORDS`, `PIPELINE_START_MAX_DEPTH` | worker | `10000`, `10` | `start_pipeline` limits: records per child run per job, chain depth |
| `PIPELINE_START_POLL_SECONDS` | manager | `2` | how often child runs asked for by jobs are started |
| `JOB_HEARTBEAT_SECONDS`, `JOB_RUNNING_LEASE_SECONDS`, `JOB_MAX_ATTEMPTS` | worker, manager | `30`, `300`, `3` | when a job whose worker disappeared is re-run |
| `JOB_TIMEOUT_SECONDS` | worker | `0` (off) | fail a job that runs longer (waiting for a rate limit does not count); a worker whose code is stuck in a thread exits to be restarted (chart: `worker.jobTimeoutSeconds`) |
| `LOG_LEVEL`, `LOG_JSON`, `LOG_DESTINATION` | all | `INFO`, `true`, `stdout` | logging (`elastic` / `both` ship to Elasticsearch) |
| `API_HOST`, `API_PORT` | API | `0.0.0.0`, `8000` | where the API listens |

## 🐳 Kubernetes Deployment

Reflowfy natively supports OpenShift/Kubernetes via `reflowfy deploy`.

1. **Configure environment**: Define connection strings in your `.env`:
   ```bash
   REGISTRY=ghcr.io/myname
   PROJECT=my-project
   KAFKA_BOOTSTRAP_SERVERS=prod-kafka:9092
   ```
   Every setting in the scaffolded `.env` is sent on each deploy, except those it marks as local.
2. **Give your pipelines their variables** (`secret("ORDERS_DB_URL")`): make a Secret of
   `.env.pipelines` and name it. `deploy` lists the names it did not send, never the values.
   ```bash
   kubectl create secret generic reflowfy-pipelines -n NAMESPACE --from-env-file=.env.pipelines
   echo 'PIPELINE_ENV_SECRET=reflowfy-pipelines' >> .env   # or --env-from-secret
   ```
3. **Deploy**:
   ```bash
   reflowfy deploy
   ```
   Creates the API, Manager, auto-scaled KEDA Workers, and (optionally) PostgreSQL, dynamically injecting your pipeline code into the containers.

## 🧪 Developing Reflowfy

```bash
uv sync --all-extras
uv run pytest tests/unit --cov            # unit tests (CI requires 99% coverage)
uv run ruff check reflowfy/ && uv run pyright && uv run mypy reflowfy/
./scripts/run_e2e_tests.sh                # end to end on a Docker stack (local mode)
```

`tests/e2e_distributed/` runs the same kind of tests over Kafka and real workers, against a
deployment or the local Docker stack; see its README. CI does not run
either E2E suite; run them locally.

## 📝 License

MIT
