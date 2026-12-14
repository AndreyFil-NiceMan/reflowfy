# AbstractPipeline

> Online: https://reflowfy.dev/core-concepts/pipelines/abstract-pipeline

`AbstractPipeline` is the standard pipeline: it reads its records from a source it defines, and
Reflowfy splits that source into jobs that run in parallel.

## Defining a pipeline

Subclass `AbstractPipeline`, give it a `name`, and implement `define_source` (or `define_jobs`),
`define_transformations` and `define_destination`. Declare the parameters as a typed dict and pass
it as the type argument:

```python
# src/pipelines/user_sync.py
from typing import Literal

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    Param,
    Records,
    RuntimeParams,
    Transformations,
    elastic_source,
    kafka_destination,
    secret,
    transformation,
)


class UserSyncParams(RuntimeParams, total=False):
    env: Required[Literal["dev", "prod"]]
    uppercase: Annotated[NotRequired[bool], Param("Uppercase the names", default=False)]


@transformation
def clean_names(records: Records, runtime_params: UserSyncParams) -> Records:
    for record in records:
        record["name"] = record["data"].get("name", "").strip()
    return records


@transformation
def uppercase(records: Records, runtime_params: UserSyncParams) -> Records:
    for record in records:
        record["name"] = record["name"].upper()
    return records


class UserSyncPipeline(AbstractPipeline[UserSyncParams]):
    name = "user_sync"              # unique identifier, used in URLs and metrics
    description = "Copy users from Elasticsearch to Kafka"
    rate_limit = 600                # jobs per minute (optional; unset = unlimited)

    def define_source(self, runtime_params: UserSyncParams):
        return elastic_source(
            url="https://elastic:9200",
            index=f"users-{runtime_params.get('env')}",
            base_query={"query": {"match": {"type": "user"}}},
            auth=("reader", secret("ELASTIC_PASSWORD")),
        )

    def define_transformations(self, records: Records, runtime_params: UserSyncParams) -> Transformations:
        if runtime_params.get("uppercase"):
            return [clean_names, uppercase]
        return [clean_names]

    def define_destination(self, records: Records, runtime_params: UserSyncParams):
        return kafka_destination(bootstrap_servers="kafka:9092", topic="users")
```

`define_parameters()` is derived from `UserSyncParams`: validation, defaults, the API route and
the CLI prompts all follow from that one declaration. See
[Pipeline Parameters](./pipeline-parameters.md).

### A pipeline you can run right now

The same shape with an in-memory source and the console, run through the test harness. It needs
no services and no network:

```python
# example: runs as-is
from typing import Literal

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    Param,
    Records,
    RuntimeParams,
    console_destination,
    mock_source,
    transformation,
)
from reflowfy.testing import run_pipeline


class OrdersParams(RuntimeParams, total=False):
    region: Required[Literal["eu", "us"]]  # required, fixed choices
    min_amount: Annotated[NotRequired[int], Param("Smallest order to keep", default=0)]


@transformation("doc_keep_large")
def keep_large(records: Records, runtime_params: OrdersParams) -> Records:
    floor = runtime_params.get("min_amount", 0)
    return [r for r in records if r["data"]["amount"] >= floor]


class OrdersPipeline(AbstractPipeline[OrdersParams]):
    name = "doc_orders"

    def define_source(self, runtime_params: OrdersParams):
        return mock_source(data=[{"id": 1, "amount": 5}, {"id": 2, "amount": 50}])

    def define_transformations(self, records, runtime_params: OrdersParams):
        return [keep_large]

    def define_destination(self, records, runtime_params: OrdersParams):
        return console_destination()


result = run_pipeline("doc_orders", params={"region": "eu", "min_amount": 10})
assert [r["data"]["id"] for r in result.sent] == [2]
```

## Hooks

| Hook | Required | Runs on | Purpose |
|---|---|---|---|
| `define_source(params)` | this or `define_jobs` | manager | Return a source. Its `split()` decides the jobs. |
| `define_jobs(params)` | this or `define_source` | manager | Build the jobs yourself (see below). |
| `define_transformations(records, params)` | yes | worker | The ordered steps for this job (`[]` for none). |
| `define_destination(records, params)` | yes | worker | One destination, a list of them, `fan_out(...)`, a per-record destination, or a `PushPipeline` class. |
| `define_parameters()` | no | manager | Derived from the params type. Override only to build parameters by hand. |
| `define_rate_limit(params)` | no | manager | Rate for this run, in jobs per minute. `None` falls back to `rate_limit`. |
| `should_apply_transformation(step, params, records)` | no | worker | Return `False` to skip a step for this job. |
| `on_execution_complete(summary, params)` | no | manager | Called once when the execution completes. |
| `on_execution_failed(summary, params)` | no | manager | Called once when the execution fails. |
| `on_execution_cancelled(summary, params)` | no | manager | Called once when the execution is cancelled. |

`define_transformations` and `define_destination` run once per job, on the worker, with that
job's fetched records. `define_transformations` is asked again after each step, so a step that
writes a key into `runtime_params` can make a later step appear. The list may only grow: a step
that already ran must keep its position and name.

### Async hooks

Only `define_transformations`, `define_destination` and `should_apply_transformation` may be
`async def`; they are awaited on the worker's event loop (a regular `def` runs in a thread). Every
other hook is called synchronously, and defining it as `async def` raises `TypeError` when the
class is defined:

```python
class EnrichPipeline(AbstractPipeline[RuntimeParams]):
    name = "enrich"

    async def define_destination(self, records, runtime_params):
        topic = await lookup_topic(runtime_params.get("pipeline_name"))
        return kafka_destination(bootstrap_servers="kafka:9092", topic=topic)
```

Steps, `should_apply_transformation`, `on_error` and per-record steps are covered in
[Transformations](../transformations.md) and
[Per-record and async transformations](../per-record-and-async.md). Lifecycle hooks are covered
in [Chaining pipelines](../../operations/chaining.md).

## Building the jobs yourself: `define_jobs`

By default the source's `split()` decides the jobs. Override `define_jobs` instead of
`define_source` to own the splitting. Return (or `yield`) one element per job:

- a list of records: that job's records, carried in the job message;
- a source: split as usual;
- `job(records, **params)`: a job with params of its own, merged into that job's
  `runtime_params` only.

```python
from typing import List

from typing_extensions import Annotated, Required

from reflowfy import AbstractPipeline, Param, RuntimeParams, chunk, console_destination, job


class TenantParams(RuntimeParams, total=False):
    tenants: Required[List[str]]
    tenant: Annotated[str, Param(internal=True)]   # set per job by job(..., tenant=...)


class PerTenantPipeline(AbstractPipeline[TenantParams]):
    name = "per_tenant"

    def define_jobs(self, runtime_params: TenantParams):
        for tenant in runtime_params.get("tenants", []):
            rows = load_rows(tenant)                 # your own code
            for batch in chunk(rows, size=500):      # 500 records per job
                yield job(batch, tenant=tenant)

    def define_transformations(self, records, runtime_params: TenantParams):
        return []

    def define_destination(self, records, runtime_params: TenantParams):
        print("tenant", runtime_params.get("tenant"))
        return console_destination()
```

`chunk(records, size=N)` splits a list into lists of at most `N`. A generator is consumed lazily,
so a `define_jobs` that `yield`s can plan millions of jobs in constant memory. Records returned
from `define_jobs` travel inside the job message; for large payloads, yield sources that fetch on
the worker instead. Declare the keys you attach with `job(...)` in the params type too, marked
`Param(internal=True)` if callers should not set them (see
[Pipeline Parameters](./pipeline-parameters.md#keys-your-code-writes)).

## Class attributes

| Attribute | Default | Meaning |
|---|---|---|
| `name` | required | Unique id: letters, digits, `_` and `-`. Used in URLs, metrics and chaining. |
| `description` | `""` | Shown in Swagger. |
| `rate_limit` | `None` (unlimited) | Jobs per minute. |
| `config` | `{}` | Free-form configuration for your own code. |
| `schedules` | `[]` | `[ScheduledRun(name, cron, params)]`. See [Scheduling](../../operations/scheduling.md). |
| `enable_duplicate_records` | `True` | `False` sends each record at most once per destination. See [Deduplication](../../operations/deduplication.md). |
| `dedup_key` | `None` | What identifies a record for deduplication. |
| `job_retry` | `None` | A `JobRetryConfig` to retry failed jobs. See [Retries](../../operations/retries.md). |
| `record_type` | `None` | A `TypedRecord[...]` checked right after fetch. See [Typed Records](./typed-records.md). |
| `on_invalid_record` | `"fail"` | `"skip"` drops records that do not match `record_type`. |
| `validate_steps` | `False` | Check each step's output against its return annotation. |

## Auto-registration

There is no registry to call. Any subclass with a `name` is instantiated and registered when its
module is imported. Every service (API, manager, worker) and the CLI import every module under
your `pipelines/` directory (the `PIPELINE_MODULE` setting), plus the sibling `sources/`,
`destinations/` and `transformations/` directories, including subfolders.

If `__init__` raises (for example a missing configuration value), the pipeline is **not
registered**. The error is logged as
`Pipeline '<name>' failed to register and will not be available`, and every other pipeline keeps
working. If a pipeline is missing from Swagger or
`GET /pipelines`, look for that log line.

One instance of each pipeline serves every execution, including executions running at the same
time. Do not store anything per run on `self`; pass it through `runtime_params` or `job(...)`.
Do not call the registry yourself either (`pipeline_registry.register`): importing the module is
all it takes.

### Folders become routes

A pipeline's run route follows its folder under `pipelines/`:

| File | Run route | Swagger tag |
|---|---|---|
| `pipelines/user_sync.py` | `POST /pipelines/user_sync/run` | `pipelines` |
| `pipelines/team_a/orders.py` | `POST /pipelines/team_a/orders/run` | `team_a` |

The folder is only for URLs and grouping: pipeline names must still be unique across the whole
project. `GET /pipelines` lists each pipeline with its `folder` and `run_path`.

## Rate limiting

`rate_limit` caps how many jobs per **minute** the manager dispatches for one execution. Each
execution has its own budget, so two runs of the same pipeline do not share it. Make it dynamic
with `define_rate_limit`:

```python
def define_rate_limit(self, runtime_params):
    return 300 if runtime_params.get("env") == "prod" else None   # None = use rate_limit
```

The rate is chosen in this order: the `rate_limit` given on the run request, then
`define_rate_limit`, then the `rate_limit` attribute. With none of them set, the execution is
**unlimited**: there is no global default. See [Executions](../../operations/executions.md).

## Loading query files

`self.load_query("orders.sql")` reads a template from the project's `queries/` directory (searched
recursively; a `.json` file is parsed to a dict). `self.load_query_text(name)` returns the raw
text. The module-level `load_query` from `reflowfy` does the same in a plain function.

## Other helpers

- `get_logger(__name__)` from `reflowfy` gives a logger whose lines carry the job's
  `execution_id`, `job_id` and `pipeline_name` inside a job. Never log record contents or
  credentials. See [Observability](../../operations/observability.md).
- `validate_parameters(params)` (returns a list of error messages, empty when valid),
  `apply_defaults(params)` and `get_all_parameters()` are what the services use to check a run's
  parameters. You rarely call them yourself.

## See also

- [PushPipeline](./push-pipeline.md): pipelines whose records are pushed in
- [Pipeline Parameters](./pipeline-parameters.md): typed `runtime_params`
- [Typed Records](./typed-records.md): validating records at runtime
- [Execution Modes](../execution-modes.md): local vs distributed
