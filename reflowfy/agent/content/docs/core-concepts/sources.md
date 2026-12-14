# Sources

> Online: https://reflowfy.dev/core-concepts/sources

A source defines **where a pipeline's data comes from**. It has two jobs: cut the run into independent jobs (planning), and read the records of one job (fetching). A pipeline returns its source from `define_source()`.

## Built-in sources

All factories are importable from `reflowfy`:

| Factory | Reads from | How a run is cut into jobs | Page |
|---|---|---|---|
| `elastic_source` | Elasticsearch | One job by default; `docs_per_job=N` plans `ceil(count / N)` jobs | [Elasticsearch](../sources/elasticsearch.md) |
| `sql_source` | Any SQLAlchemy database | One job by default; `id_column` cuts id ranges of `batch_size` | [SQL](../sources/sql.md) |
| `id_based_api_source` | A REST API, by id | Per-id mode: `batch_size` ids per job. Batch mode: one job | [HTTP API](../sources/api.md) |
| `s3_source` | AWS S3 or an S3-compatible store (needs `boto3`) | One job per listing page of `page_size` objects | [S3](../sources/s3.md) |
| `mock_source` | An in-memory list | `batch_size` records per job (default 10) | below |

Anything else (a paginated REST API, a message queue, a file format) is a [custom source](../sources/custom-sources.md): a small `BaseSource` subclass in your project.

There is no built-in source that pages through a REST API (`page=1..N`); write a custom source whose `split()` yields one source per page.

## Planning on the manager, fetching on the worker

A source is used in two places:

1. **On the manager**, `define_source()` is called once per run and the source's `split()` yields one *narrowed* source per job: an id range, an Elasticsearch window, a page of S3 keys. Planning reads only metadata (a count, `MIN`/`MAX`, a key listing), never the records.
2. **On a worker**, each job's narrowed source is rebuilt from its configuration and `fetch()` reads just that slice.

```mermaid
sequenceDiagram
    participant M as ReflowManager
    participant K as Kafka (reflow.jobs)
    participant W as Worker
    participant S as Data store
    M->>M: define_source(params)
    M->>S: split(): count / min-max / list keys
    M->>K: one message per job: {type, config} of the narrowed source
    K->>W: job message
    W->>W: rebuild the source from its config
    W->>S: fetch(): read this job's slice only
    W->>W: transformations, then destination
```

What travels in a job message is the source's type and configuration, never the records. So a job message stays small however much data a job reads, and the configuration must be JSON (see [Custom sources](../sources/custom-sources.md#the-config-round-trip)). In local mode (`EXECUTION_MODE=local`) the same two steps run inside the manager process.

Credentials in a source's configuration travel in every job message too, unless you pass them with `secret("ENV_NAME")`. See [Secrets and API auth](./secrets-and-auth.md).

## Parameters in a source

`define_source()` receives the run's parameters, so the simplest way to use one is plain Python:

```python
from typing_extensions import Annotated, NotRequired

from reflowfy import AbstractPipeline, Param, RuntimeParams, console_destination, elastic_source


class LogsParams(RuntimeParams, total=False):
    env: Annotated[NotRequired[str], Param("environment to read", default="prod")]


class LogsPipeline(AbstractPipeline[LogsParams]):
    name = "logs"

    def define_source(self, runtime_params: LogsParams):
        env = runtime_params.get("env", "prod")
        return elastic_source(
            url="http://elasticsearch:9200",
            index=f"logs-{env}",
            base_query={"query": {"term": {"env": env}}},
        )

    def define_transformations(self, records, runtime_params):
        return []

    def define_destination(self, records, runtime_params):
        return console_destination()
```

Source configurations also accept Jinja2 templates (`{{ env }}`), filled from the runtime parameters when the source plans and fetches. A template in an Elasticsearch, S3 or API configuration renders to a **string**. In `sql_source`, a template value is a **bound parameter**, never text spliced into the SQL; see [SQL](../sources/sql.md#query-templates-values-are-bound).

Long queries can live in files under the project's `queries/` folder: `self.load_query("orders.sql")` inside a pipeline (a `.json` file is parsed to a dict), or `from reflowfy import load_query` elsewhere.

## Reusable sources

A reusable source is a plain function that returns a configured source. Put it in `src/sources/` and import it from any pipeline (`reflowfy new source <name>` scaffolds one):

```python
# src/sources/prod_elastic.py
import os
from typing import Any, Dict

from reflowfy import BaseSource, elastic_source, secret


def prod_elastic(index: str, base_query: Dict[str, Any], **overrides: Any) -> BaseSource:
    return elastic_source(
        url=os.getenv("ELASTIC_URL", "http://elasticsearch:9200"),
        index=index,
        base_query=base_query,
        auth=("reader", secret("ELASTIC_PASSWORD")),
        **overrides,
    )
```

```python
# src/pipelines/orders.py
from reflowfy import AbstractPipeline, RuntimeParams
from sources.prod_elastic import prod_elastic


class OrdersPipeline(AbstractPipeline[RuntimeParams]):
    name = "orders"

    def define_source(self, runtime_params):
        return prod_elastic("orders-*", {"query": {"term": {"status": "pending"}}}, docs_per_job=5000)
```

:::note
The `@source("name")` decorator was removed. A plain function does the same job.
:::

## Retrying a failed fetch

Every factory takes `retry=RetryConfig(...)`, and any source (custom ones included) has `.with_retry(...)`. Only the fetch on the worker is retried, inside the job; planning is not.

```python
from reflowfy import RetryConfig, secret, sql_source

source = sql_source(
    connection_url=secret("ORDERS_DB_URL"),
    query="SELECT * FROM orders",
    retry=RetryConfig(max_attempts=4, min_wait_seconds=2),
)

# the same on any source, a custom one included:
source = MySource(...).with_retry(RetryConfig(max_attempts=3))
```

By default a source retries connection errors, timeouts and the `SourceError` the built-in sources raise when they cannot read. See [Retries](../operations/retries.md) for the wait schedule, `retry_on` / `never_retry`, and how this relates to whole-job retries.

## Record shape

Built-in sources return each item wrapped as `{"data": item}`: an Elasticsearch hit's `_source`, a SQL row as a dict, one API response, one S3 object (or one item of a JSON list, one CSV row). Transformations and destinations such as `kafka_destination(value_field="data")` expect that shape. A custom source should wrap its items the same way.

## Owning the cut: `define_jobs`

By default a run's jobs are whatever the source's `split()` yields. To decide the jobs yourself, override `define_jobs` instead of `define_source`. Each element you return or `yield` is one job: a list of records, a source, or `job(records, **params)` to give that job parameters of its own.

```python
# example: runs as-is
from reflowfy import AbstractPipeline, RuntimeParams, chunk, console_destination, job
from reflowfy.testing import run_pipeline


class ShardedPipeline(AbstractPipeline[RuntimeParams]):
    name = "doc_sharded"

    def define_jobs(self, runtime_params: RuntimeParams):
        for tenant in ("a", "b"):
            yield job([{"data": {"n": 1}}], tenant=tenant)  # runtime_params["tenant"] in that job only
        yield from chunk([{"data": {"n": i}} for i in range(10)], size=5)  # two jobs of 5

    def define_transformations(self, records, runtime_params):
        return []

    def define_destination(self, records, runtime_params):
        return console_destination()


result = run_pipeline("doc_sharded")  # the pipeline's own plan: four jobs
assert len(result.jobs) == 4
assert len(result.sent) == 12
```

`define_jobs` runs on the manager, so keep it cheap, and `yield` rather than build a list when there are many jobs. Records returned here travel inside the job message: keep a job under about 1 MB, and return a source that re-fetches for anything bigger. They are also used as they are, not wrapped: write `{"data": ...}` yourself if your steps read `record["data"]`, as above.

## Mock source

`mock_source(data, batch_size=10)` serves an in-memory list, split into jobs of `batch_size` records. Each item is wrapped as `{"data": item}`. Use it for demos and tests:

```python
from reflowfy import mock_source

source = mock_source([{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}], batch_size=1)
```

For pipelines whose records are sent in the `/run` request rather than read from a store, use a [PushPipeline](./pipelines/push-pipeline.md).

## Checking a source without its service

`elastic_source` and `s3_source` need their service to read, and often to plan (Elasticsearch counts the documents for `docs_per_job`, S3 lists the keys). Without the service you can still check that the source builds, that its configuration is JSON and that a `secret()` is serialized as a reference (see [Secrets and API auth](./secrets-and-auth.md#testing-a-secret)). Beyond that:

- `reflowfy test` fails cleanly with the connection error.
- In pytest, `reflowfy.testing.run_pipeline` raises `UnmockedCallError` naming the first call the source made, for example `POST http://es:9200/orders/_count`. Answer it with `mock_http`, or replace the source with `records=`.
- `docs_per_job` planning and `window_mode="range"` reads need a real or stub cluster. An S3 stub that answers `ListObjectsV2` with XML makes `s3_source` fully testable.

Say which of these you could not run.

## Health checks

Every source implements `health_check()`, which reports whether the store is reachable (Elasticsearch cluster health green or yellow, `SELECT 1`, `HEAD` on the S3 bucket, `HEAD /` on the API's base URL). A check that fails with an error logs `health_check_failed` with the error type and returns `False`. A run does not call source health checks before it starts (destination health checks, by contrast, run before every send); call `health_check()` yourself, for example in a test or a readiness script. `id_based_api_source(health_check_enabled=False)` turns its check off.
