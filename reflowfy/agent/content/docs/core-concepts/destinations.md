# Destinations

> Online: https://reflowfy.dev/core-concepts/destinations

A destination defines **where processed data goes**. After a job's transformations have run,
Reflowfy calls your pipeline's `define_destination(records, runtime_params)` once for that job
and sends the job's records to what it returns.

## What `define_destination` can return

| Return value | What happens |
|---|---|
| One destination | All of the job's records go there. |
| A list, or `fan_out(d1, d2, optional=[d2])` | Every record goes to each destination. An `optional` one may fail without failing the job. |
| A `@destination(per_record=True)` class, bare or called with options | Each record chooses its own destination. |
| A list mixing a per-record destination with fixed ones | Each record goes where the router chooses, and to the others too. |
| A `PushPipeline` class, or `pipeline_destination("name")` | The records become the pushed input of a run of that pipeline. See [Chaining pipelines](../operations/chaining.md). |

The return type is exported as `Destinations`, so you can annotate the hook without deep imports:

```python
from reflowfy import (
    AbstractPipeline,
    Destinations,
    Records,
    RuntimeParams,
    console_destination,
    kafka_destination,
)


class OrdersParams(RuntimeParams, total=False):
    topic: str


class OrdersPipeline(AbstractPipeline[OrdersParams]):
    name = "orders"

    # define_source / define_transformations omitted

    def define_destination(self, records: Records, runtime_params: OrdersParams) -> Destinations:
        return [
            kafka_destination(
                bootstrap_servers="kafka:9092",
                topic=runtime_params.get("topic", "orders"),
            ),
            console_destination(max_records_display=3),
        ]
```

`define_destination` may also be an `async def`.

Several destinations, per-record routing and `fan_out` are covered in detail in
[Per-record destinations and fan-out](../destinations/per-record-destinations.md).

## Built-in destinations

| Factory | Use case | Reference |
|---|---|---|
| `kafka_destination` | High-throughput event streaming; one message per record, sent as one batch | [Kafka](../destinations/kafka.md) |
| `api_destination` | Webhooks and REST endpoints; one request per job, or one per record | [HTTP API](../destinations/api.md) |
| `console_destination` | Local development and debugging | [Console](../destinations/console.md) |
| `pipeline_destination` | Hand the records to another `PushPipeline` | [Chaining pipelines](../operations/chaining.md) |

All of them are importable from `reflowfy`.

## Reusing a destination configuration

A reusable destination is just a plain function that returns a configured destination. No
decorator is needed (the old `@destination("name")` form was removed; `@destination` now only
exists with `per_record=True`).

```python
# destinations/prod_kafka.py
import os

from reflowfy import kafka_destination


def prod_kafka(topic: str = "processed-events", **overrides):
    return kafka_destination(
        bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        topic=topic,
        **overrides,
    )
```

```python
def define_destination(self, records, runtime_params):
    return prod_kafka(topic="orders")
```

`reflowfy new destination <name>` scaffolds such a function.

## Per-record templates

Kafka `key` and `headers`, and the API destination's `url`, `params` and `headers` (in
per-record mode), accept `{field}` placeholders filled from each record:

- `{field}` is `record["field"]`; `{data.region}` walks nested dicts. Records from the built-in
  sources have the shape `{"data": {...}}`, so most templates start with `data.`.
- Only `{` + a dotted name + `}` is a placeholder. Nothing is evaluated (it is not
  `str.format`), and other braces are kept as they are.
- A record missing a field raises `TemplateError` (a `ValueError`), which fails the job and is
  **not retried**. The error names the template and the record's position, never its values.
- Every record's templates are built **before the first send**, so one bad record means nothing
  is written.

Prefer a template over building a new destination per record just to vary one value.

## Retries

Every destination takes `retry_config=`, a `RetryConfig` (exported from `reflowfy`). The send is
retried inside the job, right away. The default is 3 attempts in total.

```python
from reflowfy import RetryConfig, kafka_destination

kafka_destination(
    bootstrap_servers="kafka:9092",
    topic="output",
    retry_config=RetryConfig(
        max_attempts=5,         # calls in all, the first included
        min_wait_seconds=1.0,
        max_wait_seconds=30.0,  # also caps a server's Retry-After
        multiplier=2.0,
    ),
)
```

| Field | Default | Description |
|---|---|---|
| `max_attempts` | `3` | Calls in all, the first included. `1` means no retry. |
| `min_wait_seconds` | `1.0` | Shortest wait between attempts. |
| `max_wait_seconds` | `60.0` | Longest wait; also caps an HTTP `Retry-After`. |
| `multiplier` | `2.0` | Wait before retry `n` is `multiplier * 2 ** (n - 1)`, kept between the bounds. |
| `retry_on` | `None` | Errors to retry. `None`: any `DestinationError` except `PermanentDestinationError`. |
| `never_retry` | `None` | Errors never retried, even if they match `retry_on`. |

When the attempts run out, the job fails, and the pipeline's `job_retry` (if any) may re-run the
whole job later. See [Retries](../operations/retries.md).

A send to a group of destinations (a list, `fan_out` or a per-record destination) retries each
destination on its own, so one that fails does not re-send what the others already wrote.

## Health checks

Before sending, the worker asks the destination whether it is healthy. If it is not, the job fails
with a `DestinationError` (so a pipeline with `job_retry` retries it later).

- **API destination:** one `HEAD` request to the host (falling back to `OPTIONS`); a status below
  500 counts as healthy. A failed probe is tried once more after one second. Turn it off with
  `health_check_enabled=False`.
- **Kafka destination:** connects a producer to the cluster. With
  `lag_health_check_enabled=True` it also measures a downstream consumer group's lag and reports
  unhealthy above `lag_threshold`. See the
  [Kafka reference](../destinations/kafka.md#consumer-lag-health-check).
- **Console destination:** always healthy.

On a worker, a healthy result is reused for 30 seconds for destinations that check the same thing
(the same host and client settings, or the same Kafka cluster), so jobs do not probe once each.

## Connection pool per worker

Kafka producers and HTTP clients are shared rather than opened per job:

- A worker keeps one pool for its whole life. Every job, execution and pipeline that writes to the
  **same Kafka cluster with the same credentials and producer settings** reuses one producer (the
  topic does not matter), and every one that calls the **same host with the same client settings**
  (headers, auth, timeout) reuses one HTTP client. Different credentials never share a connection.
- Connections unused for `DESTINATION_POOL_IDLE_SECONDS` (default `300`) are closed.
- A connection that fails (a Kafka send error, an HTTP transport error) is evicted, so the retry
  builds a fresh one.
- In local mode, the manager keeps one pool per execution; `reflowfy test` uses one per job.

Pool activity is logged as `pool_connection_created`, `pool_connection_evicted` (reason `idle` or
`error`) and `pool_closed`.

## Writing your own destination

Subclass `BaseDestination` and implement `send` and `health_check`, both `async`:

```python
from typing import Any, Dict, List, Optional

from reflowfy import BaseDestination, DestinationError


class FileDestination(BaseDestination):
    def __init__(self, path: str):
        # A JSON-serializable config: it is also the destination's dedup identity.
        super().__init__({"path": path})

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        try:
            with open(self.config["path"], "a") as handle:
                for record in records:
                    handle.write(f"{record}\n")
        except OSError as exc:
            raise DestinationError("file", f"write failed: {type(exc).__name__}", exc)

    async def health_check(self) -> bool:
        return True
```

- Raise `DestinationError` for a failure worth retrying and `PermanentDestinationError` for one
  that must not be retried. Retries come from `retry_config` (pass it as the second argument to
  `super().__init__`).
- Optional overrides: `close()` (release connections), `health_key()` (destinations with the same
  key share one health check), and `identity_config()` (the part of `config` that says where
  records go, used for [content deduplication](../operations/deduplication.md)).
- Keep credentials and per-record values out of error messages: messages end up in logs and job
  rows.
