# Per-record Destinations and Fan-out

> Online: https://reflowfy.dev/destinations/per-record-destinations

`define_destination` runs once per job and normally returns one destination for all of the job's
records. This page covers the two ways to go beyond that:

- **Several destinations:** return a list, or `fan_out(...)`, and every record goes to each.
- **A destination per record:** decorate a function with `@destination(per_record=True)` and each
  record chooses where it goes (a different topic, cluster, credentials or host).

Both can be combined.

## Several destinations: a list or `fan_out`

```python
from reflowfy import api_destination, fan_out, kafka_destination


def define_destination(self, records, runtime_params):
    archive = kafka_destination(bootstrap_servers="kafka:9092", topic="orders-archive")
    audit = api_destination(url="https://audit.example.com/events", per_record=True)

    # Every record to both; the job fails if either fails:
    # return [archive, audit]

    # Every record to both; a failing audit is logged and counted, the job completes:
    return fan_out(archive, audit, optional=[audit])
```

- A list is the same as `fan_out(*list)` with nothing optional.
- `optional=[...]` takes the **same instances** you passed to `fan_out`.
- Each destination is sent to, and retried, on its own: one that fails does not re-send the records
  already written to the others.
- A **required** destination that fails (after its own retries) or is unhealthy fails the job. An
  **optional** one is logged (`destination_optional_failed` / `destination_optional_unhealthy`),
  counted in the job's stats as `destinations_failed_optional`, and the job still completes.
- A `fan_out` inside a `fan_out` is not allowed.

:::note
Destinations in a list or `fan_out` are not rebuilt after [content deduplication](../operations/deduplication.md)
drops records. An `api_destination` whose `body` carries the records should therefore use
`per_record=True` there.
:::

## A destination per record: `@destination(per_record=True)`

Decorate a function `(record, runtime_params, **options)` that returns the destination for that
record. The decorated name becomes a destination class; return it from `define_destination`, bare
or called with its options:

```python
import os

from reflowfy import (
    AbstractPipeline,
    RuntimeParams,
    SkipRecord,
    destination,
    kafka_destination,
)

CLUSTERS = {
    "eu": "kafka-eu.example.com:9092",
    "us": "kafka-us.example.com:9092",
}


@destination(per_record=True, on_error="fail")
def by_region(record, runtime_params, *, env):
    region = record["data"]["region"]
    if region not in CLUSTERS:
        raise SkipRecord("unknown region")
    return kafka_destination(
        bootstrap_servers=CLUSTERS[region],
        topic=f"{env}-orders-{region}",
        key="{data.customer_id}",
    )


class OrdersParams(RuntimeParams, total=False):
    env: str


class RoutedOrders(AbstractPipeline[OrdersParams]):
    name = "routed_orders"

    # define_source / define_transformations omitted

    def define_destination(self, records, runtime_params):
        return by_region(env=runtime_params.get("env", "prod"))
```

### Options

| Keyword | Default | Description |
|---|---|---|
| `name` | the function's name | First positional argument. Reported as the step that routed and skipped records |
| `per_record` | — | Must be `True`. `@destination` without it raises `TypeError` |
| `on_error` | `"fail"` | `"fail"`: an exception from the function fails the job. `"skip"`: that record is skipped |
| `concurrency` | `TRANSFORM_CONCURRENCY` (16) | The job's request budget and destinations sent to at once; for an `async def`, also records routed at once |
| `timeout` | `None` | `async def` only: seconds allowed per call. A timeout counts as the function raising |

- Parameters after `(record, runtime_params)` are **options**, passed when you build the
  destination (`by_region(env="prod")`). They are checked against the function's signature when
  it is built, so an unknown or missing option raises `TypeError` in `define_destination`, not
  on every record. A function with no options can be returned bare (`return by_region`).
- The function may be `async def` (for example to look up a route in a service). A plain `def`
  runs its records one after another in a thread; `timeout` with a plain `def` raises
  `TypeError` at decoration, since a running sync function cannot be interrupted.
- The function returns a destination, a non-empty list of destinations, or a `fan_out(...)` of
  them (a per-record multicast). Returning anything else, `None` included, fails the job whatever
  `on_error` says; filter records in a [transformation](../core-concepts/transformations.md)
  instead.
- For anything the decorator does not cover, subclass `RecordDestination` (exported from
  `reflowfy`) and override `destination_for_record`.

### Routing is a step

Every record is routed **before anything is sent**, right after `define_destination`, so a record
that fails the job fails it with nothing written. The routing shows up like a transformation step,
named after the destination, with its time and skipped records, in the worker's logs and in
`reflowfy test`. The worker logs `records_routed`
(`by_region routed 200 records to 3 destinations`), and a warning when every record of a job was skipped.

### Grouping and shared connections

Destinations with the same class, config and retry settings are **one group**: 200 records over 3
topics send three batches, not 200. Kafka destinations on one cluster with the same credentials
share one producer whatever their topic, and API destinations share one client per host and client
settings. Groups are sent concurrently, each with its own retries, and health-checked once per
cluster or host.

### One request budget

`concurrency` is one budget for the whole job: per-record `api_destination` requests across **all**
groups together, not per group. `concurrency=1` sends one request, or one group, at a time.

### Failures and skips

| In the function | `on_error="fail"` (default) | `on_error="skip"` |
|---|---|---|
| `raise SkipRecord("why")` | Record skipped, reason `why` | Record skipped, reason `why` |
| Any other exception, or a timeout | Job fails with `RecordDestinationError`, naming the destination, the record's position and the exception type | Record skipped, reason = the exception's type name (e.g. `TimeoutError`) |
| `raise SkipJob("why")` | Whole job dropped | Whole job dropped |
| Returns something that is not a destination | Job fails | Job fails |

Skipped records use the same path as transformation skips: `records_skipped` and
`record_skip_reasons` in the job's stats, `reflowfy_records_skipped_total` with the destination's
name as the `transformation` label, and a `... skipped N records` log line. Reasons are counted,
so keep them short fixed phrases; put per-record values in `SkipRecord("why", extra={...})`
instead. See [Skipping records and jobs](../core-concepts/skipping.md).

### Do not build a destination per record

If only one value differs between records, such as an ID in the URL or a key, use a
[template](../core-concepts/destinations.md#per-record-templates) on one destination instead:

```python
# Not this: a new destination for every record
@destination(per_record=True)
def per_user(record, runtime_params):
    return api_destination(url=f"https://api.example.com/users/{record['data']['id']}", method="PUT")


# This: one destination, the URL filled (and URL-encoded) per record
def define_destination(self, records, runtime_params):
    return api_destination(
        url="https://api.example.com/users/{data.id}",
        method="PUT",
        per_record=True,
    )
```

A template does not cover everything. A Kafka `topic`, a cluster or credentials are not templatable, so choosing **which topic** per record is exactly what a router is for. Records that choose the same topic share one destination, and one producer per cluster:

```python
TOPICS = {"eu": "invoices.eu", "us": "invoices.us"}


@destination(per_record=True)
def by_region(record, runtime_params):
    topic = TOPICS.get(record["data"].get("region"))
    if topic is None:
        raise SkipRecord("unknown region")
    return kafka_destination(bootstrap_servers=BROKERS, topic=topic, key="{data.id}")
```

When a job of 10 or more records builds one destination per record, the worker logs a
`destination_per_record` warning (once per destination per process) pointing at templates.

## A per-record destination inside a list or `fan_out`

A `@destination(per_record=True)` can sit in a list or `fan_out` beside fixed destinations, bare or
called. Each record goes where the router chooses **and** to the others, so a router shared across
pipelines stays generic and the pipeline that needs more adds it beside it:

```python
from reflowfy import console_destination, fan_out


def define_destination(self, records, runtime_params):
    audit = console_destination()
    return fan_out(by_region(env="prod"), audit, optional=[audit])
```

- A record that a router skips is skipped by the **whole** fan-out, with the reason
  `"<router name>: <reason>"`. Later routers are only asked about the records still live.
- `optional=[router]` (the instance, or the bare class when you passed it bare) makes everything
  that router chooses optional.
- With several routers, the job's `concurrency` is the lowest of theirs.
- A per-record function cannot return a list or `fan_out` that itself contains a router.

A runnable version, with the console standing in for the real destinations:

```python
# example: runs as-is
from reflowfy import (
    AbstractPipeline,
    RuntimeParams,
    SkipRecord,
    console_destination,
    destination,
    fan_out,
    mock_source,
)
from reflowfy.testing import run_pipeline


@destination("doc_route_by_region", per_record=True, on_error="skip")
def route_by_region(record, runtime_params):
    if record["data"]["region"] not in ("eu", "us"):
        raise SkipRecord("unknown region")
    return console_destination(max_records_display=1)


class RoutedPipeline(AbstractPipeline[RuntimeParams]):
    name = "doc_routed"

    def define_source(self, runtime_params):
        return mock_source(data=[{"region": "eu"}, {"region": "xx"}])

    def define_transformations(self, records, runtime_params):
        return []

    def define_destination(self, records, runtime_params):
        audit = console_destination()
        return fan_out(route_by_region, audit, optional=[audit])  # the same instance twice


result = run_pipeline("doc_routed")
assert result.ok
assert [r["data"]["region"] for r in result.sent] == ["eu"]  # "xx" was skipped by the router
assert result.skip_reasons == {"doc_route_by_region: unknown region": 1}

# What the router chose for a record: ask it directly.
chosen = route_by_region().destination_for_record({"data": {"region": "us"}}, {})
assert chosen.config["max_records_display"] == 1
```

`run_pipeline` sends to a capture, so `result.sent` shows which records survived routing, not
where they went: ask the router (`destination_for_record`) to test the choice. For an
`async def` router, `destination_for_record` returns a coroutine; `asyncio.run(...)` it first.

## Job stats

For a job sent through a list, `fan_out` or `@destination(per_record=True)`, the job's `stats` also
hold:

| Field | Meaning |
|---|---|
| `destinations` | Distinct destinations (groups) the job's records went to |
| `destinations_failed_optional` | Optional destinations that failed in this job |

See [Observability](../operations/observability.md).

## Deduplication

With `enable_duplicate_records = False`, each record is hashed against **each** destination it
goes to: a record sent to two topics is two writes, and a record already written to one of them is
still written to the other. See [Deduplication](../operations/deduplication.md).

## Sending to another pipeline

`pipeline_destination("name", params=..., rate_limit=...)` hands the records it receives to a run
of another `PushPipeline`, started once the job succeeds. Returning a bare `PushPipeline` class
does the same with no params. It works anywhere a destination does: alone, in a list or
`fan_out`, or returned per record by a `@destination(per_record=True)` function (records routed to
the same pipeline and params become one run):

```python
from reflowfy import pipeline_destination


def define_destination(self, records, runtime_params):
    return [by_region(env="prod"), pipeline_destination("enrich_orders")]
```

See [Chaining pipelines](../operations/chaining.md).
