# Console Destination

> Online: https://reflowfy.dev/destinations/console

`console_destination` prints records to stdout. It is meant for **local development and
debugging**: no external system is needed, and it is always healthy.

## Import

```python
from reflowfy import console_destination
```

## Configuration

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pretty_print` | `bool` | `True` | Pretty-print each record as indented JSON |
| `max_records_display` | `int` | `10` | Records printed per job; the rest are counted |
| `retry_config` | `RetryConfig` | 3 attempts | Retry policy (printing does not normally fail) |

## Example

```python
from reflowfy import AbstractPipeline, RuntimeParams, console_destination, mock_source


class DebugPipeline(AbstractPipeline[RuntimeParams]):
    name = "debug_pipeline"

    def define_source(self, runtime_params):
        return mock_source(data=[
            {"id": 1, "name": "Alice", "active": True},
            {"id": 2, "name": "Bob", "active": False},
        ])

    def define_transformations(self, records, runtime_params):
        return []

    def define_destination(self, records, runtime_params):
        return console_destination(pretty_print=True)
```

Each job prints a header, the job's metadata (its runtime parameters), up to
`max_records_display` records and a summary line. Records from built-in sources are wrapped as
`{"data": ...}`:

```
================================================================================
📤 CONSOLE DESTINATION - Sending 2 records
================================================================================

📋 Metadata:
{ ... the job's runtime parameters ... }

📦 Records (showing 2 of 2):

Record 1:
{
  "data": {
    "id": 1,
    "name": "Alice",
    "active": true
  }
}

Record 2:
...
================================================================================

✅ Successfully sent 2 records to console
```

## Compact output

```python
console_destination(pretty_print=False, max_records_display=5)
```

## As an extra destination

Because `define_destination` can return a list, the console destination is handy beside a real
one while developing:

```python
from reflowfy import console_destination, fan_out, kafka_destination


def define_destination(self, records, runtime_params):
    debug = console_destination(max_records_display=3)
    return fan_out(
        kafka_destination(bootstrap_servers="kafka:9092", topic="orders"),
        debug,
        optional=[debug],
    )
```

See [Per-record destinations and fan-out](./per-record-destinations.md).

:::tip
To see what a pipeline would send without writing anywhere, `reflowfy test <pipeline> --dry-run`
prints the records instead of sending them, and `reflowfy.testing.run_pipeline` captures them in a test. See
[Testing pipelines](../testing/testing-pipelines.md).
:::
