# Destinations

`define_destination(records, runtime_params)` runs once per job and returns where the records go.

## What it can return

| Return value | Meaning |
| --- | --- |
| One destination | All records go there. |
| A list, or `fan_out(d1, d2, optional=[d2])` | Every record goes to each. An optional one may fail without failing the job. |
| A `@destination(per_record=True)` class (bare or called with options) | Each record chooses its own destination. |
| A `PushPipeline` class | The records start a run of that pipeline (see chaining). |
| A list mixing routers and fixed destinations | Each record goes where the router chooses and to the others. |

## Built-in destinations

| Factory | Key arguments | Notes |
| --- | --- | --- |
| `kafka_destination` | `bootstrap_servers`, `topic`, `compression_type`, `retry_config`, `security_protocol`, `sasl_mechanism`, `sasl_username`, `sasl_password`, `value_field`, `key`, `headers`, `lag_health_check_enabled`, `consumer_group_id`, `lag_threshold` | A job's messages go as one batch, all acks awaited together. |
| `api_destination` | `url`, `method`, `headers`, `auth_type`, `auth_token`, `timeout`, `params`, `body`, `retry_config`, `dedup_identity`, `per_record`, `params_field`, `body_field` | Default: one request per job with `body` verbatim. `per_record=True`: one request per record. |
| `console_destination` | `pretty_print`, `max_records_display` | Prints records. For development. |
| `pipeline_destination` | `name`, `params`, `rate_limit` | Records become the pushed input of another `PushPipeline`. |

`kafka_destination` does not read `KAFKA_SASL_*` or `KAFKA_SECURITY_PROTOCOL` from the environment (only the framework's own job topic does). A secured cluster needs `security_protocol=`, `sasl_mechanism=`, `sasl_username=`, `sasl_password=` passed in, read with `os.environ` in your destination function.

`body_field` and `params_field` name a top-level key of the record (`"data"` on a wrapped record); a dotted path like `"data.payload"` is not followed and the whole record is sent. Lift the value to the top level in a step first. Templates in `url`, `params` and `headers` do follow dotted paths (`{data.id}`).

`api_destination` sends one `HEAD` to each host before its first request: a stub server needs `do_HEAD`. `auth_type` is `"bearer"`, `"apikey"` or `"basic"`; for credentials read the environment in the function that builds the destination (`os.environ`), a missing variable fails the job. `identity_config()` still contains the body and token: dedup uses `dedup_identity` once you set it, and then the URL drops out of the identity, so name the target inside it (`dedup_identity={"target": "crm", "endpoint": "customers"}`).

An optional `fan_out` member that fails shows up in the job's logs and `stats`, not in `run_pipeline`'s `ok`.

## Per-record templates

`{field}` and `{data.region}` (dotted paths into nested dicts) are filled from each record, the same way in Kafka `key` and `headers` and in the API `url`, `params` and `headers`. Nothing is evaluated. A missing field raises `TemplateError` (not retried). Every record's templates are built before the first send, so a bad record writes nothing.

```python
from reflowfy import api_destination, kafka_destination

kafka_destination(
    bootstrap_servers="kafka:9092",
    topic="orders",
    value_field="data",  # send record["data"] as the message value
    key="{data.customer_id}",  # one customer stays on one partition, in order
    headers={"tenant": "{data.tenant}"},  # or a function: record -> {name: str | bytes | None}
)

api_destination(
    url="https://api.example.com/users/{data.user_id}",
    method="PUT",
    per_record=True,
    body_field="data",  # send only record["data"]
    params={"version": "{data.version}"},
    params_field="query",  # record["query"] is merged over params
)
```

## API destination behavior

- 4xx other than 408, 425, 429 raises `PermanentDestinationError` and is not retried. 5xx, 408, 425, 429 and connection errors are retried; a `Retry-After` header replaces the backoff.
- Errors carry the status and size, never the response body.
- A retry re-sends the whole job, so the endpoint should be idempotent.
- With dedup on and records inside the body, pass `dedup_identity={...}` naming the real target.

## A destination per record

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


@destination("dest_ref_by_region", per_record=True, on_error="skip")
def by_region(record, runtime_params):
    if record["data"]["region"] not in ("eu", "us"):
        raise SkipRecord("unknown region")
    return console_destination(max_records_display=1)


class RoutedPipeline(AbstractPipeline[RuntimeParams]):
    name = "dest_ref_routed"

    def define_source(self, runtime_params):
        return mock_source(data=[{"region": "eu"}, {"region": "xx"}])

    def define_transformations(self, records, runtime_params):
        return []

    def define_destination(self, records, runtime_params):
        audit = console_destination()
        return fan_out(by_region, audit, optional=[audit])  # optional= names the same instance


result = run_pipeline("dest_ref_routed")
assert result.ok
assert [r["data"]["region"] for r in result.sent] == ["eu"]  # "xx" was skipped by the router
```

Rules of the router:

- `@destination(name=None, per_record=True, on_error="fail"|"skip", concurrency=None, timeout=None)` turns `(record, runtime_params, **options) -> destination` (sync or async) into a router. `per_record=True` is required.
- Records whose destinations share class, config and retry settings share one connection: 200 records over 3 topics open 3 producers.
- Put per-record values in templates when only a field differs. A warning (`destination_per_record`) fires when 10 or more records each build their own destination.
- `SkipRecord` skips with a reason. `on_error="skip"` skips any other exception by type. `"fail"` raises `RecordDestinationError` naming the record position.
- In `fan_out(router, other)` a skip from any router drops the record from the whole fan-out.
- `optional=[...]` takes the very instances you passed to `fan_out`, and marks destinations whose failure is logged (`destination_optional_failed`) and counted but does not fail the job.
- Destinations are not re-resolved after dedup drops records, so an API destination that carries records in its body belongs in `per_record=True` mode.

## Connections

Producers and HTTP clients are pooled per worker, keyed by cluster, credentials and client settings; different credentials never share one. Idle connections close after 300 s. A failed connection is evicted and the retry builds a new one.

## Own destination

Subclass `BaseDestination`: implement `send(records, metadata)`; optional `health_check()`, `health_key()`, `identity_config()` (what makes two destinations the same for dedup), `close()`. Retries come from `retry_config`. `reflowfy new destination <name>` scaffolds a reusable factory.

```python
from typing import Any, Dict, List, Optional

from reflowfy import BaseDestination


class FileDestination(BaseDestination):
    def __init__(self, path: str):
        super().__init__({"path": path})  # JSON-serializable config: it is the dedup identity

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        with open(self.config["path"], "a") as handle:
            for record in records:
                handle.write(f"{record}\n")

    async def health_check(self) -> bool:
        return True
```

Raise `DestinationError` for a retryable failure and `PermanentDestinationError` for one that must not be retried.

## Do not

- Pass `concurrency=` to `kafka_destination` (removed). It sends a job as one batch.
- Build a new destination per record to vary one field. Use a template.
