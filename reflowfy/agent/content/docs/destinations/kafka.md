# Kafka Destination

> Online: https://reflowfy.dev/destinations/kafka

`kafka_destination` writes one Kafka message per record using an async `aiokafka` producer. A
job's messages are sent as **one batch**, and the job completes only after every message is
acknowledged. It supports SASL authentication, compression, per-record keys and headers, retries
and an opt-in consumer-lag health check.

## Import

```python
from reflowfy import kafka_destination
```

## Configuration

| Parameter | Type | Default | Description |
|---|---|---|---|
| `bootstrap_servers` | `str \| list` | required | Broker addresses; a comma-separated string is split |
| `topic` | `str` | required | Target topic |
| `compression_type` | `str` | `"gzip"` | Producer compression, e.g. `gzip`, `snappy`, `lz4` |
| `retry_config` | `RetryConfig` | 3 attempts | Retry policy for the send. See [Retries](#retries) |
| `security_protocol` | `str` | `None` | e.g. `"SASL_PLAINTEXT"`, `"SASL_SSL"` |
| `sasl_mechanism` | `str` | `None` | e.g. `"SCRAM-SHA-256"` |
| `sasl_username` | `str` | `None` | SASL username |
| `sasl_password` | `str` | `None` | SASL password |
| `value_field` | `str` | `None` | Send only `record[value_field]` as the message value |
| `key` | `str \| callable` | `None` | Message key per record: a `{field}` template or a function |
| `headers` | `dict \| callable` | `None` | Message headers per record: a mapping (templates allowed) or a function |
| `lag_health_check_enabled` | `bool` | `False` | Check a downstream consumer group's lag before sending |
| `consumer_group_id` | `str` | `None` | Consumer group whose lag is measured |
| `lag_threshold` | `int` | `10000` | Highest lag (records) still considered healthy |
| `lag_check_timeout` | `float` | `10.0` | Seconds allowed for the lag measurement |
| `**producer_config` | | | Any other `AIOKafkaProducer` setting, e.g. `acks="all"`, `linger_ms=5` |

A keyword that `AIOKafkaProducer` does not accept (for example the Java client's `batch_size`, or
the removed `concurrency=`) is ignored, with a one-time `producer_setting_ignored` warning in the
logs.

## Example

```python
from reflowfy import (
    AbstractPipeline,
    RuntimeParams,
    elastic_source,
    kafka_destination,
)


class SyncPipeline(AbstractPipeline[RuntimeParams]):
    name = "sync_to_kafka"

    def define_source(self, runtime_params):
        return elastic_source(
            url="http://elasticsearch:9200",
            index="users",
            base_query={"query": {"match_all": {}}},
        )

    def define_transformations(self, records, runtime_params):
        return []

    def define_destination(self, records, runtime_params):
        return kafka_destination(
            bootstrap_servers="kafka:9092",
            topic="processed-users",
            value_field="data",  # send the document, not the {"data": ...} wrapper
        )
```

## How a job is sent

- Every record becomes one JSON-encoded message. A record that cannot be JSON-encoded fails the
  job before anything is sent.
- All messages are handed to the producer first, then all acknowledgements are awaited together,
  so `aiokafka` batches them. **Order within a partition is the records' order.**
- If a message fails, the error names its position (`record 3 of 500`), never its contents. Every
  message already handed over is still awaited, and the send is retried according to
  `retry_config`. A retry re-sends the whole job's messages.

`kafka_destination` no longer takes a `concurrency=` argument (removed in 1.1.4): the batched send
is faster than the old per-message concurrency.

## Message value: `value_field`

Records from the built-in sources look like `{"data": {...}}`. With `value_field="data"`, only
`record["data"]` is sent as the message value. Records without that field, and records that are
not dicts, are sent unchanged.

## Message key: `key`

Messages with the same key go to the same partition, in order. `key` is either a `{field}`
template or a function of the record returning `str`, `bytes` or `None`:

```python
kafka_destination(
    bootstrap_servers="kafka:9092",
    topic="orders",
    key="{data.customer_id}",  # one customer's orders stay on one partition, in order
)

kafka_destination(
    bootstrap_servers="kafka:9092",
    topic="orders",
    key=lambda record: f"{record['data']['region']}:{record['data']['id']}",
)
```

## Message headers: `headers`

`headers` is either a mapping of header name to string, where `{field}` placeholders are filled
from each record, or a function of the record returning a mapping of name to `str`, `bytes` or
`None` (or `None` for no headers of its own):

```python
kafka_destination(
    bootstrap_servers="kafka:9092",
    topic="events",
    headers={"source": "reflowfy", "tenant": "{data.tenant_id}"},
)

kafka_destination(
    bootstrap_servers="kafka:9092",
    topic="events",
    headers=lambda record: {"type": record["data"]["type"], "trace": None},
)
```

The job's string-valued runtime parameters (such as `execution_id` and `pipeline_name`) are also
added as message headers; a header of yours with the same name replaces one of them.

## Templates and failures

`{field}` reads `record["field"]`, and `{data.region}` walks nested dicts. Nothing is evaluated:
only `{` + a dotted name + `}` is a placeholder.

Keys and headers for **every record are built before the first message is sent**. A record
missing a placeholder field raises `TemplateError`, and a key or headers function that raises or
returns the wrong type raises `ValueError`. Both fail the job with nothing written, are **not
retried**, and name the record's position, never its contents.

`key` and `headers` describe the message, not where it goes, so they are not part of the
destination's [deduplication](../operations/deduplication.md) identity: adding or changing them
does not make records already written count as new work.

## With SASL authentication

`kafka_destination` does not read the `KAFKA_SASL_*` or `KAFKA_SECURITY_PROTOCOL` environment
variables (those configure only the framework's own job topic). Pass the settings in, reading
credentials from the environment in the function that builds the destination:

```python
import os

from reflowfy import kafka_destination


def secure_kafka(topic: str):
    return kafka_destination(
        bootstrap_servers="kafka.prod.example.com:9093",
        topic=topic,
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="SCRAM-SHA-256",
        sasl_username=os.environ["KAFKA_DEST_USERNAME"],
        sasl_password=os.environ["KAFKA_DEST_PASSWORD"],
    )
```

`define_destination` runs on the worker, so the variables must be set there. Credentials are
hidden when a destination is logged or shown in an error.

## Retries

The send is retried inside the job with `retry_config` (default: 3 attempts in total):

```python
from reflowfy import RetryConfig, kafka_destination

kafka_destination(
    bootstrap_servers="kafka:9092",
    topic="output",
    retry_config=RetryConfig(max_attempts=5, min_wait_seconds=2.0, max_wait_seconds=30.0),
)
```

A failed send also evicts the shared producer, so the retry gets a fresh connection. See
[Retries](../operations/retries.md) for job-level retries.

## Shared producers

On a worker, one producer is shared by every job, execution and pipeline writing to the same
cluster with the same credentials and producer settings, whatever the topic. Idle producers are
closed after `DESTINATION_POOL_IDLE_SECONDS` (default 300). See
[Connection pool per worker](../core-concepts/destinations.md#connection-pool-per-worker).

## Consumer lag health check

With `lag_health_check_enabled=True`, the destination's health check also measures the **consumer
lag** of `consumer_group_id` on the destination topic: records written but not yet consumed by
that group, summed over all partitions. If the lag is above `lag_threshold`, the destination
reports unhealthy. This protects a downstream consumer that is already falling behind.

```python
kafka_destination(
    bootstrap_servers="kafka:9092",
    topic="processed-logs",
    lag_health_check_enabled=True,
    consumer_group_id="downstream-consumers",
    lag_threshold=5000,
    lag_check_timeout=10.0,
)
```

Behavior:

- **Off by default.** Without `consumer_group_id` no lag is measured.
- The check runs on the worker, right before a job sends its records.
- **Fails open.** An error while measuring (a timeout, the cluster unreachable for the check) is
  treated as healthy, so a broken check never blocks the pipeline. A group with no committed
  offsets yet counts the whole topic as lag.
- When the lag is too high, the job **fails** with a `DestinationError` (health check failed) and
  writes nothing. Give the pipeline a `job_retry` to have such jobs retried after a backoff (see
  [Retries](../operations/retries.md)); otherwise re-run them with
  `POST /executions/{id}/retry-failed`.
- On a worker, a healthy result is reused for 30 seconds per topic and consumer group. The logs
  show `kafka_lag_high` when the threshold is exceeded and `kafka_lag_check_error` when the
  measurement failed.
