# Destinations

`define_destination(records, runtime_params)` runs once per job and returns where the records go.

## What it can return

| Return value | Meaning |
| --- | --- |
| One destination | All records go there. |
| A list, or `fan_out(d1, d2, optional=[d2])` | Every record goes to each destination. Optional ones may fail without failing the job. |
| A bare `@destination(per_record=True)` class, or called with options | Each record chooses its own destination. |
| A bare `PushPipeline` class | Shorthand for `pipeline_destination(cls.name)`: the records start a run of that pipeline ([combining-pipelines.md](combining-pipelines.md)). |
| A list mixing routers and fixed destinations | Each record goes where the router chooses and to the others. |

## Built-in destinations

| Factory | Key arguments | Notes |
| --- | --- | --- |
| `rabbitmq_destination` | `url`, `queue`, `exchange`, `routing_key`, `username`, `password`, `value_field`, `headers`, `persistent`, `mandatory`, `timeout`, `ssl_context`, `retry_config` | One message per record with publisher confirms; a retry sends only what was not confirmed. The queue or exchange must exist. Needs `reflowfy[rabbitmq]`. |
| `kafka_destination` | `bootstrap_servers`, `topic`, `compression_type` (gzip), `retry_config`, `security_protocol`, `sasl_mechanism`, `sasl_username`, `sasl_password`, `lag_health_check_enabled`, `consumer_group_id`, `lag_threshold`, `lag_check_timeout`, `value_field`, `key`, `headers`, extra producer config | A job's messages go as one batch, all acks awaited together; every in-sync replica has a message before it counts as sent (`acks="all"`; `acks=1` waits for the leader alone). `key` and `headers` take `{field}` templates or a function of the record. Optional consumer-lag health check: `lag_health_check_enabled=True` needs `consumer_group_id`. |
| `ibm_mq_destination` | `queue_manager`, `conn_name`, `channel`, `queue`, `username`, `password`, `cipher_spec`, `key_repository`, `key_repository_password`, `certificate_label`, `value_field`, `properties`, `persistent` (True), `retry_config` | One JSON message per record on an IBM MQ queue, committed in units of work of 500; a retry goes on from the first unit not written. `properties` takes `{field}` templates or a function of the record. Needs `reflowfy[ibmmq]` and IBM's MQ redistributable client. |
| `api_destination` | `url`, `method`, `headers`, `auth_type`, `auth_token`, `timeout`, `params`, `body`, `retry_config`, `health_check_enabled`, `dedup_identity`, `params_field`, `body_field` | One request per job with `body` verbatim. Returned from a `@destination(per_record=True)` function: one request per record, with `body` (`body=record["x"]`), or the whole record when no `body` is given, and `{field}` placeholders in url, params and headers. |
| `s3_destination` | `bucket`, `prefix`, `content_type` (json, jsonl, csv), `per_record`, `key`, `body_field`, `compression_type`, `extra_args`, `retry_config`, `aws_access_key_id`, `aws_secret_access_key`, `region_name`, `endpoint_url`, other `boto3.client` arguments | Needs `boto3`. One object per job, or per distinct `prefix` with `{field}` placeholders, named by the destination. `per_record=True` writes one object per record at `key`. |
| `console_destination` | `pretty_print`, `max_records_display`, `retry_config` | Prints records; for development. |
| `pipeline_destination` | `name`, `params`, `rate_limit` | Sends records as the pushed input of another `PushPipeline` ([combining-pipelines.md](combining-pipelines.md)). |

## API destination details

- 4xx other than 408, 425 and 429 raises `PermanentDestinationError` and is not retried. 5xx, 408, 425, 429 and connection errors are retried, and a `Retry-After` header replaces the backoff (capped by `max_wait_seconds`).
- Error messages carry no response body (`HTTP 404 Not Found (application/json, 812 bytes)`).
- A per-record request that is missing a placeholder field fails the job before any request is made, naming the record position.
- `params_field="query"` merges `record["query"]` over `params`; `body_field="x"` sends only `record["x"]`. `headers` can also be a function `record -> dict`. These, and `{field}`, are refused outside a `@destination(per_record=True)` (`ValueError`). There, `body=None` sends no body, and GET and HEAD never send one.
- With dedup on, pass `dedup_identity` when the body carries the records, or something that changes on every run.

## Kafka destination details

- `value_field="data"` sends `record["data"]` as the message value.
- `key="{customer_id}"` keeps one customer's messages on one partition, in order.
- `headers={"tenant": "{tenant_id}"}` or a function returning `{name: str | bytes | None}`. All headers for all records are built before the first send, so a bad record writes nothing.
- There is no `concurrency=` argument (removed in 1.1.4). Unknown producer settings are dropped with a one-time warning.

## One templating engine

`{field}` and `{data.region}` (dotted paths into nested dicts) are filled the same way everywhere: Kafka headers and key, API url, params and headers. Nothing is evaluated. A missing field raises `TemplateError` (a `ValueError`, not retried).

## A destination per record: `@destination(per_record=True)`

`@destination(name=None, per_record=True, on_error="fail"|"skip", concurrency=None, timeout=None)` turns a function `(record, runtime_params, **options) -> destination` (sync or async) into a router class.

- Records whose destinations share class, config and retry settings share one connection. 200 records over 3 topics open 3 producers.
- Routing is a reported step of the job (mode `route`), done before dedup and before the first send.
- `SkipRecord` skips with a reason; `on_error="skip"` skips any other exception by type name; `"fail"` raises `RecordDestinationError` naming the record position.
- `fan_out(by_region(env="x"), d2)` combines routers and fixed destinations. A skip from any router drops the record from the whole fan-out.
- `optional=[...]` marks destinations whose failure is logged and counted (`destinations_failed_optional`) but does not fail the job.
- A warning (`destination_per_record`) fires when 10 or more records each build their own destination: use templates instead. A `body` of each record's own (`body=record["x"]`) makes no destination of its own.

## Connection pooling

Producers and HTTP clients are shared per worker event loop, keyed by cluster, credentials and client settings. Idle connections close after `DESTINATION_POOL_IDLE_SECONDS` (300). A failed connection is evicted so the retry builds a new one. Health checks are cached for 30 seconds per target. One request budget caps concurrency across all groups of a job.

## Writing your own destination

Subclass `BaseDestination` and implement `send(records, metadata)`. Optional: `health_check()`, `health_key()`, `identity_config()` (what makes two destinations the same for dedup), `close()`. Retries come from `retry_config` through `send_with_retry`. `reflowfy new destination <name>` scaffolds a reusable factory.
