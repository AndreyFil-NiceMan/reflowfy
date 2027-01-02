---
paths:
  - "reflowfy/destinations/*.py"
  - "reflowfy/core/kafka*.py"
  - "reflowfy/core/http_errors.py"
  - "reflowfy/core/s3_settings.py"
---

# The built-in destinations: API, Kafka, IBM MQ, RabbitMQ, S3

## API destination: per job or per record

`define_destination(records, params)` runs once per job and returns one destination; the
worker calls `send(records)` once. `kafka_destination` already writes one message per
record. `api_destination` by default sends **one request per job** with `body=` verbatim
(build it from `records`). Returned from a `@destination(per_record=True)` function it works
like Kafka instead: one request per record, with `body` (`body=record["x"]`; `None` sends none),
or the record when no `body` is given (`body_field="x"`: only `record["x"]`; GET and HEAD send
none), and `{field}` placeholders in the URL filled from each record, URL-encoded (a missing field, a None in the path, or a segment that becomes
`.` or `..` fails the job, not retried). An endpoint should still be idempotent: a job run
again sends its records again. Errors name the record's
position (`record 2 of 3: HTTP 404 …`), never its contents. Query params are per record
too: `{field}` placeholders in `params=` values are filled from each record (`"{field}"`
alone keeps the value's type, so a list repeats the param; httpx does the encoding), and
`params_field="query"` merges the dict in `record["query"]` over `params` (`None` value
removes a key) and leaves that field out of the body. Same failure rule as the URL: a
missing placeholder field or a non-dict `params_field` fails the job before its request.
It has no `per_record=` of its own (removed 2027-01): the router asks every destination it is given
for `for_each_record()`, and `as_destination` asks what `define_destination` returned
`check_for_the_job()`, which raises for a placeholder, `body_field`, `params_field` or a `headers`
function. `body=record["x"]` is kept per record by the router (`own_config`, `rules/destinations.md`). Its
`check_records` builds every request before the first is sent, and errors name the place in the
job (`records_at`), not "record 1 of 1". `for_each_record` is a **copy**, kept on the original: one built once may be a whole
job's elsewhere. Outside a router a POST/PUT/PATCH with no body logs `api_request_without_body` once per method and host. Its `identity_config()` is
the whole config, with `per_record` true only when the record itself is the body: what was sent
before the parameter went keeps its hash. No `dedup_identity` needed: the records are not
in the config.

**Errors (behaviour change, 2026-11).** A redirect (never followed) or a 4xx other than 408/425/429 raises
`PermanentDestinationError` (`destinations/base.py`, a `DestinationError` subclass) and is
**not retried** — it used to be retried `max_attempts` times. 5xx, 408/425/429 and connection
errors are retried; a 429/503 `Retry-After` (seconds or HTTP date, `core/http_errors.py`) replaces
the backoff, kept between `min_wait_seconds` and `max_wait_seconds` (`DestinationError.retry_after`,
read by `RetryConfig.wait_for`). Messages carry no response body: `HTTP 404 Not Found
(application/json, 812 bytes)` (`describe_response`); the body is a debug log, 200 characters
(`log_response_body`). The `id_based_api` source formats its errors the same way. The health
check probes once more after `health_retry_delay` (1 s) before failing, and in a pool a healthy
result is cached 30 s per `health_key()`. Tests: `tests/unit/test_api_destination_errors.py`.
Headers are per record too: a `headers` value with a
`{field}` placeholder is filled per request (the others ride on the client), or `headers=` is a
function `record -> {str: str} | None` (per-record mode only; kept off `config`). A request
passes `headers=` to httpx only when it has its own. Tests:
`tests/unit/test_api_destination.py::TestPerRecord`, `test_destination_pool.py::TestPerRecordHeaders`.

**A send that goes wrong (behaviour change, 2026-12-22).** `docs/features/breaking-points.toml`,
numbers in `docs/perf/breaking-points.md`:
- *Retries are per request* in per-record mode (three attempts used to be shared by the job, so
  three records' one-off errors failed 1000). Only inside the destination's own
  `send_with_retry` (`delivered.in_one_send`); a bare `send()` is one attempt. The error of a
  request out of attempts carries `retried_by`, so the outer retry leaves it; a subclass's own
  error is still retried there. Log `api_requests_retried` (`requests`, `requests_retried`) once
  per job; the `step_retry` lines are `debug`.
- *The status decides.* A 2xx whose body stalls, is cut off or cannot be decoded is written
  (`_answered`; warning `api_response_body_error`, once per job). It used to be sent again.
- *Deadline.* `timeout` is per socket step, so a whole request also ends after
  `TOTAL_TIMEOUT_FACTOR` (5) × `timeout`: all the steps before the answer's first byte fit in
  that, so only an answer that trickles in is cut. A health probe has 5 s per step, 10 s in all.
- *Built before sent.* URL, params, headers and the JSON body of every record are made in one
  thread before the first request; a record JSON cannot encode is a `ValueError` naming its
  position. The job's bodies are all in memory at once. A `headers=` or `key=` function
  therefore runs in a thread.
- *The client* keeps no cookies, shares one TLS context per process (`_ssl_context`, keyed by
  `SSL_CERT_FILE`/`SSL_CERT_DIR`) and has no connection limit of its own: it is shared by jobs
  of any concurrency.
- A URL whose *host* holds a placeholder is not probed (debug `health_check_skipped`).
Tests: `tests/unit/test_send_safety.py`; E2E and distributed `test_send_safety.py`.

**No `concurrency=` on the destinations (removed in 1.1.4).** `kafka_destination` sends a
job's messages as **one batch**: every message is handed to `producer.send()`, then all the
ack futures are awaited together (`asyncio.gather`), so aiokafka batches them. Order on a
partition is kept — aiokafka mutes a partition while its batch is in flight
(`aiokafka/producer/sender.py`). A message refused on hand-over stops the loop; every future
already handed over is still awaited; the error names `record N of M`. Measured on a local
broker (1000 messages, 3 topics): 27–38 ms batched vs 259–725 ms at the old default of one
ack at a time, and faster than the old `concurrency=16` (42–46 ms). There is no dedicated
guard for the old `concurrency=` argument any more: like any setting AIOKafkaProducer does
not take, it is dropped with a one-time `ignoring producer setting` warning, logged when the
destination is built, with the closest name. A
per-record `api_destination` keeps its `RequestBudget`'s number of requests in flight — set by a
`@destination(per_record=True)`, else `default_record_concurrency()` (`TRANSFORM_CONCURRENCY`, 16) —
through `core/async_utils.for_each_concurrently`, so requests may land out of order. Tests:
`tests/unit/test_destination_concurrency.py`; E2E
`tests/e2e/destinations/test_api_destination_per_record.py` (the mock webhook's
`/items/<run>/<id>` counts requests open per job; the pipeline's `concurrency` param wraps the
destination in a `@destination(per_record=True)` with that limit) and `test_kafka_destination_concurrency.py`
(real broker: exactly-once and each job's order with batching); distributed
`tests/e2e_distributed/test_destination_concurrency.py` (`dist_per_record`, sink `PUT /record/…`).

**Per-record templates — one engine.** `core/record_templates.py` (`fill`, `fill_value`,
`lookup`) is the only `{field}` filler: Kafka `headers=`/`key=`, API `url`/`params`/`headers=`.
`{data.region}` walks nested dicts (a key containing the dot wins first); only `{` + dotted
identifier + `}` is a placeholder, nothing is evaluated (not `str.format`). A missing field
raises `TemplateError` (a `ValueError`: not retried) — `"<owner>: <what> placeholder {f} has no
matching field on record N of M"`. Both destinations build every record's templates **before
the first send**, so a bad record writes nothing (the API used to fill each request lazily and
had sent the records before it).

**Kafka `acks`** is `"all"` unless given (`_producer_kwargs`). The manager's job producer
(`dispatcher.py`) keeps aiokafka's 1: a job it loses is sent again after the dispatch lease. `send`
reports the failure of a message already handed over before that of one that found no room behind it.

**Kafka lag check**: `lag_health_check_enabled=True` without `consumer_group_id` is a `ValueError`; a
group without the flag is one warning per process (`kafka_lag_not_checked`), not an error: an author
may switch the check off and keep the group.

**Kafka value, key, headers.** `value_field="data"` sends `record["data"]` as the message
value. `key=` sets the
message key per record: a template (`"{customer_id}"`) or a function `record -> str | bytes |
None`; like headers it is not in `identity_config()`, a template is `config["key"]`, a function
stays off `config`. `kafka_destination(headers=...)` sets message headers: a `{name: str}`
mapping, `{field}` placeholders filled from each record (`{"tenant": "{tenant_id}"}`), or a
function `record -> {name: str | bytes | None} | None` for anything computed. Headers for every
record are built before the first send, so a missing field or a function that raises fails the
job (`ValueError`, not retried) with nothing written, naming the record's position, never its
contents. They replace a metadata header of the same name (`reflowfy test` passes slice params
as `metadata`). A static mapping is `config["headers"]` only when set; a function is kept off
`config` (its repr is an address, like `ssl_context`). Neither is in `identity_config()`:
headers describe the message, not where it goes, so adding them does not change the dedup hash.
A `key="{customer_id}"` template of a None is **no key** (it was the text `None`, all on one
partition). A message over `max_request_size` (aiokafka's rule: key + value + overhead, before
compression, headers not counted) raises `PermanentDestinationError` naming the record before
any message is sent; the broker's own limits (`message.max.bytes`) only show at the ack.
Tests: `tests/unit/test_kafka_destination_send.py::TestHeaders`; E2E
`tests/e2e/destinations/test_kafka_destination_headers.py` (real broker: static, function and
missing-field modes of `e2e_kafka_headers_test`, topic `e2e-kafka-headers`).

## IBM MQ destination

`ibm_mq_destination` (`destinations/ibm_mq.py`, extra `reflowfy[ibmmq]`): one persistent JSON
message per record on one queue. It uses IBM's `ibmmq` package, which loads IBM's C client
(`libmqm_r.so`).

**That library is not in the wheel or the base image** (its licence is IBM's): a project adds the MQ
redistributable client to its own Dockerfile and `LD_LIBRARY_PATH`. Both load on the first
connection, never on import.

- **Units of work.** Messages are put under syncpoint, asynchronously, and committed together: at
  most `UNIT_MESSAGES` (500) or `UNIT_BYTES` (16 MiB). `MQSTAT` is read before the commit, or an
  asynchronous put that failed is lost silently. Any error backs out, since a disconnect commits. A
  retry (and `/retry-failed` with dedup) goes on from the first unit not written; only a connection
  lost, or a job stopped, at the moment of the commit can write a unit twice (a job stopped earlier
  backs its unit out: `_Stopped`).
- One connection per queue manager and credentials (the pool's), and **one daemon thread per
  connection that makes all its calls**, never `run_in_thread`: a unit of work belongs to the
  connection, and a queue manager that stops answering holds a call for minutes (the channel's
  heartbeat interval), which would use up the threads every other job needs. The queue is opened per
  unit (a connection may hold only `MAXHANDS`, 256, open).
- **Nothing is added to a message that the author did not ask for**: any property adds an RFH2
  header, which older applications read as part of the body. So the job's metadata is not sent, and
  the put runs with no current span (`ibmmq` adds `traceparent` by itself otherwise).
- **IBM's client cuts what does not fit and says nothing** (a setting over its field's length, a
  text at its first NUL) and reads a property's text in the process's locale: so `_LONGEST` and the
  NUL checks refuse it, and `SMPO.ValueCCSID` is 1208. Check any new setting the same way.
- `_PERMANENT_REASONS` are the MQRC codes that a retry cannot fix (unknown queue, not authorized,
  too big). A full queue is retried.
- MQ needs a writable data folder (`MQ_OVERRIDE_DATA_PATH`; a temporary one is made where HOME is
  not writable, as on OpenShift: without it every connect fails with 2009), and never gives up on a
  server that accepts the connection and does not answer: `MQRCVBLKTO` (set to 10 unless the
  environment has it) ends that after 20 s, `CONNECT_TIMEOUT_SECONDS` (30 per server of `conn_name`)
  stops waiting whatever the client does.
- `reflowfy.testing` refuses the connection in replay mode, as Kafka's
  (`connected.connection_guard`, which refuses every `ConnectedDestination` that does not say its
  client is mocked: a test machine need not have IBM's client).
- Log `ibm_mq_sent` (debug: `messages`, `units`); the rest is the send step's own observability.
- Tests: `tests/unit/test_ibm_mq_destination.py` (a fake client); E2E
  `tests/e2e/destinations/test_ibm_mq_destination.py` and distributed `test_ibm_mq_destination.py`
  on a real queue manager (`e2e-ibm-mq`, queues in `tests/e2e/ibm_mq.mqsc`), read over MQ's REST API
  (`tests/e2e/ibm_mq_queue.py`), so the host needs no IBM client. `e2e_lib.sh` `add_ibm_mq_client`
  puts the client into the e2e base image with the documented step
  (`scripts/e2e_ibm_mq_client.dockerfile`). Map: `docs/features/ibm-mq-destination.toml`.

## RabbitMQ destination

`rabbitmq_destination` (`destinations/rabbitmq.py`, extra `reflowfy[rabbitmq]`, in the base image, a
lazy top-level export) sends one message per record with publisher confirms. `queue=` is the default
exchange with the queue's name as the routing key (a `{field}` template too); `exchange=` +
`routing_key=` (template or function) routes. Values and headers are built by
`destinations/record_fields.py`, **the one owner of `headers=`/`value_field=`** that Kafka, API and
S3 use too (IBM MQ: `value_field=` and the errors): a new message broker takes them from there.
Nothing is ever declared on the broker.

- **aio-pika's plain connection, not `connect_robust`**: it reconnects behind the pool's back and
  cannot say which messages were confirmed. So `_usable` has a connection the broker dropped
  replaced (`connected`, not `is_closed`: that is only our own close), and a send that times out
  drops it.
- **A channel per send** (the broker closes the whole channel over one bad message, and names none),
  windows of `CONFIRM_WINDOW` (1000) publishes in record order. Only what was not confirmed is sent
  again (`delivered.still_to_send`).
- **Permanent** (`PermanentDestinationError`): a returned message (`mandatory`, on by default:
  RabbitMQ drops an unroutable one silently), no such exchange, no permission, over
  `max_message_size`. A nack (a full `reject-publish` queue), a lost connection and `timeout`
  seconds with **nothing** confirmed (a memory or disk alarm: the broker goes silent, it does not
  close) are retried.
- Header values are `str`, `int`, `float`, `bool`, None: aio-pika on Python 3.10 (9.x, `uv.lock` has
  both versions) cannot send bytes. There, a connection lost while messages are being written can
  show only by the timeout. The client cancels its own futures when heartbeats stop: await it
  through `_settled`, or that reads as the job being stopped.
- A routing function decides where a record goes, and nothing in `identity_config` can tell two
  functions apart: `BaseDestination.record_place(record)` gives the key it returned to the record's
  dedup hash (`content_dedup.with_place`). A destination steered by a function needs it.
- `reflowfy.testing` refuses the connection in replay mode (`testing/rabbitmq_layer.py`), as
  Kafka's. Log `rabbitmq_batch_sent` (debug); outcomes are the job's own. Map:
  `docs/features/rabbitmq-destination.toml`; tests `tests/unit/test_rabbitmq_destination.py`, E2E
  `tests/e2e/destinations/test_rabbitmq_destination.py` (`tests/e2e/rabbitmq.py`: a proxy that cuts
  or silences one test's connection), distributed `tests/e2e_distributed/test_rabbitmq.py`. E2E
  broker: `e2e-rabbitmq`, host port 5673.

## S3 destination: an object per job or per record

`destinations/s3.py` (`s3_destination`; optional boto3, so nothing imports it eagerly).
`core/s3_settings.py` builds the client's arguments for the source and the destination.

- **Per job (default)**: one object per distinct filled `prefix`, `content_type` `json` (an array,
  what `s3_source` reads), `jsonl` or `csv`, named `<job id>-<hash of position and content>`: a job
  run again with the same content replaces its own object, and no other (the hash also holds what
  sets apart two groups of a record destination: `_settings`, all but how the client connects). The
  job id is not in `runtime_params` (a pipeline may have a parameter of that name): a destination
  that names what it writes reads `core/delivery.current_delivery()`, which the worker and `reflowfy
  test` set around the send (`delivering(job_id, position)`; the position is that of a parked job's
  slice, so its equal slices do not replace each other).
- **`per_record=True, key="users/{id}.json"`**: one object per record; of a job's records with one
  key only the last is written (warning `s3_key_repeated`).
- Every object is built before the first write, and a retry leaves out the ones written. boto3 runs
  in threads; the client is pooled by its settings, like Kafka's producer.
- Errors carry S3's code and the record's position, never the key (it can hold a record's value):
  boto3's own message quotes it. A redirect or a 4xx is permanent but for the codes in
  `_RETRYABLE_CODES`.
- The health check takes a 403 as healthy (debug `s3_bucket_probe_forbidden`): write-only
  credentials may not HeadBucket.
- A record rate limit paces the per-job form as a whole (`batch`), the per-record one in `slices`.
  Debug log `s3_objects_written`.
- Map: `docs/features/s3-destination.toml`; tests `tests/unit/test_s3_destination.py`, E2E
  `tests/e2e/destinations/test_s3_destination.py`, distributed
  `tests/e2e_distributed/test_s3_destination.py`; the last two on the stack's moto (`e2e-s3`).
