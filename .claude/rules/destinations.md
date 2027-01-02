---
paths:
  - "reflowfy/destinations/**"
  - "reflowfy/core/record_templates.py"
  - "reflowfy/core/delivery.py"
---

# Destinations: routing records, fan-out, shared connections

- **`reflowfy/sources/`, `destinations/`, `transformations/`** — built-in connectors plus the
  `@transformation` and `@destination(per_record=True)` decorators (see "Decorators" below).
  `factories/` builds connector instances from serialized config.

## A destination per record: `@destination(per_record=True)`

`define_destination` runs once per job; `@destination(name=None, per_record=True,
on_error="fail"|"skip", concurrency=None, timeout=None)` turns a function `(record, runtime_params,
**options) -> BaseDestination`
(sync or `async def`) into a `RecordDestination` subclass (`destinations/record.py`) that
`define_destination` returns (`return by_region`, or `by_region(env=...)`; kwargs become `options`). It is for
records of one job going to different topics/clusters/credentials. Options are bound
against the function's signature when the destination is built (`core/options.py`
`option_binder`, shared with `@transformation`), so a typo raises `TypeError` in
`define_destination` — it used to fail every record at route time, and with
`on_error="skip"` skipped them all while the job completed. `RecordDestinationFn` is
`Callable[Concatenate[Any, Any, ...], DestinationOrList | Awaitable[DestinationOrList]]`, so
pyright rejects a one-argument function or one returning `None`. A hand-written
`RecordDestination` subclass (no `_bind_options`) still takes any options.

- **Routing is a step of the job runner**, not of the send: `run_job_records_async` calls
  `RecordDestination.route()` right after `define_destination`, so every record has its
  destination before dedup and before the first send. It is reported as an `AppliedStep`
  named after the destination with `mode="route"` (`job_runner.ROUTE_MODE`), so its time and
  skips appear wherever a transformation's do (worker, `reflowfy test`).
- **Grouping:** destinations with the same class, `config`, `retry_config` and `dedup_identity`
  (`_group_key`, JSON) share one — 200 records over 3 topics open 3 producers. Records are
  mapped to their group by `id(record)` (the route keeps them alive). The key is everything
  the instance holds (`vars`), not only `config`: a function by its code, defaults and what it
  closes over, any other object by the state `copy` would rebuild it from (`_Parts`; a lock is any
  lock), and by identity when it keeps that to itself (an `SSLContext`, a client). Two tenants'
  `headers=` functions, or a custom
  destination's own attribute, used to be merged into the first record's. An attribute the group
  itself sets goes in `_SET_BY_THE_GROUP`.
- **Failures:** `SkipRecord` skips with its reason; `on_error="skip"` skips any other exception
  with `type(exc).__name__` as the reason (never the message: it can carry record values, and
  reasons are counted); `"fail"` (default) raises `RecordDestinationError` (a `PipelineError`)
  naming the destination, the record's position and the exception type. A return that is not a
  `BaseDestination` (or is another `RecordDestination`) always fails. `SkipJob` drops the job.
- **Shared connections (`destinations/pool.py` `ConnectionPool`).** One pool per
  `RecordDestination` (per job, carrying its request budget), which takes its connections from
  the event loop's pool when one is open (see "Connection pool per worker" below);
  `_group_index` sets `connection_pool` and `request_budget` on every group. Kafka takes its
  producer from the pool keyed by `_connection_key()` (all
  producer kwargs — cluster, credentials, compression, producer_config — **not** the topic; an
  `ssl_context` is keyed by identity), API its client keyed by scheme+host, client headers and
  timeout. `pool.get` creates each once under a per-key lock (groups send concurrently); the
  pool, not the destination, closes them (a destination's `close()` only releases them). Keyed by host on
  purpose: one client for the whole job measured ~20% slower than one per host (httpcore pool
  contention). The shared client's keep-alive pool is sized to the concurrency (httpx keeps 20
  by default and churned connections above it). `health_check` runs once per
  `BaseDestination.health_key()` (Kafka: per cluster, or per topic+group when it measures lag;
  API: per host + client settings; default `None`: every destination). Measured (200 records,
  5 ms latency, plain HTTP): a destination per record went from 1,685 ms / 200 clients / 200
  HEADs / 156 ms loop stall to 341 ms / 1 / 1 / 22 ms, the template pattern unchanged.
- **One request budget.** The record destination's `RequestBudget` (`request_budget`) holds an
  `asyncio.Semaphore` (created lazily, in the sending loop); a pooled per-record API destination
  acquires it per request, so `concurrency` caps requests across **all** groups together (it
  used to multiply: groups × each destination's own `concurrency`).
- **Advice.** A job of `ADVICE_MIN_RECORDS` (10)+ records that built one destination per record
  logs a warning once per record destination per process (`destination_per_record`):
  per-record values belong in templates (encoding, grouping).
- **What is one record's own is not part of the group.** `of_each_record` names config keys
  (`body` of an `api_destination`) that the group key leaves out; the group holds each record's
  value in `own_config`, and `with_place` puts it back into the dedup identity, which is the hash
  releases up to 1.4.1 wrote (computed per record: a `token` in the body is part of it). Two
  requests of one record that differ there are two groups. Optional ones keep a group per body,
  so one that fails stops only those with the same body. `RecordClaims` gives a hash that several
  records of a job have to one that requires its destination.
- **Worker:** dedup hashes each record against **its own** destination
  (`destination_identity(d)` for each `d` in `destination.destinations_for(record)`), so one record
  to two topics is
  two writes; after dedup the destination is **not** re-resolved for a `RecordDestination`
  (each was built from its own record, and re-routing would count skips twice).
  `send_with_retry` sends the groups through `for_each_concurrently` (the record
  transformations' worker pool), each with its own retries, so a failing group does not
  re-send the ones already written; the first failure cancels the sends in flight.
  `health_check` (every group healthy) and `close` (all closed, first error raised after) run
  through the same pool.
- **Concurrency/timeout, as `@transformation(per_record=True)`:** `effective_concurrency()` (the
  decorator's `concurrency`, else `TRANSFORM_CONCURRENCY`, 16) is the request budget above, the
  groups in flight and, for an `async def` function, records routed at once
  (`AppliedStep.concurrency` reports the latter; `None` for a sync function, which routes
  sequentially in one thread). `concurrency=1` sends one request / one group at a time. `timeout`
  (async only — a sync function in a
  thread cannot be interrupted, so it raises `TypeError` at decoration) wraps each call in
  `asyncio.wait_for` and turns a timeout into `TimeoutError("timed out after Ns")`, which then
  follows `on_error` (reason/type `TimeoutError`).
- Observability: the existing skip path (`records_skipped`/`record_skip_reasons`,
  `reflowfy_records_skipped_total{transformation=<name>}`, the `… skipped N records` line);
  `records_routed` info log `<name> routed N records to K destinations`; a warning when every
  record was skipped; `destinations` (count) in the job's `stats`, present only for a record
  destination. No new metric: a topic or cluster as a label is unbounded.
- **Sending outside the worker.** `reflowfy test` sends and closes the destination in one
  loop (a Kafka producer belongs to its loop).
- **Several destinations per record.** The function may return a list (a multicast) or
  `fan_out(d1, d2, optional=[d2])`: the record joins each group. A group is optional only
  while every record that chose it said so; an optional group that fails (after its own
  retries) or is unhealthy is logged (`destination_optional_failed` /
  `destination_optional_unhealthy`) and appended to `failed_optional`, and the job completes.
  Dedup claims one hash per (record, destination); a record already in one destination is
  narrowed to the others with `keep_only`.
- Tests: `tests/unit/test_record_destination.py`, `test_destination_pool.py`,
  `test_record_templates.py`, `test_fan_out.py`; E2E
  `tests/e2e/destinations/test_record_destination.py` (`e2e_record_destination_test`, one job to
  topics `e2e-rd-eu`/`-us`/`-apac`, in route, skip and fail modes).

## Several destinations: a list or `fan_out`

`define_destination` may return a list, or `fan_out(d1, d2, optional=[d2])`
(`destinations/fan_out.py`): every record goes to each. `job_runner.run_job_records_async`
turns a list into a `fan_out` (`as_destination`); `FanOut` is a `RecordDestination` whose
function returns the same targets for every record, so routing, grouping, per-group retries,
pooling, health checks and per-(record, destination) dedup are the record destination's
(above). It is reported as a route step named `fan_out`. A required destination that fails fails
the job; an optional one is logged and counted — `destinations_failed_optional` in the job's
`stats`, present (like `destinations`) only for a record destination. No new metric: a
destination is not a low-cardinality label, and the job's own outcome is still `completed`.
Like any record destination it is **not** re-resolved after dedup drops records, so an
`api_destination` whose body carries the records belongs in a `@destination(per_record=True)` there.
`fan_out` and `PermanentDestinationError` are exported from `reflowfy` (also importable from
`reflowfy.destinations.fan_out` / `.base`). Tests: `tests/unit/test_fan_out.py`.

**A `@destination(per_record=True)` in the list** (since 2026-12-09): `[by_region,
pipeline_destination("x")]` or `fan_out(by_region(env=...), d2)` — bare or called. Each record
goes where it chooses *and* to the others, so a shared router stays generic and the pipeline that
needs more adds it beside it. `FanOut._targets_of` asks each inner router's own `_targets_of` (the
first half of `RecordDestination.route`: its sync/async call, `timeout`, `concurrency`,
`on_error`, its name in a failure) and merges the per-record targets; the fan-out keeps the groups,
pool and bookkeeping. A record an inner router skips is skipped by the **whole** fan-out (a skip
drops the record), reason `"<router name>: <reason>"`, counted once; a later router is asked only
about the records still live (`_targets_of(positions=, total=)`, so its errors still say `record N
of M` of the job). `optional=[router]` — the instance, or the bare class `fan_out` built — makes all
it chooses optional; the job's `effective_concurrency` is the lowest inner router's.
`fixed_targets()` is None then, so a per-record *function* returning such a fan-out fails
(`returned FanOut … which chooses destinations per record itself`). A fan-out inside a fan-out is
still refused. `define_destination` is typed `-> Destinations | Awaitable[Destinations]`
(`destinations/base.py`, exported): a list return used to fail pyright's override check.
Tests: `test_fan_out.py::TestPerRecordInside`; E2E
`tests/e2e/destinations/test_record_destination.py::test_a_list_with_the_per_record_destination_and_a_pipeline`
(`scenario="with_child"`); distributed `test_start_pipelines.py` `via="router_fan_out"`.

## Connection pool per worker

`destinations/pool.py`. Every Kafka/API destination takes its producer/client from the event
loop's `ConnectionPool` when one is open (`ConnectedDestination._shared_pool`,
`destinations/connected.py`: its job's pool, else `loop_pool()`; that class opens, shares, replaces,
probes and closes the connection of all five built-in destinations, which say only
`_connection_key`, `_open`, `_close_connection` and `_probe`), keyed by `_connection_key()` — so
jobs, executions and pipelines writing to the
same cluster with the same credentials share one producer, and the same host with the same
client settings one client; different credentials never share. Scopes: the worker opens one for
its life (`KafkaJobConsumer.start`) and closes it after draining; `LocalDispatcher` opens one per
execution loop and `close()` (end of the drive loop) closes it; `reflowfy test` uses
`loop_pool_scope()` around one job's send. A producer belongs to its loop,
so a pool never outlives one (`WeakKeyDictionary` by loop). Outside any scope a destination has a
pool of its own.

- `close()` on a destination **releases**, never closes, a pooled connection. A job still completes
  only after every ack (Kafka `send` awaits them all).
- Idle eviction: unheld connections unused for `DESTINATION_POOL_IDLE_SECONDS` (default 300) are
  closed on the next `get` and by a sweeper task. A destination that saw a connection fail
  (Kafka send/ack error, httpx `TransportError`) calls `evict` (an API destination once per
  job), so the retry builds a new one, and `forget_health`, so the next check probes again;
  an evicted connection still held is closed on its last release.
- Health: `pool.cached_health(health_key, probe)` reuses a healthy result 30 s; an unhealthy one
  is not cached; concurrent checks of a key share one probe.
- Observability: info `pool_connection_created` / `pool_connection_evicted` (reason `idle` or
  `error`) / `pool_closed`, debug `pool_connection_reused` (once per destination joining, not per
  request). Keys are logged as `kafka#<hash>` — a Kafka key holds the SASL password. No metric.
- Tests: `tests/unit/test_destination_loop_pool.py`.
