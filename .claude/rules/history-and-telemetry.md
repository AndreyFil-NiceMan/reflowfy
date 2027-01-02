---
paths:
  - "reflowfy/observability/**"
  - "reflowfy/analytics/**"
  - "reflowfy/reflow_manager/analytics*.py"
  - "reflowfy/core/spans.py"
---

# Logs, job traces, the ClickHouse history, telemetry

## Logs

**Trace ids on every line.** Inside a span (the worker's `process_job`, a FastAPI request) each log
line carries ECS `trace.id` and `span.id`, added by the log record factory
(`observability/context.py` `_trace_fields`) when the record is made, so a line the Elasticsearch
handler formats on its own thread keeps its caller's ids. It replaced
`opentelemetry-instrumentation-logging` (removed; its `otelTraceID` fields are gone). The e2e stacks
export spans to the collector, which copies them to an OTLP receiver in the mock HTTP server (`POST
/v1/traces`, read back with `GET /v1/traces/received?trace_id=`).

`docs/logging.md` lists every event and is written by `scripts/gen_log_events.py`: run it after
adding or moving one (a unit test fails while the list is stale).

**What a run looks like after a retry.** `/retry-failed` reopens the same row, and `completed_at` is
the last end only, so `executions.idle_periods` (`store/idle.py`, written by `reopen_execution`)
keeps each end and the retry after it; `idle_ms` is their sum, for sorting by duration. How long a
run took is `started_at` (else `created_at`) to `completed_at` without them (`lengthOf` in `ui/src/lib/timeline.ts`), and
the timeline draws a bar per part. Each entry also has the run's state and job counts as the retry
found them, and what it requeued (`Retry`); how a retry went is the difference to the next entry, or to
the run now (`goesOf`). What is requeued while a retry runs is added to its entry, but for the jobs it
had run already (`failed_since`). ClickHouse has no column for them, nor for `records_failed` and `reason` (it would be a schema version):
`/analytics/executions` adds all three from Postgres (`_with_postgres_facts`; and tells ClickHouse the 200 longest, `MOST_IDLE`, when it orders by duration)
while Postgres has the run, and a purged one is whole again. A reopen fills an empty `started_at` with `created_at`, so no idle period is before the start. `duration_seconds` of the end-of-run hooks still counts from creation to the last end.

## Job traces

`core/spans.py` + `observability/tracing.py` (off without `OTEL_EXPORTER_OTLP_ENDPOINT`). A job is a
trace of its own: `process_job` (`open_root`, kind `job`) over `source.fetch`,
`record_type.validate`, `transform <name>` (a declined step too, mode `skipped`), `route <name>`,
`dedup`, `destination.health_check`, `destination.send` and, for a record destination, `send
<Class>` per group. A new step of a job gets an `open_step` (a context manager, or closed in a
`finally`); retries and records whose call raised are span events (`add_event`, 20 per span).
Attributes go through `set_attributes` (`reflowfy.<key>`): counts, names, ids and error **types**,
never a record value or an error message (`mark_failed` writes the type only; `SkipJob` and
`RecordRateStopped` are stops, not failures). A destination names where it writes with
`span_target()` (topic, host, target pipeline; never a credential). The manager's `plan` span (kind
`plan`) is another trace: jobs **link** to it (`linked_span` of the message's `traceparent`), and a
child run's plan links to the job that asked (`pipeline_starts.traceparent`).

- **Kept or dropped when the job ends**, not when it starts: `JobSpanBuffer` holds a job's spans and
  `TraceSettings.keeps` keeps failed jobs, slow ones and a sample by trace id
  (`REFLOWFY_TRACE_SAMPLE_RATIO`, unset: the standard `OTEL_TRACES_SAMPLER`/`_ARG`, which still
  decide for requests). `JobStats.decide_trace` asks right before the job row is written, so
  `stats.trace_id`/`trace_kept` say what was exported. `REFLOWFY_TRACE_STEPS=false` leaves the root
  span only.
- **The row has the steps too, traced or not** (`stats.timeline`, `core.spans.record_timeline`
  around the job): every `open_step` of the job writes `{step, start_ms, duration_ms, mode,
  records_in/out, failed}` (mode `skipped`: declined, it did not run); one opened inside another
  (each group's `send <Class>`) is part of it. `failed` is the step an error or
  `JOB_TIMEOUT_SECONDS` ended (one that never returned lasts until the job was given up), not a
  `SkipJob` or a cancelled run; it is `failed_step` on the `job_failed` line. At most `MAX_TIMELINE`
  (50) steps, the last one always kept. A parked job's is its last delivery's; the ClickHouse
  history has none. The destination's health check is a step (`destination.health_check`). The
  console's job panel reads it as spans where no trace was kept (`ui/src/lib/jobSteps.ts`
  `timelineSpans`). Map: `docs/features/job-timeline.toml`; tests `tests/unit/test_job_timeline.py`.
- The buffer always holds a job's steps (direct children of the root, which end last), then
  `REFLOWFY_TRACE_MAX_BUFFERED_SPANS` others and as many failed ones. A failed run's trace id stays
  in its `error_history` entry after a retry.
- Each service starts tracing after `setup_logging` (or its lines are lost) and flushes on stop
  (`shutdown_tracing`); `/health` and `/metrics` make no spans. Logs `tracing_enabled`,
  `tracing_flushed`, `tracing_setting_invalid`, `span_not_described`.
- The e2e stacks keep half (`0.5`, and in local mode jobs of 5 s or more) and the tests compare the
  rows with what the mock OTLP receiver got (`tests/e2e/received_traces.py`). Map:
  `docs/features/job-traces.toml`; tests `tests/unit/test_job_spans.py`, `test_tracing.py`, E2E
  `tests/e2e/test_job_traces.py`, distributed `tests/e2e_distributed/test_job_traces.py`.

## Analytics history (ClickHouse)

Opt-in (`ANALYTICS_ENABLED` + `CLICKHOUSE_URL`, extra `reflowfy[clickhouse]`, in the base image):
the manager copies run history to a **customer-provided** ClickHouse; Postgres stays the truth and
the live state, and nothing in a run waits on ClickHouse. Design: `ui/PLAN.md` phase 2 (decisions
D1–D16 of the ClickHouse design it combines). Map: `docs/features/analytics-history.toml`.

- **Schema** (`analytics/schema.py`): `executions`, `job_outcomes`, `job_steps`, `pipeline_starts`
  (ReplacingMergeTree on `synced_at`/`updated_at`), `pipeline_hourly` (AggregatingMergeTree fed by a
  materialized view), `schema_migrations`; TTL `ANALYTICS_RETENTION_DAYS` (30). On one node every
  table sets `non_replicated_deduplication_window`, so a batch re-sent with its token is stored once
  (Replicated engines dedupe on their own; `CLICKHOUSE_CLUSTER` adds `ON CLUSTER`). Made **only** by
  `reflowfy analytics init` (`--print-sql` for a DBA; a changed retention moves every TTL) and
  checked by `reflowfy analytics status` (exit 1 unless ready, 2 for unusable settings; ClickHouse
  failing after the connect is exit 1 too) — the manager never creates it, and its sync checks it
  before the first send and again after any failed stream (so a table dropped later is named);
  against compose's own ClickHouse run `init` in the manager container; the e2e scripts run `init`
  (`e2e_lib.sh init_clickhouse`).
- **Sync** (`reflow_manager/analytics_sync.py`, a `PeriodicTask` started with the manager): one per
  deployment, by a lease in `analytics_sync_state` (`ANALYTICS_SYNC_LEASE_SECONDS`); every
  `ANALYTICS_SYNC_INTERVAL_SECONDS` (10) and at once when an execution ends (`nudge`, a terminal
  listener; `PeriodicTask.wake`). Per stream a watermark (`watermark_ts`, id) on the row's end time;
  each tick reads `ANALYTICS_SYNC_BATCH` rows past it plus, within `ANALYTICS_SYNC_OVERLAP_SECONDS`
  behind it, rows ClickHouse lacks (committed late), at most a batch at a time, the tick going on
  until all are sent. A batch is written to `analytics_sync_state` as pending with a dedup token
  before the insert and cleared after it, so a manager that died mid-insert re-sends the same rows
  with the same token (`analytics_batch_resent`). Rows are built by `analytics/facts.py` from
  `public_row` (redacted as the routes show them; a push run's records are a count,
  `json_list_length` in `store/json_sql.py` — `json_array_length` raises on a JSON `null`); times
  are sent aware UTC (clickhouse-connect reads naive ones as local). The schema is checked before
  anything is sent (`SchemaNotReady` names the missing tables / tables without a dedup window). A
  failed insert backs off, `analytics_sync_failed` logs once a minute (error type only, except
  `SchemaNotReady`). Every batch of every stream renews the lease in the transaction that saves it
  as pending, and is confirmed only while its token is still the pending one: a manager that stalled
  past its lease sends nothing more and does not clear the next holder's batch. Rows are fitted to
  the column types the migrations declare (`facts.fitted`, `schema.column_types`): a number past its
  column is its limit, text that is not Unicode gets `?`, logged `analytics_values_changed` by
  column and count; one such value used to fail its batch for ever. A cancelled or failed run's row
  goes again with the jobs that finish after its end, so `executions` holds several copies: read it
  `FINAL`.
- **One shard** (`analytics/one_shard.py`): an address that reaches several shards or unrelated
  servers stops the sync (`HistorySplit`, stream `split`), makes `analytics init|status` exit 1, and
  the console says it (System, `SyncedAgo`). A look opens 16 new connections (`client.reconnect`; the
  client has a pool of its own, as clickhouse-connect's is shared) and compares where each server's
  `executions` lives: its own (`…MergeTree`: any second server is a split) or a Keeper path and
  replica name, macros filled by `getMacro`, `{uuid}` by the table's own (`system.replicas`/`macros` need a grant the writer lacks).
  `Shared…` engines (ClickHouse Cloud), no table and a failed query are never a split. Looked before
  the first send, after any failure and before a batch when the last look is 5 minutes old (an idle
  sync asks nothing); once split, 64 connections must agree before it copies again, or no look
  has finished for 30 minutes (`analytics_split_unchecked`, a warning then; timed, as every run that
  ends wakes the sync; a connect that fails starts the time again). Misses by chance: two equal servers 1 look in 32 768, one that gets a tenth of the
  connections 1 in 5; a balancer that pins a host to one server is never seen. Rows already spread
  are not merged.
- **The purge waits for it** (`content_dedup_scheduler`, `AnalyticsHold`): an ended run not yet
  copied is kept for at most `ANALYTICS_MAX_HOLD_HOURS` (72; 0 = no hold) past its window
  (`retention_waiting_for_analytics`); one deleted unsynced is logged `analytics_history_dropped`
  and counted `reflowfy_analytics_rows_dropped_total{stream="executions"}`. The manager starts the
  sync **before** the sweeper (`app._startup`): the sweeper sweeps at once, and `_analytics_hold`
  holds only once a sync is registered. e2e/distributed tests of the hold stop ClickHouse and put
  the sync days behind with `tests/e2e/clickhouse_history.sync_behind_by` (restores the state rows
  on exit, so the sync does not re-copy every run since).
- **`/retry-failed` waits for it**: the re-run overwrites a failed job's row, so the route first
  counts the failed jobs it would requeue (`job_manager.retried_jobs`, the same filter as the
  requeue, `error_contains` included) that ClickHouse lacks (`failed_jobs_waiting`, in a thread, on
  a client of its own: one clickhouse-connect session runs one query at a time), and if any, has the
  sync run a pass now and waits for it (`AnalyticsSync.catch_up`: a tick that *started* after the
  call), then counts again — all within `RETRY_CHECK_SECONDS` (7, under the API's
  `contracts.requests.SHORT_FORWARD_TIMEOUT_SECONDS` of 10 for the forward; each ClickHouse request
  `RETRY_REQUEST_SECONDS`, 2, the catch-up what is left; out of time the jobs count as waiting, a
  409, not a 502 while the manager goes on). It answers 409 only when that still leaves one
  (ClickHouse unreachable, another manager holding the lease) (`analytics_retry_waiting_for_sync`);
  it used to answer 409 to any retry right after a run ended, before the sync's next round.
  `?force=true` retries anyway (`analytics_history_skipped`, `rows_dropped{stream="jobs"}`); the
  public API forwards `force` and `error_contains`. The client has `connect_timeout` 5 s and
  `send_receive_timeout` = `request_timeout_seconds`.
- **Reading it back: `/analytics/*`** (`reflow_manager/analytics_routes.py` on
  `analytics/queries.py`, answers in `contracts/analytics.py`; every route is in the API's
  `FORWARDED`; map `docs/features/analytics-api.toml`). `overview`, `errors` (every pipeline's
  failures by type, `over_time` in `parts`), `pipelines`,
  `pipelines/{name}/timeseries|errors|steps|skip-reasons`, `executions`, `executions/{id}` + `/jobs` +
  `/lineage`, `jobs/{job_id}` (`?execution_id=` reads by the tables' keys), `status`;
  `jobs/{id}/trace` and `system` are telemetry's (next section).

**Each answer is one fixed statement**: values are ClickHouse server-side parameters,
`metric`/`interval` pick from `METRICS`/`INTERVALS`, the database name comes from the settings —
never build SQL from a request value. Reads are bounded: `TimeRange` (default the last 24 h, at most
`ANALYTICS_MAX_RANGE_DAYS`, default the retention), pages ≤ 200 with keyset cursors, ≤ 2000 points,
and `connect_reader`'s client (`readonly=2`, `max_execution_time` =
`ANALYTICS_QUERY_TIMEOUT_SECONDS`, `max_result_rows`); `CLICKHOUSE_QUERY_USER`/`_PASSWORD` name a
SELECT-only user (Helm `clickhouse.users.reader`; unset, the writer reads). `executions` and
`pipeline_starts` are read `FINAL`; the job tables as stored, one row each time a
job ended (not per attempt: those `job_retry` ran again are in the row's `error_history`, the last 5, and
`retry_count`). By error type (`_ERRORS_BY_TYPE`, a job's rows together: a parked job retried by hand keeps its history, so an attempt can be on two) and of one run, "failures" counts every attempt;
beside a number of jobs (overview, pipelines, time series: `pipeline_hourly` has no retries) those that
ended failed. Jobs, failures, their records and "failed jobs" count a job once, by its latest ending and in the
range of that one, as Postgres does: `pipeline_hourly` counts every ending, and `COUNTED` takes off it those of failed
jobs (the only ones reopened) that ended again. A new way to reopen another state must be added there. Durations are of
every ending. A job open again counts by its ending before until it ends. An interval of an
hour or more reads `pipeline_hourly`. A run's row (list and detail, live or history) carries
`jobs_completed`/`jobs_failed`/`deduplicated_jobs`/`records_skipped`/`records_deduplicated` under
the live list's names and counted as it counts (`queries.RUN_COLUMNS`; history keeps jobs by
outcome, so `history_execution` adds the `SkipJob`-dropped and deduplicated jobs back into
`jobs_completed`, and a live row's counters come from the jobs table through `with_live_counts`; the
console reads them in `ui/src/api/history.ts`, `components/PastRun.tsx`). `GET
/analytics/executions` merges Postgres (open runs and runs ended past the executions watermark,
`source: live`) with ClickHouse (`history`), one cursor across both. **Which store answers for which
run is decided once, before either is read (`_stores`), by what never changes of a run: its creation
and its id.** Postgres has every run created after the watermark and, of those before it, the ones open
or ended within the sync's overlap behind it (a late commit may not be copied yet); their ids go to
ClickHouse as `without`, which answers for all others, a run retried meanwhile included. Never
decide it from two reads compared afterwards: a run that was copied or retried between them was counted
twice or was on no page. The order is `(created_at` to the millisecond`, id)`, ClickHouse's
precision, in both stores (`_live_executions` reads the rest of a millisecond the page ends in; a cursor
compared at Postgres's microseconds left a run on no page). That is the order by creation; `sort=` orders by another value
(`execution_list.sort_value` for Postgres and `queries.RUN_SORTS` for ClickHouse must give the same
number for a run, or a page skips it), and the cursor carries the order, the value its last run was
listed with (never looked up again: it changes) and the time open runs are measured to. Ids go by
their bytes (`by_bytes`), as ClickHouse orders them. `/analytics/executions/counts` adds the counts of both stores, split the same way (200 ids a statement: more are split into ranges of creation, `IDS_ASKED`). Times are sent as text (`queries.at`): older clickhouse-connect
sent a `datetime` to the second. Off: every route is a 404 with the setup hint; a bad range (times
are 1970 to 2298), metric, interval, cursor, state, `triggered_by` or `outcome` a 422 (`_listed`: a
filter naming one of a known few is checked, not answered with an empty list); ClickHouse not
answering a 503, which the proxy passes on (`PASSED_ON`). `/analytics/status` reads Postgres only
(`analytics_sync.sync_status`: watermarks, lag, lease owner, and the sync's last failure, type and
stream, kept on the lease row by `_record_error` and cleared by a tick that copied everything).
Routes are plain `def`, one reader per request (`get_queries` yields a `Queries`, whose first read
connects, and closes it), and no Postgres transaction is open while ClickHouse is asked. Logs
`analytics_query` (debug) / `analytics_query_failed` (type only), metrics
`reflowfy_analytics_query_seconds{query}`, `_query_errors_total{query}`. Tests:
`tests/unit/test_analytics_queries.py`, `test_analytics_routes.py`; E2E
`tests/e2e/test_analytics_api.py`; distributed `tests/e2e_distributed/test_analytics_api.py`.
- Observability: `analytics_sync_start` / `analytics_disabled` at startup, `analytics_sync_lease`,
  `analytics_synced` (per stream, rows), metrics `reflowfy_analytics_rows_synced_total`,
  `_sync_errors_total`, `analytics_lease_freed` (the first tick frees a lease an earlier process on
  this host left, as the dispatch leases are), `_sync_lag_seconds` (all by `stream`; the lease
  holder's alone, read from Postgres after a tick that stopped short, so it keeps growing while the
  schema is broken or ClickHouse refuses), `_rows_dropped_total`. `reflowfy deploy` sends all of it
  from `.env` on every deploy (`HISTORY_VALUES`, `cli/deploy_values.py`; helm starts from the
  chart's defaults each time, so **a new chart value a user sets needs a source**: `CHART_VALUES` or
  `HISTORY_VALUES` in `cli/deploy_values.py`, or the next deploy resets it;
  `test_cli_deploy_values.py` fails for an `.env.template` key with neither). Deploy: Helm
  `clickhouse:` / `analytics:` values (`reflowfy.analytics.env`, secret `<release>-clickhouse`, CA
  mount), compose `clickhouse` service under profile `analytics`; e2e infra `e2e-clickhouse` on 8124.
  Tests: `tests/unit/test_analytics_*.py`, `test_cli_analytics.py`; E2E
  `tests/e2e/test_analytics_history.py`, `tests/e2e/cli/test_analytics_cli.py`
  (`tests/e2e/clickhouse_history.py` reads it back); distributed
  `tests/e2e_distributed/test_analytics_history.py` (each job exactly once, read without `FINAL`,
  also across a manager restart).

## Telemetry (spans and platform metrics in ClickHouse)

Opt-in on top of the analytics history (`TELEMETRY_ENABLED`, `TELEMETRY_DATABASE` = `otel`,
`TELEMETRY_RETENTION_DAYS` = 30). Map: `docs/features/job-traces.toml`.

- **Collector**: the published `otel/opentelemetry-collector-contrib` image (no build of ours) with
  our configuration: `templates/otel-collector.yaml` (scaffold, compose profile `telemetry`) and the
  chart's `templates/otel-collector.yaml` (`telemetry.enabled`, finds pods through the Kubernetes
  API, one replica: two would scrape twice). It asks for a bearer token (`OTLP_TOKEN`; the services
  send `OTEL_EXPORTER_OTLP_HEADERS`), has no batch processor (the exporter batches) and
  `create_schema: false`.

**The image version is pinned in three places and fixes the columns of `analytics/telemetry.py`**:
raise them together (`test_one_collector_version_everywhere`).
- **Tables**: `analytics/telemetry.py`, made by `reflowfy analytics init`; all `IF NOT EXISTS`, no
  version. The history's own schema has versions (`schema.MIGRATIONS`; 2 adds `trace_id`,
  `trace_kept`, `error_trace_ids` to `job_outcomes`): the sync copies nothing until every version is
  applied, naming it (`Status.problems`), so **a new version means upgraded deployments run `init`
  again: say so in the docs**.
- **Grants**: the collector's user needs `INSERT` on `otel.*` and `SELECT(TraceId, Timestamp)` on
  `otel.otel_traces` (the trace-id view reads as the inserting user; without it every trace insert
  fails after storing the spans); the reader `SELECT` on `otel.*`.
- **Reads** (`analytics/telemetry_queries.py`, through `queries.Queries`): `GET
  /analytics/jobs/{id}/trace[?trace_id=]` takes the trace ids from the job row, else from the
  history (`traces`: newest kept first, then the failed runs), and `LIMIT 1 BY SpanId` drops what a
  retried insert stored twice; `GET /analytics/system` gives CPU, memory and dropped log lines per
  process.
- **Console**: `ui/src/components/JobDetail.tsx` draws the trace (`lib/jobSteps.ts` orders the
  spans) and says when it is an earlier run's (`stats.trace_id` is the last run's; only failed runs
  are always kept); `System.tsx` the processes. `useHistory`'s `again` re-reads while spans are on
  their way. Kibana links need `KIBANA_URL` on the API and a data view with ID `reflowfy-logs`. The
  mocks in `mockAnalytics.ts` answer in the routes' own shapes.
- The e2e stacks run the scaffold's configuration merged with `tests/e2e/otel-collector.e2e.yaml`,
  which also copies every span to the mock OTLP receiver. Tests: `tests/e2e/test_telemetry.py`,
  `tests/e2e_distributed/test_telemetry.py`.
