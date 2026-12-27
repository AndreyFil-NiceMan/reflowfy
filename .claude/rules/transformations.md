---
paths:
  - "reflowfy/transformations/**"
  - "reflowfy/execution/*runner*.py"
  - "reflowfy/core/record_steps.py"
  - "reflowfy/**/failed_records.py"
  - "reflowfy/core/async_utils.py"
---

# Transformations, and dropping records and jobs

- **`reflowfy/execution/`** — the per-job core shared by the worker and `reflowfy test`
  (`job_runner.py`, `transformation_runner.py`), and content dedup. (The API's one client for the
  manager's `/run` is `api/run_client.py` `RunClient`: every route shares it and each call names its
  `mode`; `local` makes the manager use `LocalDispatcher`; its result is an `AcceptedRun`. Any new
  call to the manager goes through `api/manager_client.py`.)

## Decorators (the authoring surface)

Two decorators, granularity as a keyword (the same word `api_destination(per_record=True)` uses):
`@transformation` (batch) / `@transformation(per_record=True)` (`transformations/decorators.py`)
and `@destination(per_record=True)` (`destinations/decorators.py`). Both work bare or called; the
name defaults to the function's `__name__` (it is the metric label and must stay unique — the
registry raises on a duplicate). Knobs are keyword-only and the same everywhere: `name`,
`per_record`, `concurrency`, `timeout`, `on_error`; ones that cannot apply raise `TypeError` at
decoration (`concurrency`/`on_error` on a batch step; `concurrency` on a per-record `def`; `timeout` on any
`def`;
`timeout` on a sync router). Typing is `@overload`s on `per_record: Literal[...]`.

- A per-record **`def`** builds a `SyncRecordTransformation` (`transformations/base.py`, a
  `RecordTransformation`): records in order in one `asyncio.to_thread`, every per-record rule
  (None/list/SkipRecord/on_error/contract) via `core/record_steps.call_each_record`; reported
  `mode="per_record"`, `concurrency=None`. A per-record `async def` is the concurrent
  `RecordTransformation` as before.
- **Bare steps.** `define_transformations` may list a decorated class (`[add_tax, mul(factor=2)]`)
  and `define_destination` may return a `RecordDestination` class: `as_transformations` (the
  runner's `resolve()`) / `fan_out.as_destination` build them, so a missing
  required option raises there. `Transformations` is `Sequence[BaseTransformation |
  type[BaseTransformation]]`. Any new consumer of `define_transformations` output must go through
  `as_transformations`.
- **Removed (2026-11), no deprecation period:** `@record_transformation`, `@record_destination`,
  `@source("x")`, `@destination("x")` without `per_record`, `source_registry`/`destination_registry`
  and `reflowfy/sources/decorators.py`. A reusable source/destination config is a plain function;
  `@destination` without `per_record=True` raises `TypeError`. Scaffolding writes plain functions.
- No new job state or metric: a pure API change. Tests: `tests/unit/test_decorator_api.py`.

## Async transformations

A transformation may be a coroutine. The per-job core is async
(`run_job_records_async` / `apply_transformations_iteratively_async`) and the worker awaits it on
its own event loop; the sync `run_job_records` that
`reflowfy test` calls drives the same coroutine through
`core/async_utils.run_coroutine_sync` (one loop per job; on a helper thread when a loop is
already running, e.g. inside FastAPI). Three kinds of step, freely mixed in one chain:

- **sync** (`apply`): run in `asyncio.to_thread`, as are `source.fetch`, `define_transformations`
  and `define_destination`. The loop must stay free: a blocked loop starves aiokafka's heartbeat,
  the group rebalances and the job runs twice.
- **async** (`AsyncTransformation.apply_async`, or `@transformation` on an `async def`): awaited.
  `AsyncTransformation.apply` still works for sync callers. It is a separate method name
  because overriding sync `apply` with an `async def` is an LSP error.
- **per_record** (`RecordTransformation.apply_record`, or `@transformation(per_record=True,
  concurrency=, timeout=, on_error=)` on an `async def f(record, params) -> record | list[record] | None`;
  on a plain `def` it is `SyncRecordTransformation`, records in order in one thread, see
  "Decorators"): every record
  awaited, `concurrency` at a time (default `TRANSFORM_CONCURRENCY`, 16) by a fixed pool of
  workers, not a task per record. Order is kept, `None` drops the record, the first failure
  cancels the rest and raises `TransformationError` with the exact `culprit_index` (via
  `RecordFailure`) — or, with `on_error="skip"`, drops that record instead (see "Dropping a
  record") — `SkipJob` from any record drops the job, and `raise SkipRecord("why")`
  drops just that record *with* a reason (see below). It must return **one record (a `dict`,
  so `Record`/`TypedRecord`), a `list` of records, or `None`**. A list replaces the record
  in place with those records (one in, many out: explode an order into its items; `[]` drops
  it like `None`; `records_out` counts them all), and `validate_steps` reads `-> List[X]` /
  `-> X | List[X] | None` as record type `X`. A tuple, string, scalar or a list holding a
  non-dict fails the job with `record N: RecordContractError: returned tuple; a per-record
  step returns a record, a list of records, or None` (`returned list with str at position 2;
  …` for a bad element) — a contract error, so `on_error="skip"` does not hide it. (Until
  2026-11 a list failed the job too; the type checker still sees `Sequence[Mapping]` in
  `RecordTransformFn`, so `-> List[TaxedOrder]` type-checks.) Subclass it for a client shared by
  the step's records: `setup()` / `teardown()` run once around them. An `httpx.AsyncClient`
  costs ~40 ms of CPU to build, so one per record is slow *and* stalls the loop.

Steps stay sequential (re-resolution reads what earlier steps wrote to `runtime_params`), and the
concurrent records of one step share `runtime_params`: read it, don't write it. Retries and rate
limits on remote calls are the author's job; the framework only caps concurrency and the
per-record timeout. Don't keep async clients at module level: `reflowfy test` and local mode use
a new loop per job. A source may be async too: `AsyncSource.fetch_async` (see "Custom sources").

**Async pipeline hooks.** `define_transformations`, `define_destination` and
`should_apply_transformation` may be `async def`: `core/async_utils.call_hook` awaits a
coroutine function and runs anything else in a thread (and awaits an awaitable a sync
wrapper returns), at every call site — the transformation runner, `job_runner`, the
worker's re-resolution after dedup, and `get_transformation_names` (`call_hook_sync`). The base
signatures return `X | Awaitable[X]` so an async override type-checks. The other hooks
(`SYNC_ONLY_HOOKS`: `define_source`, `define_jobs`, `define_parameters`,
`define_rate_limit`, `on_execution_*`) are called synchronously, so `PipelineMeta` raises
`TypeError` at class definition for an `async def` one. Before this an async
`should_apply_transformation` returning False was ignored (`bool` of a coroutine is True)
and the other two failed with unrelated `TypeError`s. Tests:
`tests/unit/test_source_and_hook_contracts.py`; E2E `tests/e2e/test_streaming_source.py`.

**Blocking.** A `timeout` (per record, or for the whole batch of an `async def`) only ends an
`await`. `LoopWatch` (`core/async_utils.py`) measures how long the event loop stood still during
each async step (up to 20 ms long per hold; under 0.1 s not counted; busy Python threads of the
process look the same, and the message says so). A second in all, or half the step's own `timeout`,
logs the warning `step_blocks_event_loop` and puts `blocked_ms` on the step in `stats.steps` (a
failed step has only the log line): the records beside the blocking one time out in its place. An
`AsyncTransformation` subclass has no `timeout` knob (the attribute may be its client's). Map:
`docs/features/step-timeout.toml`.

Observability: `AppliedStep.mode` / `.concurrency` (worker debug log, `reflowfy test -v`);
per-step durations stay in `JobStats.transformation_times`. Running a step async adds no job
state or metric: its outcomes are the existing ones (the one new counter is for `SkipRecord`, see
"Dropping a record"). Tests: `tests/unit/test_async_transformations.py`,
`tests/e2e/test_async_transform.py` (the mock API counts lookups in flight),
`tests/e2e_distributed/test_async_pipelines.py` (`dist_async`, per-job peak from the sink).

## Authoring transformations: options and `should_apply_transformation`

**Options.** A `@transformation` function's parameters after
`(records|record, runtime_params)` are options, given as keyword arguments when the step is
built and passed to every call: `def multiply(records, params, *, factor)` is used as
`multiply(factor=2)`. The constructor binds them against the function's signature
(`inspect.signature(...).bind`, signature taken once at decoration), so an unknown or missing
option raises `TypeError` naming the transformation inside `define_transformations`, not
mid-job; they are kept on the instance as `.options`. `TransformFn` is
`Callable[Concatenate[Any, Any, ...], Any]` (the per-record one returns `X | Awaitable[X]` with X =
`Mapping | Sequence[Mapping] | None`, `Mapping` so a TypedDict return is accepted): it still
rejects a function with fewer than two positional parameters, and admits the options.
`validate_steps` keeps reading the function's return annotation (`decorated_function`).

**`should_apply_transformation(transformation, runtime_params, records)`** (a pipeline method,
default yes) is asked before each step, in a thread like other sync user code, with the records
as they are at that point. A declined step keeps its position — it counts as applied, so
re-resolution never offers it again (append-only rule, enforced: a re-resolution that drops or
renames a step that already ran fails the job with a `TransformationError`) — and is reported as an
`AppliedStep`
with `mode="skipped"` (`SKIPPED_MODE`), `records_in == records_out`, `duration` = the hook's
time; it is not run and not validated. The hook is not called at all when the pipeline does
not override it (no thread hop). None fails the job, it is not a no. If it raises, the job fails
with a `TransformationError`
naming the step ("should_apply_transformation raised KeyError: …"); `SkipJob` drops the job.
Observability: info log `transform_declined` from the runner (so the worker and
`reflowfy test` both have it), the worker's existing `transform_applied` debug line with
`mode=skipped`, `reflowfy test` prints `– <step>  not applied (should_apply_transformation
declined it)` at any verbosity and `"mode"` per step in `--json`. No job state or metric: the
job's outcome is unchanged. Tests: `tests/unit/test_transformation_authoring.py`.

## Dropping a record

`raise SkipRecord("why")` inside a per-record transformation drops that one record; the job goes
on. Returning `None` drops it silently (a filter); `SkipRecord` keeps the reason. The step
returns its skips beside its records (`RecordTransformation.apply_records` → `RecordResults`), so
nothing is stored on the shared transformation instance. Raised from a sync or whole-batch async
step it fails the job saying to use `@transformation(per_record=True)` (there is no "current record"
there). `@transformation(per_record=True, on_error="skip")` (subclass form: `on_error = "skip"` class
attribute, checked at class definition; the decorator checks its value at decoration) drops a
record whose call raised — a timeout included — through the same path, reason
`type(exc).__name__` (never the message: it can carry record values, and reasons are counted),
the same semantics as `@destination(per_record=True)`'s `on_error`. `"fail"` is the default; `SkipJob` and
`SkipRecord` keep their meaning either way, and a wrong return type still fails. Observability:
`AppliedStep.skip_reasons`; the worker logs `Job <id>: <step> skipped N
records ('reason' xN, …)`, stores `records_skipped` and `record_skip_reasons` in the job's
`stats`, and counts `reflowfy_records_skipped_total{pipeline, transformation}` — a new counter,
because a record outcome has no place on the per-job `jobs_processed_total` and adding a label to
`records_processed_total` would break its existing series. Reasons are counted, so they must be
short fixed phrases: at most 20 distinct per step (the rest go to "(other reasons)"), 200
characters each. `reflowfy test` shows them too (`--json`: `records_skipped` and `skip_reasons` per step).
**`extra=` on both** (`SkipRecord("why", extra={"user_id": 7})`, `SkipJob("why", extra={...})`,
keyword-only, kept as `.extra`): the place for per-record values the counted reason must not
hold. A `SkipRecord` with `extra` also logs a `record_skipped` info line of its own
(`log_record_skipped` in `core/record_steps.py`, called from `call_each_record`: fields
`transformation`, `record_index`, `skip_reason` + the
extras, inside the job's `log_context`); without `extra` nothing changes (no per-record volume).
A `SkipJob`'s extras ride on `runtime_params["skip_extra"]` (reserved, like `skip_reason`) to the
worker's and `reflowfy test`'s `job_dropped` line. `skip_log_extra` merges them: framework
fields keep their names, and a user key that clashes with one or with a `LogRecord` attribute
(`message`, `name`…, which would make the log call raise and fail the job) becomes
`labels.<key>`. Logs only — not in `stats`, not a metric label. Tests:
`tests/unit/test_skip_extra_logging.py`. `reflowfy test` also logs both skips with the worker's
events (`records_skipped`, `job_dropped`, plus `jobs_dropped` in `--json`), so
`LOG_DESTINATION=elastic` ships them from a CLI run as `service.name: cli`. That works because
`ElasticLogHandler` registers `close()` with `atexit` itself and drains its queue there: left to
`logging.shutdown`, urllib3's own exit hooks emptied the client's pool first and a short process
shipped nothing.

## Setting failed records aside (`record_key`, `on_error="keep"`)

`on_error="keep"` on a per-record transformation: a record whose call raised is stored, the job
sends the others and completes, and `POST /executions/{id}/retry-failed-records` runs only those
again. `record_key = "order_id"` on the pipeline (looked up under `data` too, dots allowed) puts
`(order_id 123)` beside the record's position in every step error, log line and job row. User page:
reflowfy-docs `docs/operations/failed-records.md`.

- **A kept record is the one that was fetched**, so running it again runs the whole chain.
  `execution/kept_records.py` `Lineage` follows records from step to step (by object identity
  through a batch step); a batch step that makes new records, or changes them or `runtime_params` (it may add one up into another, or
  into a total), ends that. (Allowing a change as long as no record was left out lost records in
  three reviews: it cannot be told.) A later failure then
  fails the job, saying so (`UNTRACED`; `LATE` for a step `define_transformations` listed only after the first one ran).
  With the record goes all that came of it: its exploded siblings and the `start_pipeline` requests
  made while working on it (`start_buffer.tracking_records`).
- **The job fails instead** when all its records failed (a `SkipJob` after that does not hide it),
  more than `MAX_KEPT_PER_JOB` (100) did, or `worker/failed_records.check_room` refuses (1 MiB a
  job; 10 000 records or 100 MiB a run; not JSON) — asked before the send. The limits are the
  job's: over all its steps, and for a job sent in slices over all of them (`stored_so_far`), whose
  last slice tells that every record failed. A `RecordContractError` is a bug, never kept.
- **Stored in the commit that finishes the job** (`JobStore._write_job_row`; per slice in a parked
  job): table `failed_records`, PK `(job_id, position)`, contents deferred. A job dropped with `SkipJob` stores them too. One that fails, is retried by `job_retry` or
  waits for another's records calls `JobStats.forget_kept()`: it runs again whole.
  `executions.records_failed` counts the waiting ones; `records_in` leaves them out (the job that
  runs them again counts them).
- A `SkipJob` from the `keep` step itself takes its failed records along (`SkipJob.step_failures`).
- The new job has its original's params, whole `pushed_records` included: which pushed value fetched
  a failed record is not known, and guessing by `record_key` sent wrong ones.
- **The retry** (`reflow_manager/failed_records.py`) locks the execution row, copies each original
  job with a `StaticSource` of its records (`literal`: data, never templates), at most
  `MAX_RETRIED` (1000) a call, and reopens the run in the same commit. One that fails again is set aside again;
  when it is alone in its job, that job fails and `/retry-failed` runs it. 409 while paused or
  planning.
- **A retry job cancelled before it sent anything gives its records back** (`store/failed_rows.py`),
  in the commit that cancels it. Three writers cancel a job, and each does it: `JobManager._cancel_unstarted`,
  the worker's `_write_job_row` (rate stop) and `_wait_for_other_job`. One that had sent some does not:
  `parked_sent` does not tell (0 again once a job goes whole after a slice, moved on over records other jobs sent); `none_sent()` does, but for a send that failed half way (counted 0).
  What failed again in it goes first (`drop_stored_by_retry`), or it would wait twice. So that no other job
  takes those meanwhile, `retry_failed_records` leaves them out (`held`, 409) until that job has sent some. Held by a job whose worker died in a run that ended: that 409 opens the run, so its loop takes the job back.
- **All runs share `FAILED_RECORDS_MAX_MB`** (worker, 1024; 0: none): `size_bytes` of the rows whose
  `record` is still there, but for those a retry sent already. A retry job is not held to it, or a full
  limit could never be emptied. Read before the send without a lock: jobs ending together can pass it.
- **A record that fails again has two rows with contents** (`forget_sent` deletes the old one's), on purpose.
  Emptying the old one as the new one is stored needs to know which it is, which a `record_type` check,
  a hook that writes to records, and a job turned whole half way each hide: every try lost or repeated some.
- **Contents are deleted as the run ends** (`end_execution` → `failed_rows.forget_sent`) for those whose
  retry job completed or was deduplicated: `record` becomes NULL and that job's payload loses its
  records. Not when the retry failed: `/retry-failed` and a cancel after it still need them. The rows
  stay until the run is purged.
- A frozen fixture step (`--freeze-step`) saves which record each of its output came from
  (`step_origins`, through `StepWatcher.ran`), else a replay could keep nothing after it.
- Not in ClickHouse (that needs a schema version) and not for destinations. The retention sweep
  treats a run with waiting records like one with failed jobs. **Manager and workers must both know
  it**: an old worker refuses `"keep"` when it imports the pipeline.
- Observability: `record_failed` (warning, per record), `failed_records_requeued`, `failed_records_returned`, `failed_records_held`; `records_failed`
  in the job's stats and per step; `reflowfy_records_failed_total{pipeline, transformation}`. Map:
  `docs/features/failed-records.toml`; tests `tests/unit/test_failed_records.py`,
  `test_failed_records_local.py`, E2E and distributed `test_failed_records.py`.

## Dropping a job

`raise SkipJob("why")` from `source.fetch`, a transformation, `define_transformations`
or `define_destination` to drop the current job: `run_job_records` catches it and
returns the same empty-slice tuple an empty fetch does, so every caller (worker,
`reflowfy test`) treats it as a no-op — no destination write, no
failure. It subclasses `PipelineError`, so `pipeline_step` passes it through
untouched; `transformation_runner` re-raises it instead of wrapping it in a
`TransformationError`. An empty reason is stored as "no reason given". The job records as
`completed` with 0 records — there is no
separate `skipped` state. A job whose fetch simply returns nothing already behaved
this way. `define_source`/`define_jobs` run manager-side and are NOT covered.

Observability: the reason rides back on `runtime_params["skip_reason"]` (a reserved
key on `RuntimeParams`) rather than a 5th return value. The worker logs
`Job <id>: dropped by pipeline (<reason>)` inside the job's `log_context`
(execution_id/job_id/pipeline_name bound), stores `skip_reason` in the job's `stats`
JSON, and counts it as `reflowfy_jobs_processed_total{status="skipped"}` — so a drop
is not silently indistinguishable from an ordinary completed job. `reflowfy test`
logs the same reason.

**Skips before the drop are kept.** A drop still returns the steps that ran before it
(`run_job_records` → `([], [], applied, None)`; the runner hangs them on
`SkipJob.applied_steps`, and a per-record step cut short by a sibling record's `SkipJob`
contributes the `SkipRecord`s already finished via `SkipJob.step_skip_reasons`). So a
`SkipRecord` followed by a `SkipJob` logs `records_skipped` *then* `job_dropped`, and the
job's stats carry both `record_skip_reasons` and `skip_reason`. Until 2026-11 the drop
discarded the steps and only `job_dropped` appeared. Tests: `tests/unit/test_skip_job.py`.
