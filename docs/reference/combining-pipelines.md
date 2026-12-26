# Combining pipelines

Reflowfy has four built-in ways for one pipeline to trigger another, plus scheduling and shared building blocks. Each differs in who asks, when the child starts, and what it receives.

| Mechanism | Called from | Child starts | Child receives | Parent affected by child failure? |
| --- | --- | --- | --- | --- |
| `start_pipeline(name, records=, params=, rate_limit=)` | A transformation or `define_destination` | After the asking job succeeds | `records` for a `PushPipeline`, or `params` for any pipeline | No. The child is marked `failed`. |
| `pipeline_destination(name, params=, rate_limit=)` | `define_destination`, `fan_out`, or a per-record router | After the job succeeds (same commit) | The records the job sends, as pushed input | No |
| Bare `PushPipeline` class returned from `define_destination` | `define_destination` | Same as `pipeline_destination(cls.name)` | The records the job sends | No |
| `run_pipeline(name, params, ...)` | `on_execution_complete`, `on_execution_failed`, `on_execution_cancelled` (or any manager-side code) | Right away, in its own thread | Params only | No. The hook cannot change the parent's state. |
| `ScheduledRun` / `/dlq/schedule` | Declared on the class, or via the API | At the cron time or due time | Fixed params | Not applicable |

## `start_pipeline`: ask for a child run from inside a job

`start_pipeline(name, *, records=None, params=None, rate_limit=None)` from a transformation or `define_destination` requests a run of another pipeline once this job succeeds. The parent's params are not passed on.

- **Checked at the call:** target registered (project discovery runs once if not); push vs not (`records` only for a `PushPipeline`, `params` for the rest); `records` not nested in `params`; params JSON and valid for the target; records non-empty and JSON; at most `PIPELINE_START_MAX_RECORDS` (10,000) records per run per job; chain no deeper than `PIPELINE_START_MAX_DEPTH` (10). A failed check raises `PipelineStartError` (a `PipelineError` and `ValueError`, never retried).
- **Buffered per job:** requests with the same target, params and rate limit merge into one run with records concatenated. A retried or `on_error="skip"`ped call asks once. Requests made inside `define_destination` are dropped before dedup re-resolves it.
- **Saved with the job:** the request is written as a `pipeline_starts` row in the same transaction that marks the job `completed`, with a deterministic child execution id, so a job run twice starts each child once. A failed, dropped (`SkipJob`) or fully deduplicated job starts nothing.
- **Started by the manager:** the start poller (`PIPELINE_START_POLL_SECONDS`, default 2) claims pending rows with `SKIP LOCKED`, stages and starts the child. A child that cannot start is marked `failed` with an error; the parent job is untouched.
- **Lineage:** the child records `parent_execution_id` and `depth`; the worker sees `metadata["pipeline_depth"]`. `/executions/{id}/stats` shows `depth` and `child_pipelines` (counts and the first 100 runs with their states).

## `pipeline_destination`: a pipeline as a destination

The records a job sends become the pushed input of a run of another `PushPipeline`.

- Build it in `define_destination`: `pipeline_destination("enrich_orders", params={...}, rate_limit=...)`. The target is checked there.
- Returning the bare `PushPipeline` class (alone or in a list) is the same as `pipeline_destination(cls.name)`.
- Works inside `fan_out`, inside a list with other destinations, and from a `@destination(per_record=True)` router. Records routed to the same target and params group into one run.
- `send` adds a start request through the same limits and the same commit as `start_pipeline`; `health_check` is always true; its identity for dedup is `{pipeline, params}`.
- Example fan-out: `[by_region, pipeline_destination("audit")]` writes each record where the router chooses and also starts the audit run.

## `run_pipeline`: chain after an execution ends

`from reflowfy import run_pipeline`, then `run_pipeline(name, params, parent_execution_id=None, rate_limit=None, execution_id=None, mode=None)`. It validates like `/run`, creates the execution, and plans and dispatches it in its own thread, returning the new id at once. Called from a hook it records the hook's execution as `parent_execution_id`.

- Use it in `on_execution_complete` to run a follow-up pipeline, or in `on_execution_failed` to launch a repair or alert pipeline.
- Hooks fire once per execution end, so a chained run starts once. A lost hook is never re-run after it was claimed.
- It lives on the manager, so `reflowfy test` does not run it.

## `PushPipeline`: the pipeline built to be a child

An `AbstractPipeline` pulls records from its source. A `PushPipeline` has them pushed in: the `/run` body is `{"records": [...]}` (any JSON objects).

| Aspect | Behavior |
| --- | --- |
| `records_per_job` | Default 100. Each job gets that many records. |
| No `define_source` | Each job's records travel as its data (a `StaticSource`). The worker sets `runtime_params["pushed_records"]` to a deep copy of the job's share. |
| With `define_source` | The pushed records say what to fetch. `define_source(records, runtime_params)` is called once per job with its share of them, as pushed: whole (`r["data"]["id"]`) from another pipeline's `pipeline_destination`. `records_per_job = 1` makes that one call per record. The form up to 1.2.0, `define_source(runtime_params)`, still runs. |
| `define_jobs` overridden | You own planning and read `params["records"]`. |
| Validation | `records` must be a non-empty list. Do not declare it in `define_parameters`. |
| Hooks that see it | Only `define_jobs` reads `records`. No job receives it. |
| Scaffold | `reflowfy new pipeline <name> --push` |

PushPipeline replaced the old `IdBasedPipeline` on 2026-12-08, with no alias: `input_ids` is now `records`, `current_ids` is `pushed_records`, `ids_batch_size` is `records_per_job`.

## Combining inside one pipeline

| Pattern | How |
| --- | --- |
| Chain of steps | List several transformations; mix sync, async, per-record and batch freely. |
| Many jobs, different params | `define_jobs` yields `job(records, tenant=...)` per job. |
| Several sources in one plan | `define_jobs` yields a mix of record lists and different `BaseSource` objects. |
| Every record to several places | `define_destination` returns a list or `fan_out(...)`. |
| Each record to a different place | `@destination(per_record=True)` router, optionally combined in `fan_out`. |
| Optional side destinations | `fan_out(main, side, optional=[side])`. |
| Step toggled by data | `should_apply_transformation`. |

## Patterns that need no special API

These follow from the destinations above rather than from a dedicated feature: an `api_destination` pointed at another pipeline's `/pipelines/<name>/run` route, a `kafka_destination` feeding a topic another system consumes, and an external orchestrator calling `/run` for each stage and polling `/executions/{id}/stats`. They give no parent/child lineage, no shared transaction and no depth limit, unlike `start_pipeline` and `pipeline_destination`.
