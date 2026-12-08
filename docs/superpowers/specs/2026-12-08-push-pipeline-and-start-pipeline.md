# PushPipeline and start_pipeline

Status: implemented (2026-12-08). The E2E tests (tests/e2e/test_start_pipeline.py) and the distributed + chaos tests (tests/e2e_distributed/test_start_pipelines.py) were written but not run in the build container (no Docker); the nightly E2E workflow runs both.

## Goal

1. Replace the ID-shaped `IdBasedPipeline` with **`PushPipeline`**: a pipeline whose input is a
   list of any JSON-serializable objects — **records** — pushed to it by the caller, instead of
   records it pulls from a source.
2. Send a job's records to another pipeline, two ways sharing one mechanism:
   - **`pipeline_destination(...)`** — returned from `define_destination`: the job's final
     records become a `PushPipeline`'s pushed records. The normal way.
   - **`start_pipeline(...)`** — called from a transformation or `define_destination`: start a
     `PushPipeline` with any records, or a plain `AbstractPipeline` with params only.

Push vs pull is the whole distinction: an `AbstractPipeline` pulls its records from its source; a
`PushPipeline` has them pushed in, by a user calling `/run` or by another pipeline calling
`start_pipeline`.

## Decisions

| # | Question | Decision |
|---|---|---|
| 1 | Does a child inherit the parent's params? | No. Only the `params` passed to `start_pipeline`, validated, defaults applied. |
| 2 | Start children when the parent job fails? | No. Only after the parent job succeeds. |
| 3 | Keep `IdBasedPipeline` as an alias? | No. Removed outright in step 1, with `input_ids`/`current_ids`/`current_id`/`ids_batch_size` (the framework has no external users yet). |
| 4 | Limits | 10 000 records per `(target, params)` group per job; chain depth 10. Both env-configurable. |
| 5 | Large payloads | Records travel inline (Postgres JSON, Kafka message). The cap is the guard; anything bigger belongs on a Kafka topic + source. |
| 6 | `reflowfy.testing.run_pipeline(records=...)` on a `PushPipeline` | Means the pushed input. |
| 7 | Where may `start_pipeline` be called? | Transformations and `define_destination`. Lifecycle hooks later. |
| 8 | Destination vs function | Both: `pipeline_destination` (records → PushPipeline) and `start_pipeline` (anything else). Same buffer, same commit. |
| 9 | `records_per_job` default | 100 (was `ids_batch_size = 1`). |
| 10 | `enable_duplicate_jobs` | Renamed `enable_duplicate_records` — dedup is per record, not per job. Old name removed, no alias. |

## Step 0 — `enable_duplicate_jobs` → `enable_duplicate_records`

The setting has been per-record content dedup since the worker-side rewrite; the name still
says "jobs". Rename it everywhere, old name removed (no users yet, as decision 3):

- `AbstractPipeline.enable_duplicate_records` class attribute and `__init__` kwarg
  (`core/abstract_pipeline.py`), its `dedup_key` check message and `to_dict()` key.
- Manager: `/run` request body (`reflow_manager/schemas.py`), the query parameter in `app.py`,
  `ReflowManager.run_pipeline_jobs` / `PipelineRunner` arguments.
- Comments/docstrings in worker, destinations, store, observability.
- Tests (`tests/unit`, `tests/e2e`, `tests/e2e_distributed`), `README.md`, CLAUDE.md,
  `docs/TESTING_PIPELINES.md`, and `docs/enable_duplicate_jobs.md` →
  `docs/enable_duplicate_records.md`. Dated specs/plans under `docs/superpowers/` stay as
  written (history).
- Unchanged: the payload flag `dedup_check`, the `processed_records` table, the
  `records_deduplicated` stats field and `reflowfy_records_deduplicated_total` metric.
- `pipeline_destination`'s dedup (step 2) is described with the new name.

Pure rename: no new state, stats or metric. Done first, as its own small PR, so the
`PushPipeline` diff does not carry it.

## Step 1 — `PushPipeline`

```python
class EnrichOrders(PushPipeline[EnrichParams]):
    name = "enrich_orders"
    records_per_job = 100

    def define_transformations(self, records, params): ...
    def define_destination(self, records, params): ...
```

- `/run` body: `{"records": [...], ...params}`. `records` is required and must be a non-empty list.
- **Default (no `define_source`)**: the pushed records are split into jobs of `records_per_job`
  (default **100**; a pipeline that fetches per record sets it to 1), and each job's records go straight to the
  transformations, no fetch (today's "`define_source` returns a list" case, now the default).
- **With `define_source(params)`**: the pushed records are keys; the job's slice is
  `params["pushed_records"]` and the hook returns a source to fetch with them.
- Overriding `define_jobs` still owns the planning; it reads the whole list from
  `params["records"]`, which no job receives (`execution_only_params = ("records",)`).

| Today | New |
|---|---|
| `IdBasedPipeline` | `PushPipeline` |
| `input_ids` | `records` |
| `current_ids` / `current_id` | `pushed_records` (no single-record shortcut) |
| `ids_batch_size` | `records_per_job` |
| `to_dict()["type"] == "id_based"` | `"push"` |

Touches: `core/id_based_pipeline.py` → `core/push_pipeline.py`; `RuntimeParams` (reserved
`records`, `pushed_records`); `execution/content_dedup.py` `_SLICE_PARAMS`; `sources/api.py`
(`id_based_api_source` reads `pushed_records`); `api/routes.py`; `cli/commands/test.py`;
`testing/runner.py`; scaffolding templates; the 13 pipelines/tests using `IdBasedPipeline`
(`pipelines/`, `tests/e2e`, `tests/e2e_distributed`); CLAUDE.md and docs. No existing pipeline
declares its own `records` param.

Observability: a pure API change — no new state, stats field or metric.

## Step 2 — `start_pipeline` and `pipeline_destination`

Both only append a request to the job's buffer; the buffer is committed when the job succeeds
(below). They differ only in what they append.

### `pipeline_destination`

```python
def define_destination(self, records, params):
    return pipeline_destination("enrich_orders", params={"region": "eu"})

# alongside other destinations
return fan_out(kafka_destination(topic="orders"), pipeline_destination("enrich_orders"))

# per record
@destination(per_record=True)
def by_type(record, params):
    return pipeline_destination("enrich_vip" if record["vip"] else "enrich_regular")
```

- `pipeline_destination(pipeline, *, params=None, rate_limit=None)` → a `BaseDestination`.
  Returning a `PushPipeline` class bare (`return EnrichOrders`) is shorthand for
  `pipeline_destination(EnrichOrders.name)`.
- The records it is sent (after transformations, after dedup) become the child's pushed records.
  The target must be a `PushPipeline`; a plain `AbstractPipeline` fails at construction.
- `send` appends to the buffer; it never starts anything itself, so in a `fan_out` whose other
  destination fails, nothing starts and the job's retry does not start it twice. `send` cannot
  fail on I/O, so its retries are moot. `health_check` is always healthy.
- `identity_config()` = `(target, params)`, so content dedup (`enable_duplicate_records = False`) keeps a record from going to the same pipeline twice. `_group_key` groups records routed to
  the same target+params into one request.
- Validation (target registered, params valid) runs at construction, i.e. in
  `define_destination` / routing — the same messages as `start_pipeline`.

### `start_pipeline`

```python
start_pipeline(
    pipeline: str,
    *,
    records: list[Any] | None = None,
    params: dict | None = None,
    rate_limit: int | None = None,
) -> None
```

### Checked at call time (the job fails there, with a message naming the problem)

- The target is registered.
- Records vs target type:

  | Target | `records=` given | not given |
  |---|---|---|
  | `PushPipeline` | ok | error: requires records |
  | `AbstractPipeline` | error: no records input, pass params only | ok |

- `params` pass the target's `validate_parameters` (defaults applied).
- Records are JSON-serializable; an error names the position, never the content.
- The per-group cap and the depth limit.
- Called inside a job; anywhere else raises a clear error.

### How it runs

1. **Collect.** Calls append to a per-job buffer held in a `ContextVar` (the `count_retries`
   pattern), so the job's tasks and threads share it. Every attempt starts with an empty buffer:
   step retries, `job_retry` and lease re-runs cannot duplicate.
2. **Commit.** After the destination send succeeds, and while the worker still owns the job
   (`_owned`), the worker inserts the buffer into `pipeline_starts`. A failed job, or one dropped
   by `SkipJob`, writes nothing. A `deduplicated` job (nothing sent) still commits: its
   transformations ran and asked for the starts.
3. **Group.** Calls of one job with the same `(target, params)` become one row, records
   concatenated in call order. Different params → different rows.
4. **Start.** A manager poller claims pending rows (`FOR UPDATE SKIP LOCKED`), calls
   `start.stage_execution` in the same transaction and marks the row `started`, then
   `start_in_background` after commit — the DLQ / cron scheduler pattern.
5. **Idempotent.** `execution_id = uuid5(parent_job_id, target, params hash)` is the table's
   primary key: a second insert of the same request is a no-op.
6. **Lineage.** The child gets `parent_execution_id` and `depth = parent.depth + 1`.
7. **Local mode** uses the same table and poller: one code path.

### Schema (draft)

`pipeline_starts(execution_id PK, parent_execution_id, parent_job_id, pipeline_name, params JSON,
records JSON, rate_limit, depth, status, error, created_at, started_at)`; status constants
`pending | started | failed` in `store/states.py`. New column `executions.depth INT NOT NULL
DEFAULT 0`.

A start that fails on the manager (e.g. the pipeline was removed by a deploy) marks the row
`failed` with the error and logs `pipeline_start_failed`; the parent is unaffected.

### Observability

- Logs: `pipeline_start_requested` (worker, debug), `pipelines_started` (worker, info: targets and
  record counts, never record contents), `pipeline_started` / `pipeline_start_failed` (manager).
- Job stats: `started_pipelines: {"enrich_orders": {"runs": 1, "records": 12}}`.
- Metric: `reflowfy_pipeline_starts_total{pipeline, target, status}` — new, since a start is not a
  job outcome; all labels are pipeline names or fixed states.
- API: `/executions/{id}/stats` lists children (id, pipeline, state); a child shows
  `parent_execution_id`. `records`/`params` in `pipeline_starts` rows go through `public_row`.

### CLI and testing

- `reflowfy test`: prints `→ would start enrich_orders (12 records)` for both forms, starts nothing;
  `--json` carries `started_pipelines`.
- `reflowfy.testing.run_pipeline(...)` returns `result.started_pipelines` (the requests) to assert on.

### Tests

- Unit: buffer reset per attempt; commit only on success / ownership; grouping; deterministic ids;
  each validation error; depth limit; poller transaction (crash after insert, two pollers);
  redaction.
- E2E local: A starts PushPipeline B with records and plain pipeline C with params; each runs
  exactly once.
- Distributed + chaos: kill the worker between send and commit; kill the manager mid-poll.

## Order of work

0. Step 0: `enable_duplicate_records` rename (one small PR).
1. Step 1: `PushPipeline` rename + migration (one PR).
2. Step 2 core: buffer, table, poller, validation, `start_pipeline`.
3. `pipeline_destination` (+ bare-class shorthand, fan_out / per-record routing tests).
4. Step 2 surfaces: CLI preview, `reflowfy.testing`, stats route, docs, E2E.

## Decided while building

- The poller is its own `PeriodicTask` (`reflow_manager/start_poller.py`), every
  `PIPELINE_START_POLL_SECONDS` (2 s): the DLQ's default interval is 15 minutes.
- A `fan_out` whose optional destination failed still completes the job, so its starts commit.
- A job whose records were all deduplicated starts nothing (its children were started by the
  job that sent the records first); a partly deduplicated job keeps its starts.
- Requests of concurrent per-record steps merge in completion order, not record order.
- Each attempt of a retried step has its own buffer, kept only if the attempt succeeds, so
  retries and `on_error="skip"` never duplicate a request.
- A child that cannot start once the parent committed (pipeline gone from the manager, params
  no longer valid) is a `failed` `pipeline_starts` row with the error; the parent job stays
  `completed`.

## Out of scope

- Appending records to one running execution instead of a child run per parent job.
- `start_pipeline` in lifecycle hooks / replacing the hook-side `run_pipeline`.
- Renaming `runtime_params` / `RuntimeParams` (considered: `params`, `execution_params`; deferred —
  ~2 500 occurrences, DB columns, and the dict is per job, not per execution).
