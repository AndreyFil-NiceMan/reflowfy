# Chaining Pipelines

> Online: https://reflowfy.dev/operations/chaining

One pipeline can start another. Pick the mechanism by **who asks** and **what the child receives**:

| Mechanism | Called from | Child starts | Child receives |
|-----------|-------------|--------------|----------------|
| `start_pipeline(name, records=, params=, rate_limit=)` | a transformation or `define_destination` | after the asking job succeeds | `records` for a `PushPipeline`, or `params` for any pipeline |
| `pipeline_destination(name, params=, rate_limit=)` | `define_destination`, `fan_out`, a per-record router | after the job succeeds | the records the job sends, as pushed input |
| a bare `PushPipeline` class returned from `define_destination` | `define_destination` | same as `pipeline_destination(cls.name)` | the records the job sends |
| `run_pipeline(name, params)` | lifecycle hooks (`on_execution_*`) | right away, in its own thread | params only |
| `schedules = [ScheduledRun(...)]` | the class | at the cron time | fixed params (see [Scheduling](./scheduling.md)) |

A child's failure never fails the parent. A child that cannot start is recorded as `failed` with an error, and the parent job is not affected.

## `start_pipeline`: a child per job

Call `start_pipeline` from a transformation or from `define_destination` to ask for a run of another pipeline **once this job succeeds**:

```python
from reflowfy import Records, start_pipeline, transformation


@transformation
def flag_big_orders(records: Records, runtime_params) -> Records:
    big = [r["data"] for r in records if r["data"]["amount"] > 1000]
    if big:
        start_pipeline("review_orders", records=big)   # a PushPipeline: records in
    start_pipeline("refresh_cache", params={"region": "eu"})  # any pipeline: params in
    return records
```

- Use `records=` for a [`PushPipeline`](../core-concepts/pipelines/push-pipeline.md) target, and `params=` for any other pipeline. The parent's params are **not** passed on.
- `rate_limit=` sets the child run's rate (jobs per minute).

### Checked at the call

The request is validated where you make it, so a mistake fails the job with a clear `PipelineStartError` instead of a child that fails later:

- the target is registered;
- `records=` only for a `PushPipeline`, and not hidden inside `params`;
- `params` are JSON and valid for the target (as a `/run` request would be validated);
- records are a non-empty list of JSON values (the error names the position, never the value);
- at most `PIPELINE_START_MAX_RECORDS` (default **10 000**) records per child run per job;
- the chain is no deeper than `PIPELINE_START_MAX_DEPTH` (default **10**).

`PipelineStartError` is a `ValueError`, so it is never retried.

### Once per successful job

- Requests made in one job with the same target, params and rate limit become **one** run; their records are concatenated.
- The requests are saved in the same database transaction that marks the job `completed`, so a job that runs twice (a redelivery, a retry) starts each child **once**. A retried step or a record skipped with `on_error="skip"` asks only once.
- A job that fails, is dropped with `SkipJob`, or is fully deduplicated starts nothing.
- The manager polls the saved requests every `PIPELINE_START_POLL_SECONDS` (default 2) and starts the children. Each child records its `parent_execution_id` and its `depth`.

`start_pipeline` works **per job**: a 50-job run can ask for up to 50 children. For one child after the whole run, use a [lifecycle hook](#lifecycle-hooks).

## `pipeline_destination`: the job's records become a child's input

`pipeline_destination` is the same mechanism as a destination: every record the job sends is pushed to a run of the target `PushPipeline`.

```python
from reflowfy import kafka_destination, pipeline_destination


def define_destination(self, records, runtime_params):
    return [
        kafka_destination(topic="orders", bootstrap_servers="kafka:9092"),
        pipeline_destination("audit_orders", params={"source": "orders"}),
    ]
```

- The target must be a `PushPipeline`; it is checked when the destination is built.
- It works alone, in a list, in [`fan_out`](../destinations/per-record-destinations.md), and from a `@destination(per_record=True)` router. Records routed to the same target and params group into one run.
- Returning the **bare class** of a `PushPipeline` (alone or in a list) means `pipeline_destination(cls.name)`:

  ```python
  def define_destination(self, records, runtime_params):
      return [my_topic, AuditOrders]   # AuditOrders is a PushPipeline class
  ```

The same limits and the same "once per successful job" guarantee as `start_pipeline` apply.

## Lifecycle hooks

Three optional methods are called **once when an execution ends**, on the manager:

```python
from reflowfy import AbstractPipeline, ExecutionSummary, RuntimeParams, run_pipeline


class DayParams(RuntimeParams, total=False):
    day: str


class Nightly(AbstractPipeline[DayParams]):
    name = "nightly"

    def on_execution_complete(self, summary: ExecutionSummary, runtime_params: DayParams) -> None:
        if summary.jobs_failed == 0:
            run_pipeline("rebuild_index", {"day": runtime_params.get("day", "")})

    def on_execution_failed(self, summary: ExecutionSummary, runtime_params: DayParams) -> None:
        run_pipeline("alert_oncall", {"error": summary.error_message or ""})

    def on_execution_cancelled(self, summary: ExecutionSummary, runtime_params: DayParams) -> None:
        ...
```

- `on_execution_complete` fires only when the execution ends `completed`. A run with some failed jobs still ends `completed`, so check `summary.jobs_failed`.
- `runtime_params` are the execution's params with defaults applied (a `PushPipeline`'s `records` included).
- Hooks must be plain `def` (an `async def` hook raises at class definition).
- `reflowfy test` and `reflowfy.testing` never fire hooks.

### `ExecutionSummary`

| Attribute | Description |
|-----------|-------------|
| `execution_id`, `pipeline_name`, `state` | Which run, and how it ended. |
| `jobs_total`, `jobs_completed`, `jobs_failed`, `jobs_deduplicated`, `jobs_cancelled`, `jobs_skipped` | Job counts. |
| `records_in` | Records fetched. |
| `records_out` | Records sent to the destination, after steps and dedup. |
| `records_skipped`, `records_deduplicated` | Records dropped by `SkipRecord` / dedup. |
| `retries` | Job retries scheduled. |
| `duration_seconds`, `created_at`, `finished_at` | Timing. |
| `error_message` | The execution's error, if any. |
| `first_errors` | Up to five failed jobs' errors. |
| `parent_execution_id` | Set when this run was itself started by another. |

:::caution
A wrong attribute name raises inside the hook. That is only recorded as the hook's error (see below), so the chained run silently never starts. Use exactly these names.
:::

### Guarantees

- **At most once.** Of any number of managers that see the end (two pods, a cancel racing the run's end), exactly one claims the hook. The claim is taken before the hook runs, so a manager that dies mid-hook does not run it again: the hook is then reported with an error *"...stopped while this hook was running; it was not run again"*. An ended execution whose hook was never claimed (its manager died first) is picked up by a sweeper within minutes.
- **Isolated.** The hook runs in its own thread and is given `HOOK_TIMEOUT_SECONDS` (default 60). An exception or a timeout is logged (`hook_failed`) and stored as the execution's `hook_error`; it **never changes the execution's state**.
- **Retried runs fire again.** `/retry-failed` reopens the execution, and its new end fires the hook again.

### `run_pipeline`

```python
def run_pipeline(
    pipeline_name,
    params=None,
    *,
    parent_execution_id=None,
    rate_limit=None,
    execution_id=None,
    mode=None,
) -> str: ...
```

Starts an execution exactly as `POST /run` does and returns its id at once; planning and dispatch happen in a thread of their own. Called from a hook, the new run records the hook's execution as its `parent_execution_id`. It raises `ValueError` if the pipeline is not registered or the params are invalid.

`run_pipeline` passes **params only**. A hook is not transactional with any job: if it raises, the chain is lost and only `hook_error` shows it. Where a per-job mechanism (`start_pipeline`, `pipeline_destination`) would also work, prefer it.

## Choosing a mechanism

- A decision per job from its data (flag some records, pass some params): `start_pipeline`.
- All the records a job sends become the child's input: `pipeline_destination`.
- Something that needs the totals of the whole run (a count, failed jobs, reacting to failure or cancel): a lifecycle hook with `run_pipeline`.
- A fixed time: a [schedule](./scheduling.md).

Avoid calling another pipeline's `/run` route with an `api_destination` when `pipeline_destination` fits: the HTTP route gives no parent link, no shared commit with the job, and no depth limit.

The DLQ is not a failure queue either: it is a "run this pipeline later with these params" queue (see [Scheduling](./scheduling.md)). For failed jobs use `job_retry` or `/retry-failed` (see [Retries](./retries.md)).

## Seeing the chain

- **`/executions/{id}/stats`** of the parent shows `depth` and `child_pipelines`: counts by status and the first 100 child runs (target, record count, status, the child execution's state). The child's stats show `parent_execution_id`.
- **Job stats** hold `started_pipelines: {target: {runs, records}}`.
- **Logs**: `pipelines_started` on the worker (`Asked to start X (n run(s), m records)`); `pipeline_started` / `pipeline_start_failed` on the manager; `hook_fired`, `hook_failed` and `execution_chained` for hooks.
- **Metric**: `reflowfy_pipeline_starts_total{pipeline, target, status}`, with `status` one of `requested`, `dropped` (the job failed or was dropped), `started`, `failed`.

## Testing a chain

`reflowfy test` **runs the children at the call** by default: each child is previewed right where `start_pipeline` (or the pipeline destination) asks for it, indented under `↳ start_pipeline → X (depth n, k records)`. The real depth limit applies, and a child's failure fails the command. `--no-follow-starts` only lists what would start. When a preview differs from production (calls that production would merge into one run, or a failed job that would start nothing), `reflowfy test` notes it.

In pytest, `reflowfy.testing.run_pipeline` does not run children: `result.started_pipelines` lists one `StartRequest(pipeline, records, params, rate_limit, origin)` per child run, where `origin` is `call` (`start_pipeline` in a step), `define_destination` (`start_pipeline` there) or `destination` (a `pipeline_destination`). Feed the next hop yourself:

```python
# example: runs as-is
from reflowfy import (
    AbstractPipeline,
    PushPipeline,
    RuntimeParams,
    console_destination,
    start_pipeline,
    transformation,
)
from reflowfy.testing import run_pipeline as run_pipeline_test


class ReviewOrders(PushPipeline[RuntimeParams]):
    name = "doc_review_orders"

    def define_transformations(self, records, runtime_params):
        return []

    def define_destination(self, records, runtime_params):
        return console_destination()


@transformation("doc_flag_big")
def flag_big(records, runtime_params):
    big = [r["data"] for r in records if r["data"]["amount"] > 1000]
    if big:
        start_pipeline("doc_review_orders", records=big)
    return records


class FlagOrders(AbstractPipeline[RuntimeParams]):
    name = "doc_flag_orders"

    def define_source(self, runtime_params):
        raise NotImplementedError  # replaced by records= in the test

    def define_transformations(self, records, runtime_params):
        return [flag_big]

    def define_destination(self, records, runtime_params):
        return console_destination()


result = run_pipeline_test("doc_flag_orders", records=[{"amount": 5000}, {"amount": 10}])
[request] = result.started_pipelines
assert request.pipeline == "doc_review_orders"
assert request.records == [{"amount": 5000}]
assert request.origin == "call"

child = run_pipeline_test("doc_review_orders", records=request.records)
assert child.ok and len(child.sent) == 1
```

A bad call fails the job, so through `run_pipeline` it shows as `result.error` being a `TransformationError` that wraps the `PipelineStartError` (`Transformation 'x' failed: PipelineStartError: ...`), not a bare `PipelineStartError`. Test an error path with a pipeline whose step makes the bad call (a parameter can switch it on): `start_pipeline` called outside a job raises `can only be called while a job runs` instead. Checks run in order, so `records` passed inside `params=` to a `PushPipeline` target reports `requires records=[...]` first.

`reflowfy.run_pipeline` (starts a real run on the manager) and `reflowfy.testing.run_pipeline` (the test harness) share a name: import the testing one under another name, as above. To test a hook body, call it with a hand-built `ExecutionSummary(execution_id="x", pipeline_name="nightly", state="completed", records_out=7)` and a patched `run_pipeline`, patched where the pipeline's module imported it (`patch.object(nightly_module, "run_pipeline")`). Say that the real chain is unverified until it runs on the stack. `reflowfy test --json` nests the runs it followed under each batch's `children`.

A pipeline started from a hook with params only needs no source: override `define_jobs` and `yield job([{"sent": runtime_params.get("sent", 0)}])` to make one job whose record comes from the params. See the second [recipe](../recipes.md#pushed-records-a-lookup-per-record-a-put-per-record-then-a-digest). See [Testing pipelines](../testing/testing-pipelines.md).
