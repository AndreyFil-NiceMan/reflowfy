# Combining pipelines

Pick by who asks and what the child receives.

| Mechanism | Called from | Child starts | Child receives |
| --- | --- | --- | --- |
| `start_pipeline(name, records=, params=, rate_limit=)` | a transformation or `define_destination` | after the asking job succeeds | `records` for a `PushPipeline`, or `params` for any pipeline |
| `pipeline_destination(name, params=, rate_limit=)` | `define_destination`, `fan_out`, a per-record router | after the job succeeds | the records the job sends, as pushed input |
| a `PushPipeline` class returned from `define_destination` | `define_destination` | same as `pipeline_destination(cls.name)` | the records the job sends |
| `run_pipeline(name, params)` | `on_execution_*` hooks, other manager-side code | right away, in its own thread | params only |
| `schedules = [ScheduledRun(...)]` | the class | at the cron time | fixed params |

A child's failure never fails the parent. A child that cannot start is marked `failed` with an error.

## `start_pipeline`

```python
from reflowfy import start_pipeline, transformation


@transformation("chain_ref_flag_big")
def flag_big(records, runtime_params):
    big = [r["data"] for r in records if r["data"]["amount"] > 1000]
    if big:
        start_pipeline("review_orders", records=big)  # a PushPipeline: records in
    return records
```

- Checked at the call: target registered; `records=` only for a `PushPipeline`, `params=` for the rest; `records` not inside `params`; params valid for the target; records non-empty JSON; at most 10,000 records per run per job; chain no deeper than 10. A failed check raises `PipelineStartError`, which is never retried.
- Requests with the same target, params and rate limit merge into one run. A retried or skipped call asks once.
- The request is saved in the same transaction that marks the job `completed`, so a job run twice starts each child once. A failed, dropped (`SkipJob`) or fully deduplicated job starts nothing.
- The parent's params are not passed on. The child records `parent_execution_id` and `depth`.

## `pipeline_destination`

```python
from reflowfy import pipeline_destination


def define_destination(self, records, runtime_params):
    return [my_kafka_topic, pipeline_destination("audit", params={"source": "orders"})]
```

Works in a list, in `fan_out`, and from a `@destination(per_record=True)` router. Records routed to the same target and params group into one run. Returning the bare `PushPipeline` class (alone or in a list) means `pipeline_destination(cls.name)`.

## `run_pipeline` (after a run ends)

```python
from reflowfy import AbstractPipeline, run_pipeline


class Nightly(AbstractPipeline):
    name = "nightly"

    def on_execution_complete(self, summary, runtime_params):
        run_pipeline("rebuild_index", {"day": runtime_params["day"]})

    def on_execution_failed(self, summary, runtime_params):
        run_pipeline("alert_oncall", {"error": summary.error_message or ""})
```

- Hooks fire at most once per execution end, on the manager. A hook error or a timeout (60 s) is stored and never changes the execution's state. `reflowfy test` never fires them.
- `run_pipeline(name, params, parent_execution_id=None, rate_limit=None, execution_id=None, mode=None)` returns the new execution id at once.
- `summary` (`ExecutionSummary`) attributes: `execution_id`, `pipeline_name`, `state`, `jobs_total`, `jobs_completed`, `jobs_failed`, `jobs_deduplicated`, `jobs_cancelled`, `jobs_skipped`, `records_in` (fetched), `records_out` (sent to the destination, after steps and dedup), `records_skipped`, `records_deduplicated`, `retries`, `duration_seconds`, `created_at`, `finished_at`, `error_message`, `first_errors`, `parent_execution_id`. A wrong attribute name fails the hook, which is only recorded in `hook_error`: the chained run silently never starts. Use exactly these names.
- `on_execution_complete` fires only when the execution ends `completed` (a run with some failed jobs ends `completed` too: check `summary.jobs_failed`). `on_execution_failed` and `on_execution_cancelled` are separate.
- To start a child after the **whole** run with a total (a count, a digest), use the hook and `run_pipeline(name, params)`. `start_pipeline` runs per job and cannot know the total.
- A pipeline needs no source when it overrides `define_jobs`: `yield job([{"sent": runtime_params["sent"]}])` makes one job whose record is the param. Do not use `mock_source` in production code.
- Hooks never fire in `reflowfy test` or `run_pipeline`. Test the hook body with a hand-built `ExecutionSummary(execution_id=..., pipeline_name=..., state="completed", records_out=7)` and a patched `run_pipeline`; say that the real chain is unverified.

## `PushPipeline`: the pipeline built to be a child

A `PushPipeline` has its records pushed in: the `/run` body is `{"records": [...]}`.

- `records_per_job` (default 100) sets the size of each job.
- No `define_source`: each job's records are its share of the pushed records. In hooks, `runtime_params["pushed_records"]` is that share.
- With `define_source`: the pushed records are keys. `define_source` is called once per job with `pushed_records`, for example to give `id_based_api_source` its ids.
- With `define_jobs` overridden: you own planning and read `params["records"]`. Only `define_jobs` sees `records`.
- `records` is validated as a non-empty list. Do not declare it in parameters.
- Scaffold: `reflowfy new pipeline <name> --push`.

## Schedules and deferred runs

Cron expressions are evaluated in **UTC** (the scheduler compares against `datetime.now(timezone.utc)`): for 02:00 local time, convert it.

- `schedules = [ScheduledRun(name="morning", cron="0 9 * * *", params={...})]`: unique names, 5-field cron, validated at class definition.
- Pause or resume: `POST /schedules/{pipeline}/pause` and `/resume`, or `/schedules/{pipeline}/{schedule}/pause`. A restart does not undo a pause. A manual `/run` still works.
- The DLQ queue is "run this later with these params", not a failure sink: `POST /dlq/schedule`.

## Inside one pipeline

| Goal | How |
| --- | --- |
| Several steps | List them; mix sync, async, per-record, batch. |
| Different params per job | `define_jobs` yields `job(records, tenant=...)`. |
| Every record to several places | A list or `fan_out(...)` from `define_destination`. |
| Each record to a different place | A `@destination(per_record=True)` router. |
| A step only sometimes | `should_apply_transformation`. |

## Testing a chain

`reflowfy test` runs the children at the call (`--follow-starts`, on by default), indented under `start_pipeline -> X`. A child failure fails the command. `--no-follow-starts` only lists them. `reflowfy.testing` results expose `started_pipelines` without running them: a list of `StartRequest(pipeline, records, params, rate_limit, origin)`, `origin` being `call` (`start_pipeline`) or `destination` (`pipeline_destination`). To test the next hop, feed it yourself: `run_pipeline("child", records=req.records)` or `params=req.params`. `reflowfy test --json` nests the followed runs under `children`.

A bad `start_pipeline` call fails the job, so through `run_pipeline` you see `result.error` as `TransformationError(... PipelineStartError: ...)`, not a bare `PipelineStartError`. `start_pipeline` outside a job raises `can only be called while a job runs`: test error paths from a pipeline whose step makes the bad call (parametrize it with a param). `records=` inside `params=` on a PushPipeline target reports `requires records=[...]` first.

Hook tests: `reflowfy.run_pipeline` (starts a run on the manager) and `reflowfy.testing.run_pipeline` (the test harness) share a name. Import the testing one as `from reflowfy.testing import run_pipeline as run_pipeline_test`, and patch the hook's name where the pipeline module imported it (`patch.object(my_module, "run_pipeline")`).

## Choosing a mechanism

- A decision per job from its data (flag some records, pass some params): `start_pipeline`. All the records the job sends become the child's input: `pipeline_destination`. Both start after the job succeeds, in the job's own commit, once per job even with retries.
- Something that needs the totals or state of the whole run (a count, failed jobs, reacting to failure or cancel): the hook and `run_pipeline(name, params)`. Params only, no records, and not transactional with any job: a hook that raises loses the chain and only `hook_error` shows it.
- A fixed time: a schedule.
- `start_pipeline` starts one child per job: a 50-job run asks for up to 50 children (calls merge into one run only within a job). For ONE child after everything, use the hook.
- Where both a per-job mechanism and the hook would work, prefer the per-job one: it cannot be lost.

## Avoid

- Calling another pipeline's `/run` with `api_destination` when `pipeline_destination` fits: the HTTP route gives no parent link, no shared commit with the job and no depth limit.
- Using the DLQ as a failure queue. Use `job_retry` or `retry-failed`.
