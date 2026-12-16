# Pipeline: attributes, hooks, parameters

A pipeline is a class with a `name`. It registers itself when its module is imported. If `__init__` raises, it is silently not registered.

```python
# example: runs as-is
from typing import Literal

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    Param,
    Records,
    RuntimeParams,
    console_destination,
    mock_source,
    transformation,
)
from reflowfy.testing import run_pipeline


class OrdersParams(RuntimeParams, total=False):
    region: Required[Literal["eu", "us"]]  # required, fixed choices
    min_amount: Annotated[NotRequired[int], Param("Smallest order to keep", default=0)]


@transformation("pipeline_ref_keep_large")
def keep_large(records: Records, runtime_params: OrdersParams) -> Records:
    floor = runtime_params.get("min_amount", 0)
    return [r for r in records if r["data"]["amount"] >= floor]


class OrdersPipeline(AbstractPipeline[OrdersParams]):
    name = "pipeline_ref_orders"

    def define_source(self, runtime_params: OrdersParams):
        return mock_source(data=[{"id": 1, "amount": 5}, {"id": 2, "amount": 50}])

    def define_transformations(self, records, runtime_params: OrdersParams):
        return [keep_large]

    def define_destination(self, records, runtime_params: OrdersParams):
        return console_destination()


result = run_pipeline("pipeline_ref_orders", params={"region": "eu", "min_amount": 10})
assert [r["data"]["id"] for r in result.sent] == [2]
```

## Class attributes

| Attribute | Default | Meaning |
| --- | --- | --- |
| `name` | required | Unique id. Used in URLs, metrics, chaining. |
| `description` | empty | Shown in Swagger. |
| `rate_limit` | none (unlimited) | Jobs per minute. |
| `record_rate_limit` | none (unlimited) | Records per minute, shared by every worker of a run. |
| `config` | `{}` | Free-form configuration. |
| `enable_duplicate_records` | `True` | `False` turns on per-record dedup (see reliability). |
| `dedup_key` | none | Field name, or `staticmethod(lambda record, params: ...)`. Needs `enable_duplicate_records = False`. |
| `job_retry` | none | A `JobRetryConfig`: retry failed jobs with backoff. |
| `record_type` | none | `TypedRecord[...]` checked right after fetch. |
| `on_invalid_record` | `"fail"` | `"skip"` drops invalid records instead of failing the job. |
| `validate_steps` | `False` | Check each step's output against its return annotation. |
| `schedules` | `[]` | `[ScheduledRun(name, cron, params)]`, 5-field cron. |

## Hooks

| Hook | Required | Runs on | Notes |
| --- | --- | --- | --- |
| `define_source(params)` | this or `define_jobs` | manager | Return a source. Its `split()` cuts the jobs. |
| `define_jobs(params)` | this or `define_source` | manager | Return or `yield` jobs: record lists, sources, or `job(records, **params)`. Implement one of the two, not both. |
| `define_transformations(records, params)` | yes | worker | Ordered steps for this job. May be `async def`. |
| `define_destination(records, params)` | yes | worker | One destination, a list, `fan_out(...)`, a per-record router, or a `PushPipeline` class. May be `async def`. |
| `define_parameters()` | no | manager | Derived from the params TypedDict. Override only for parameters computed at startup. |
| `define_rate_limit(params)` | no | manager | Per-run rate. The `/run` value wins over it. |
| `define_record_rate_limit(params)` | no | manager | Per-run records per minute. The `/run` `record_rate_limit` wins over it. |
| `should_apply_transformation(step, params, records)` | no | worker | Return `False` to decline a step for this job. May be `async def`. |
| `on_execution_complete / _failed / _cancelled(summary, params)` | no | manager | Fire once when the run ends. |

Only `define_transformations`, `define_destination` and `should_apply_transformation` may be `async def`. The others raise `TypeError` at class definition.

## Parameters

- Declare them once as a TypedDict subclassing `RuntimeParams` and pass it as `AbstractPipeline[MyParams]`. Validation, defaults, CLI prompts and the OpenAPI body all follow.
- Types: `str`, `int`, `float`, `bool`, `list`, `dict`. `Literal[...]` becomes `choices`. `Required[...]` makes a key required. `Annotated[NotRequired[int], Param("help", default=0)]` adds a description and a default.
- A `default=` is a fixed value, not a callable. For a dynamic default (today's date) leave the key `NotRequired` with no default and compute it in the hook: `runtime_params.get("day") or date.today().isoformat()`.
- `dict` and `list` parameters are given as JSON on the command line and in `/run`: `-p 'tax_rates={"eu": 0.2}'`.
- Bad values are rejected with exit 2 and `--param <name>: ...`. Lenient spots: the CLI wraps a non-JSON `-p tags=abc` for a `list` into `["abc"]` while `run_pipeline` and `/run` reject it (`must be array, got str`), and an empty string satisfies `Required[str]`.
- Keys a plan adds with `job(records, tenant=...)` are the job's own; declare them in the TypedDict too.
- No parameters of your own: `AbstractPipeline[RuntimeParams]`.
- Keys your code writes into `runtime_params` must be declared in the TypedDict too (TypedDicts are closed).
- Reserved keys, read with `.get()`: `execution_id`, `batch_id`, `pipeline_name`, `created_at`, `batch_number`, `total_batches`, `retry_count`, `is_retry`, `pushed_records`, `skip_reason`, `skip_extra`.
- `define_source` and `define_jobs` run before the execution context exists: those keys are absent there.
- In a `PushPipeline` with `define_source`, read the job's pushed records with `runtime_params.get("pushed_records", [])` (the TypedDict key is optional, so subscripting fails the type check; do not add `# type: ignore`).
- A schedule with an invalid cron raises `ValueError: ... invalid cron expression` when the class is defined; a `define_rate_limit` that returns `None` falls through to the `rate_limit` attribute.

## Helpers

- `self.load_query("file.sql")` reads a template from `queries/` (searched recursively; `.json` is parsed to a dict). `self.load_query_text(name)` returns raw text. Module-level `reflowfy.load_query` works in plain functions.
- `get_logger(__name__)` from `reflowfy` for logging. Never log record contents or credentials.
- `validate_parameters`, `apply_defaults`, `get_all_parameters` exist but you rarely call them.

## Do not

- Store anything per execution on `self`. One instance serves concurrent runs.
- Call `pipeline_registry.register`. Registration is automatic.
- Hand-write `define_parameters()` when a TypedDict says the same thing.
