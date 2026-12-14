# Pipeline Parameters

> Online: https://reflowfy.dev/core-concepts/pipelines/pipeline-parameters

A pipeline's parameters are the values a caller gives when starting a run: `env=prod`,
`day=2026-12-01`, a list of tenants. Declare them **once, as a typed dict**: Reflowfy derives the
validation, the defaults, the API route, Swagger and the CLI prompts from that declaration, and
every hook receives the values typed.

## Declaring parameters

Subclass `RuntimeParams` with `total=False` and pass it as the pipeline's type argument:

```python
from typing import List, Literal, Optional

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import AbstractPipeline, Param, RuntimeParams, console_destination, mock_source


class OrdersParams(RuntimeParams, total=False):
    region: Required[Literal["eu", "us"]]                                    # required, fixed choices
    min_amount: Annotated[NotRequired[int], Param("Smallest order to keep", default=0)]
    tags: List[str]                                                          # optional list
    day: Optional[str]                                                       # optional string


class OrdersPipeline(AbstractPipeline[OrdersParams]):
    name = "orders"

    def define_source(self, runtime_params: OrdersParams):
        return mock_source([{"id": 1, "amount": 5}, {"id": 2, "amount": 50}])

    def define_transformations(self, records, runtime_params: OrdersParams):
        return []

    def define_destination(self, records, runtime_params: OrdersParams):
        return console_destination()
```

A required parameter with a description nests the two: `since: Required[Annotated[str, Param("First day, YYYY-MM-DD")]]`. There is no date type: take a `str` and check it where you use it, for example `date.fromisoformat(...)` in `define_source`. Raising there fails the run with your message.

Every hook of `OrdersPipeline` receives an `OrdersParams`, so the type checker catches a misspelt
key (`runtime_params["min_amout"]`) or a wrong type.

## What each declaration means

| Declaration | Parameter |
|---|---|
| `x: str` (in a `total=False` dict) | optional string |
| `x: Required[int]` | required integer |
| `x: Literal["dev", "prod"]` | string restricted to those choices (a dropdown in Swagger, a menu in the CLI) |
| `x: Optional[float]` | optional number |
| `x: Annotated[NotRequired[bool], Param("Help text", default=False)]` | optional, with a description and a default |
| `x: Annotated[str, Param(internal=True)]` | not a parameter: a key your code writes (see below) |

Supported types are `str`, `int`, `float`, `bool`, `list` and `dict` (`list[int]` counts as
`list`). A `bool` is not accepted as an `int`; an `int` is accepted as a `float`.

`Param(description, default=..., internal=False)`:

- `description` is shown in Swagger and the CLI prompt.
- `default` is a fixed value applied when the caller leaves the parameter out. It is not a
  callable: for a dynamic default (today's date), leave the key optional with no default and
  compute it in the hook: `runtime_params.get("day") or date.today().isoformat()`.
- `internal=True` keeps the key out of the parameters (see below).

A pipeline with no parameters of its own uses `AbstractPipeline[RuntimeParams]`. An unsubscripted
`AbstractPipeline` still works, with untyped hooks and no derived parameters.

## Reading values

Read values with `.get()`, with a fallback for optional ones:

```python
def define_source(self, runtime_params: OrdersParams):
    region = runtime_params.get("region")               # validated against the choices
    floor = runtime_params.get("min_amount", 0)         # default already applied
    ...
```

Parameters are validated and defaulted before planning starts. A run with a missing required
parameter or a wrong type is rejected (`422` from the API, exit code 2 from the CLI) and nothing is
planned.

Two lenient spots to know about:

- An empty string satisfies a `Required[str]`. Check the value in your hook if empty must be
  refused.
- On the command line, a non-JSON value for a `list` parameter is accepted as a list of strings
  (`-p tags=abc` becomes `["abc"]`), while `/run` and `reflowfy.testing.run_pipeline` reject the
  same value (`Parameter 'tags' must be array, got str`). Pass lists as JSON everywhere.

## Keys your code writes

A typed dict is closed: a key your own code writes into `runtime_params` (in `define_source`, in a
transformation for a later step, or per job with `job(records, tenant=...)`) must be declared too,
or the type checker rejects the assignment. Mark it `internal=True` so it is not offered to callers:

```python
class EnrichParams(RuntimeParams, total=False):
    injected_by_source: Annotated[str, Param(internal=True)]   # written by define_source
    step1_count: Annotated[int, Param(internal=True)]          # written by a transformation


class EnrichPipeline(AbstractPipeline[EnrichParams]):
    name = "enrich"

    def define_source(self, runtime_params: EnrichParams):
        runtime_params["injected_by_source"] = "hello"         # reaches every job
        return mock_source([{"id": 1}])
    ...
```

A key `define_source` adds reaches every job of the execution; a transformation's key reaches the
later steps and `define_destination` of the same job.

## Reserved keys

Reflowfy adds its own keys to the same flat dict. They are all optional on `RuntimeParams`, so read
them with `.get()`:

| Key | Meaning |
|---|---|
| `execution_id` | The execution's ID. |
| `batch_id` | An identifier of the job's execution context (informational). |
| `pipeline_name` | The pipeline's `name`. |
| `created_at` | When the execution was created (ISO 8601 string). |
| `batch_number`, `total_batches` | The planning batch this job belongs to, 1-based, and how many there are. |
| `retry_count`, `is_retry` | How many automatic retries (`job_retry`) this job already used, and whether this run is one. |
| `records` | PushPipeline only: the whole pushed list. Seen only by `define_jobs`. |
| `pushed_records` | PushPipeline only: this job's share of the pushed records. |
| `skip_reason`, `skip_extra` | Set by Reflowfy when a hook raises `SkipJob`. |

The execution context is built per job, so `define_source` and `define_jobs` (which run while the
execution is being planned) do not see `execution_id`, `batch_number` and the like. Transformations
and `define_destination` see all of them. `reflowfy test` fills them too (batch 1 of 1, a first
attempt), so a hook that reads one behaves the same there.

Do not declare a parameter with a reserved name. The run route also reserves `mode`, `rate_limit`
and `body`: a parameter with one of those names is refused when the routes are built.

## Where parameters show up

**HTTP API.** Each pipeline gets a typed run route, `POST /pipelines/[folder/]<name>/run`:

- scalar parameters (`str`, `int`, `float`, `bool`, and anything with choices) are **query
  parameters**;
- `list` and `dict` parameters (a PushPipeline's `records` included) go in the **JSON body**.

```bash
curl -X POST "http://localhost:8000/pipelines/orders/run?mode=local&region=eu&min_amount=10" \
  -H "Content-Type: application/json" \
  -d '{"tags": ["vip", "new"]}'
```

`GET /pipelines` lists each pipeline's parameters with their type, default, choices and
description.

**CLI.** `reflowfy test` takes `-p key=value` (repeatable) and prompts for any missing required
parameter; parameters with choices are picked from a menu in a terminal. Values typed on the
command line are converted to the parameter's type: `true`/`yes`/`1`/`on` for a `bool`, numbers
for `int`/`float`, JSON for `list` and `dict` (`-p 'tax_rates={"eu": 0.2}'`). `--no-input` never
prompts. See [`reflowfy test`](../../cli/test.md).

## Declaring parameters by hand

`define_parameters()` returning a list of `PipelineParameter` still works, and always wins over the
derived list. Use it only for parameters computed at startup:

```python
from reflowfy import AbstractPipeline, PipelineParameter


class RegionPipeline(AbstractPipeline):
    name = "regions"

    def define_parameters(self):
        return [
            PipelineParameter(name="region", required=True, choices=load_regions()),
            PipelineParameter(name="limit", param_type=int, default=100,
                              description="Max rows"),
        ]
```

| Field | Default | Description |
|---|---|---|
| `name` | required | Parameter key. |
| `description` | `""` | Shown in Swagger and the CLI. |
| `required` | `False` | Whether the caller must give it. |
| `param_type` | `str` | `str`, `int`, `float`, `bool`, `list` or `dict`. |
| `default` | `None` | Used when the parameter is left out. |
| `choices` | `None` | Allowed values. |

## See also

- [AbstractPipeline](./abstract-pipeline.md): the hooks that receive `runtime_params`
- [PushPipeline](./push-pipeline.md): the built-in `records` parameter
- [Typed Records](./typed-records.md): typing the records as well as the params
