# Defining a pipeline

A pipeline subclasses `AbstractPipeline[MyParams]` and sets a `name`. Registration is automatic at class-definition time. If `__init__` raises, registration is silently skipped, so the pipeline just does not appear. Discovery imports every module under `PIPELINE_MODULE` (default `pipelines`) plus sibling `sources/`, `destinations/` and `transformations/` folders. A pipeline in `pipelines/team_a/x.py` is served at `/pipelines/team_a/<name>/run` under a `team_a` Swagger tag.

## Class attributes and constructor arguments

| Attribute | Default | What it does |
| --- | --- | --- |
| `name` | required | Unique pipeline id; used in URLs, metrics and chaining. |
| `description` | empty | Shown in Swagger. |
| `rate_limit` | none (unlimited) | Jobs per minute. Also an `__init__` argument. |
| `record_rate_limit` | none (unlimited) | Records sent per minute, all workers of a run together ([limits-and-duplicates.md](limits-and-duplicates.md)). |
| `transform_per_slice` | `None` | How a job that is parked is transformed: `None` slice by slice when every step is per record, `True` always, `False` the whole job first. |
| `record_rate_windowed_routing` | `False` | `True`: `define_destination` and routing may be asked again for each part of a parked job. |
| `config` | empty dict | Free-form pipeline configuration. |
| `enable_duplicate_records` | `True` | `False` turns on per-record content dedup ([limits-and-duplicates.md](limits-and-duplicates.md)). |
| `dedup_key` | none | Field name, or `staticmethod(lambda record, params: ...)`, naming what identifies a record. Needs `enable_duplicate_records = False`. |
| `job_retry` | none | A `JobRetryConfig`: retry failed jobs with backoff. |
| `record_key` | none | The field (dots allowed) that names a record in a step's errors, the logs and the console: `(order_id 123)`. |
| `record_type` | none | A `TypedRecord[...]` checked right after fetch. |
| `on_invalid_record` | `"fail"` | `"skip"` drops invalid records instead of failing the job. |
| `validate_steps` | `False` | Check each step's output against its return annotation. |
| `schedules` | empty | List of `ScheduledRun(name, cron, params)`, 5-field cron, validated at class definition. |

## Hooks you can implement

| Hook | Required | Runs where | Purpose |
| --- | --- | --- | --- |
| `define_source(runtime_params)` | one of source or jobs | manager | Return a source (or a list of records). Its `split()` cuts the jobs. In a `PushPipeline`: `define_source(records, runtime_params)`. |
| `define_jobs(runtime_params)` | one of source or jobs | manager | Own the splitting: return or `yield` jobs, each a record list, a source, or `job(records, **params)`. Streamed lazily. |
| `define_transformations(records, runtime_params)` | yes | worker | Return the ordered step list for this job. May be `async def`. |
| `define_destination(records, runtime_params)` | yes | worker | Return one destination, a list, `fan_out(...)`, a bare per-record class, or a bare `PushPipeline` class. May be `async def`. |
| `define_parameters()` | no | manager | Hand-written parameter list; otherwise derived from the params TypedDict. |
| `define_rate_limit(runtime_params)` | no | manager | Per-run rate limit; overridden by the `/run` value. |
| `define_record_rate_limit(runtime_params)` | no | manager | Per-run record rate limit; overridden by the `/run` value. |
| `on_record_sent(record, destination, runtime_params)` | no | worker | Told of each record written, per destination (its class name). For watching only: it cannot fail the write, it has five seconds, and a job run again tells it again. May be `async def`. |
| `should_apply_transformation(transformation, runtime_params, records)` | no | worker | Return `False` to decline a step for this job. May be `async def`. |
| `on_execution_complete(summary, runtime_params)` | no | manager | Fires once when the run ends `completed`. |
| `on_execution_failed(summary, runtime_params)` | no | manager | Fires once when the run ends `failed`. |
| `on_execution_cancelled(summary, runtime_params)` | no | manager | Fires once when the run is `cancelled`. |

Only `define_transformations`, `define_destination`, `should_apply_transformation` and `on_record_sent` may be async. The other hooks raise `TypeError` at class definition if written as `async def`. `define_transformations` and `define_destination` run once per step and once per job on the worker, so they see the real fetched records.

## Helper methods on every pipeline

- `self.load_query("file.sql")` and `self.load_query_text(...)`: read a template from the project's `queries/` folder (found by walking up, subfolders searched). `.json` is parsed to a dict. Also module-level `reflowfy.load_query` / `load_query_text` for plain and decorated functions: the `queries/` folder above the calling file, then `./queries` and `./src/queries`.
- Any source can be read inside a transformation or `define_transformations`: `source.fetch(runtime_params)` in a `def`, `await source.fetch_async(runtime_params)` in an `async def`. It honours the source's `retry=`, the job's fetches share connections, and a fetch in `define_transformations` is made once per job.
- `literal(value)`: a value from outside put into a source's query as data, never rendered as a template. Records, pushed records and runtime params are marked already.
- `get_all_parameters()`, `validate_parameters(params)`, `apply_defaults(params)`, `resolve(params)`, `get_transformation_names()`, `get_runtime_parameters()`, `is_scheduled`, `to_dict()`.
- `resolve(params)` returns a `ResolvedPlan` value and stores nothing on the pipeline instance. Never keep per-execution state on the instance: the registered instance is shared by concurrent runs.

## Parameters

Parameters are declared once, as a type, and validation, defaults, CLI prompts and OpenAPI routes all follow from it:

```python
class MyParams(RuntimeParams, total=False):
    env: Required[Literal["dev", "prod"]]          # required, fixed choices
    limit: Annotated[NotRequired[int], Param("max rows", default=100)]

class MyPipeline(AbstractPipeline[MyParams]):
    name = "mine"
```

- Supported parameter types: `str`, `int`, `float`, `bool`, `list`, `dict`. A `Literal[...]` becomes `choices`. Lists and objects can be given as JSON or loose text.
- `Param(format="date")` on a `str` is a day (`2026-12-27`), `format="datetime"` a moment with its time zone (`2026-12-27T15:30:00Z`). Any other text is refused before the run starts (422; `reflowfy test` asks again), and the hooks get the text as it was sent. `GET /pipelines` and the OpenAPI document say `date` or `date-time`.
- `PipelineParameter(name, description, required, param_type, default, choices, format=)` is the hand-written form, with `validate`, `coerce` and `to_dict`.
- A pipeline with no params of its own uses `AbstractPipeline[RuntimeParams]`. An unsubscripted `AbstractPipeline` still works and hooks get `Any`.
- TypedDicts are closed: declare any extra key your own code writes into `runtime_params`.
- Reserved keys always available through `.get()`: `execution_id`, `batch_id`, `pipeline_name`, `created_at`, `batch_number`, `total_batches`, `retry_count`, `is_retry`, `pushed_records`, `skip_reason`, `skip_extra`. `records` exists only during planning of a `PushPipeline`.
- `define_source` and `define_jobs` run before the execution context exists, so reserved keys are absent there.

## Typing helpers

`Record` (`Dict[str, Any]`), `Records`, `TypedRecord[T]` (`{"data": T}`, subclassable), `Transformations`, `Destinations`. Prefer `@transformation` functions over `BaseTransformation` subclasses when you want your params type checked inside the step. The package ships `py.typed`.

## Shared building blocks

Reusable sources, destinations and transformations are plain functions or decorated classes in the sibling `sources/`, `destinations/` and `transformations/` folders, auto-discovered on every service. Any pipeline can import and use them. `reflowfy new source|destination|transformation <name>` scaffolds each.
