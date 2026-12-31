# Parameters

Parameters are declared once, as a type, and validation, defaults, CLI prompts and OpenAPI routes all follow from it:

```python
class MyParams(RuntimeParams, total=False):
    env: Required[Literal["dev", "prod"]]          # required, fixed choices
    limit: Annotated[NotRequired[int], Param("max rows", default=100)]

class MyPipeline(AbstractPipeline[MyParams]):
    name = "mine"
```

- Supported parameter types: `str`, `int`, `float`, `bool`, `list`, `dict`, `date`. A `Literal[...]` becomes `choices`. Lists and objects can be given as JSON or loose text.
- `day: date` is a day, and the hooks get a `datetime.date` (`day - timedelta(days=1)`, `f"{day:%d/%m/%Y}"`). Callers still send `2026-12-27`, a default is written as that text, and `GET /pipelines` describes it as `format="date"` does. Everything that is not a hook gets the text: `{{ day }}` and `params=` in SQL (write `{{ day }}::date` before date arithmetic), a source's `config` (the constructor of an own source gets the date in a hook or a step, and the text where a worker rebuilds it: take both), the run's row, the job message, a parked job. A step that puts a date under a key the params type does not declare as `date`, or other text in a declared one, keeps a rate-limited job in one delivery (`record_rate_park_unavailable`; with `record_rate_windowed_routing`, which must save the job, it fails before it sends). A list of dates is refused: take `list[str]`. Declare a `Param(internal=True)` key `str`: what `define_source` writes there reaches the steps as text. In a template use `day.isoformat()` before a slice, `tojson` or a comparison with text. In a record write `str(day)`: an API or a broker does not take a `date`. A pipeline deployed with the text form can change to `date`; a job still queued with other text fails and names the parameter. Upgrade API, manager and workers before a pipeline uses it.
- `Param(format="date")` on a `str` is a day (`2026-12-27`), `format="datetime"` a moment with its time zone (`2026-12-27T15:30:00Z`). Any other text is refused before the run starts (422; `reflowfy test` asks again), and the hooks get the text as it was sent. With `timezone="Asia/Jerusalem"` they get a moment on that zone's clock, `2026-12-27T17:30:00+02:00`, summer time included, whatever zone it was sent in; `GET /pipelines` then has `timezone` (and `text_format`), and the run's row keeps what was sent. `text_format="%Y-%m-%d %H:%M:%S"` beside it writes the moment as the author's database reads it, `2026-12-27 17:30:00`, with the codes `%Y %m %d %H %M %S %f %z %%`; text already in that way is refused as input, since it does not say its zone. A moment that zone cannot write (the year 10000, or an offset with seconds in it) is refused. `GET /pipelines` and the OpenAPI document say `date` or `date-time`.
- `PipelineParameter(name, description, required, param_type, default, choices, format=, timezone=, text_format=)` is the hand-written form, with `validate`, `coerce` and `to_dict`.
- A pipeline with no params of its own uses `AbstractPipeline[RuntimeParams]`. An unsubscripted `AbstractPipeline` still works and hooks get `Any`.
- TypedDicts are closed: declare any extra key your own code writes into `runtime_params`.
- Reserved keys always available through `.get()`: `execution_id`, `batch_id`, `pipeline_name`, `created_at`, `batch_number`, `total_batches`, `retry_count`, `is_retry`, `pushed_records`, `skip_reason`, `skip_extra`. `records` exists only during planning of a `PushPipeline`.
- `define_source` and `define_jobs` run before the execution context exists, so reserved keys are absent there.
