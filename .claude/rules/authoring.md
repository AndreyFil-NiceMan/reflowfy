---
paths:
  - "reflowfy/__init__.py"
  - "reflowfy/core/abstract_pipeline.py"
  - "reflowfy/core/authoring*.py"
  - "reflowfy/core/registry.py"
  - "reflowfy/core/pipeline_discovery.py"
  - "reflowfy/core/planning.py"
  - "reflowfy/core/runtime_params.py"
  - "reflowfy/core/execution_context.py"
  - "reflowfy/core/types.py"
  - "reflowfy/core/record_validation.py"
  - "reflowfy/core/options.py"
  - "pipelines/**"
  - "tests/e2e/test_pipelines/**"
---

# Writing pipelines: registration, types, hooks, checks

- **`reflowfy/core/`** — the user-facing pipeline model and the bottom of the import stack.
  `abstract_pipeline.py` defines `AbstractPipeline` (with `define_source` / `define_transformations`
  / `define_destination` / `define_parameters` hooks). `push_pipeline.py` (`PushPipeline`) is the
  pipeline whose records are pushed to it (see "PushPipeline" below). `execution_context.py` carries
  runtime params/metadata through a run. Also the shared pieces everything above uses: the error
  hierarchy (`exceptions.py`, including `SourceError`/`DestinationError`/`TransformationError`,
  re-exported from their old modules), `record_steps.py` (record concurrency, skip-reason counting),
  `kafka_settings.py` (the one builder of aiokafka connection arguments +
  `KafkaSettings.from_env()`), `planning.py` (`chunk`).

## Auto-registration (important)

Pipelines register themselves with **no explicit registry calls**. `AbstractPipeline` uses a
metaclass (`PipelineMeta`) that instantiates and registers any subclass defining a `name` attribute
at class-definition time. If `__init__` raises (e.g. missing config), registration is skipped — the
pipeline won't appear; the error is logged (`pipeline_register_failed`) and kept
(`pipeline_registry.failures()`). The `pipeline_registry` (`core/registry.py`) is a thread-safe
singleton; the same class registered again is a no-op, but a *different* class (by
`module.QualName`) claiming a taken name is refused, the first kept, logged as
`pipeline_name_conflict` and kept in `conflicts()` (it used to be skipped silently and the other
file's pipeline ran under the name). Discovery keeps files that failed to import
(`pipeline_discovery.load_failures()`); `project_problems()` joins them, with the mistakes below.
`reflowfy test` exits 1 on an import failure or a conflict (a construct failure is a warning),
`reflowfy validate` lists them all, and the API's `GET /pipelines` returns them as `problems`.
Not yet when a `define_parameters` raises: that still breaks the API (issue 319).

**An author's mistakes are refused, never accepted** (`core/authoring_checks.py`; map:
`docs/features/authoring-mistakes.toml`). Types come first: the scaffolded `pyproject.toml` has
`[tool.pyright]` and the pipeline templates put `@override` on every hook, so a forgotten `return`
and a misspelled hook are errors in the editor. The rest is checked at run time: `refuse_none(hook,
value)` raises `HookResultError` (a `TypeError`, so never retried; `error_type` `HookResultError`)
for a hook that returned None, carrying the hook's own line for the CLI's "Where", and
`as_transformation` raises it for a plain function as a step. A None `define_destination` is
accepted only with no records. `misspelled_names` finds a class or `__init__` attribute at least 0.9
alike (difflib) to a public name reflowfy defines, or a setting cut short after two words or more
(`enable_duplicates`; not a method, `get_all` is a fair helper), unless that name is set too, the project's source
reads it (`self.rate_limits["eu"]`), or it starts with `_`; `unnamed_pipelines` finds leaf classes
with every hook and no `name` (a base for others can be named `_Base`). Both are in
`project_problems()` (`validate`, `GET /pipelines`) and logged by discovery as
`pipeline_code_problem`; `reflowfy test` exits 1 on the tested pipeline's misspelling. A new
pipeline setting or hook needs nothing added there: the names are read from the framework's classes.
`cli/utils.quiet_loading` keeps the loaders' logged tracebacks out of `validate` and of `test`
without `-v` (`LOG_LEVEL=DEBUG` keeps them). The files in `tests/e2e/test_pipelines` must stay free
of problems; mistakes for tests are in `tests/cli/authoring_mistakes.py`.

Declarations are checked when the pipeline is built, so a mistake is a registration failure, not a
failed run: a hook the framework cannot call (`HOOK_ARGUMENTS`; a new hook needs an entry), a
`dedup_key` without `staticmethod`, a rate that is no number or negative (`rate_value`, which
planning uses too), a framework key (`FRAMEWORK_KEYS`) declared with another type. `refuse_unusable`
/ `refuse_unplannable` raise `HookResultError` for a hook result the framework cannot use, not only
None.

**The registered instance is shared, so planning is a value.** The registry holds one instance per
pipeline. `resolve(params)` validates, applies defaults, calls `define_jobs` and returns a
`ResolvedPlan(params, jobs, execution_only)` (`core/planning.py`), storing nothing on the pipeline.
It used to store the plan on the instance (`_source`, `_resolved_params`), and executions of the
same pipeline running at once (a burst of `/run` calls, two schedules firing together) overwrote
each other's plan: 16 simultaneous runs all got the wrong job count, most of them none.
`tests/unit/test_concurrent_executions.py` forces that interleaving. Each job of a plan is a
`PlannedJob(source, params)`: `plan_slices` yields them, `reflowfy.job(records, **params)` builds
one, `PushPipeline.plan_batch` builds one per batch of pushed records (the manager and `reflowfy
test` both use it), and `ResolvedPlan.job_params(job)` is the one merge (execution params minus
`execution_only_params` — `records` for a PushPipeline — plus the job's own). Anything new that
stores per-execution state on a pipeline instance reintroduces the bug.

`PipelineMeta` also records the pipeline's params TypedDict (see below) from the subscripted base,
reading `namespace["__orig_bases__"]` before it instantiates the class.

`core/pipeline_discovery.py` (`discover_and_load_pipelines`) imports every module under the
`PIPELINE_MODULE` directory (default `pipelines`) plus sibling `sources/`, `destinations/`,
`transformations/` dirs, which triggers the metaclass and decorator registration. All three services
call this on startup. In E2E, `PIPELINE_MODULE` is overridden to `tests.e2e.test_pipelines`.

**Subfolders show in Swagger.** A pipeline in `pipelines/bob1_pipeline/pipeline1.py` gets its run
route at `/pipelines/bob1_pipeline/<name>/run`, grouped under a `bob1_pipeline` Swagger tag (the
folder alone, no `pipelines/` prefix) (`core/pipeline_discovery.py` `pipeline_folder`, from the class's
`__module__` relative to `PIPELINE_MODULE`). There is no flat alias: a pipeline answers only on its
folder path. Pipeline names stay globally unique; the folder is only for display and URLs. `GET
/pipelines` reports `folder` and `run_path`. There is no per-pipeline `GET …/status` route
(removed); use `GET /pipelines` or `/executions/{id}/status`.

## Typed runtime_params

`runtime_params` is one flat dict merging the user's parameters with the framework's reserved
execution-context keys (built by `build_flat_runtime_params_from_metadata` in
`core/execution_context.py`). `core/runtime_params.py` names that shape: `RuntimeParams` (a
`total=False` TypedDict of the reserved keys), the `P` TypeVar bound to it, and the `Param` marker
for defaults.

A pipeline declares its parameters **once**, as a type: `class
MyPipeline(AbstractPipeline[MyParams])` where `MyParams(RuntimeParams, total=False)` adds its own
keys. Every hook then receives `MyParams` instead of `Dict[str, Any]`, and `define_parameters()` is
*derived* from it by `params_from_typeddict` (`core/abstract_pipeline.py`) — so validation,
defaults, CLI prompts and the generated OpenAPI routes all follow from the same declaration. A
hand-written `define_parameters()` override still wins.

`format="date" | "datetime"` (fields of `Param` and `PipelineParameter`) is checked in
`PipelineParameter.validate`, so every way in has it. A wrong declaration raises only in a params
type. A hand-written one is first read after registration, where raising would stop the pipeline
list for all: `problem()` returns the text, `project_problems()` lists it, `validate_parameters`
refuses the runs. Both methods are the author's code and can raise: `project_problems()` reports that
as the pipeline's problem and goes on. Read the format through `date_format`, which is None for a wrong one.
`timezone=` is done in `apply_defaults`, which every way in calls before it validates, and some
twice: `PipelineParameter.for_hooks` must give the same text the second time. Rows, the DLQ and
schedules keep what was sent; a job carries the converted text.
With `text_format=` the text no longer says its zone, so `apply_defaults` marks it (`WrittenMoment`,
`core/moments.py`); only the mark passes the check. After the check, before any hook, call
`plain_moments`. A new way to run a pipeline needs both.

`day: date` is a `str` parameter with `format="date"` and `as_object` (set only by
`params_from_typeddict`), so the API, console and CLI see the text form. `apply_defaults` makes the
`ParamDate`; a job message and a parked plan hold text (`to_json_safe` writes a `ParamDate` by its
`str()`, which needs `__slots__ = ()`), and `job_runner.read_params` makes objects again. A new
place that reads params back from JSON calls it; one that saves them calls `without_objects`, which
writes declared keys only, since another key would come back as text, and raises when a step put
something else in one: the job is then not parked. `BaseSource.__init__` writes the text into a
source's config, and the testing kit runs every source of a
pipeline that declares one as a worker rebuilds it; not a metaclass, which stops a source
that is also a `Protocol` or a pydantic model from loading. The class is the mark: a `date` the author made is bound and passed on as it is.
`since: datetime` is the same with `ParamMoment`, in the pipeline's `timezone` (`params_from_typeddict`
gets it). It overrides arithmetic and comparison: Python counts two datetimes of one zone by the
clock, so windows lost or repeated an hour on the nights it changes. `own_dates` puts a `datetime`
from `define_jobs` on that clock at planning. `timezone` is the author's own attribute, not checked,
on a pipeline without such a parameter (`counts_in_its_zone`).

**Declaring one is the recommended style, not a requirement.** A pipeline with no parameters of its
own uses `AbstractPipeline[RuntimeParams]`, so nobody needs an empty TypedDict. Every pipeline under
`pipelines/` and `tests/e2e/test_pipelines/` declares one; an unsubscripted `AbstractPipeline` (many
in `tests/unit/`) still registers and runs, with no warning, and its hooks get `Any`.

Notes:
- `P` defaults to `Any` (PEP 696, via `typing_extensions`), **not** to `RuntimeParams`. That is what
  keeps the ~130 unsubscripted `AbstractPipeline` subclasses working: defaulting to `RuntimeParams`
  makes every pre-existing hook annotated `Dict[str, Any]` a Liskov violation.
- TypedDicts are closed, so a pipeline that declares `MyParams` must also declare the enrichment
  keys its own code *writes* into `runtime_params` (see
  `tests/e2e/test_pipelines/runtime_params_enrichment_pipeline.py`). Untyped pipelines are
  unaffected.
- `reflowfy test` / `reflowfy.testing` give hooks every reserved key a worker job has
  (`preview_runtime_params`: batch 1 of 1, a first attempt), so a hook reading one behaves the same
  in both. `total_batches` counts only checkpoint batches that hold jobs.
- Reserved keys are all optional because the execution context is built per job:
  `define_source`/`define_jobs` run before `execution_id` et al. exist. Read them with `.get()`.
- `FRAMEWORK_KEYS` cannot be `define_parameters()` names or `job(...)` params (the framework writes
  them over any value). A key with a default is never required, and defaults are copied per run.
- `PushPipeline` injects **`records`** (the caller's whole pushed list) and declares that parameter
  for you — do not put it in `define_parameters()`. It lives on `RuntimeParams` beside
  `pushed_records`, and `define_jobs` is the only hook that reads it. No job receives `records`
  (`PushPipeline.execution_only_params`, applied by `ResolvedPlan.job_params`); see "PushPipeline"
  below.
- `BaseTransformation.apply` deliberately keeps `Dict[str, Any]` — a transformation is shared across
  pipelines, so it cannot name one pipeline's params type.
- Worked examples: `typed_params_pipeline.py` (+ `tests/e2e/test_typed_params.py`),
  `push_api_advanced_pipeline_test.py`, `define_jobs_test_pipeline.py`. Derivation is unit-tested in
  `tests/unit/test_typed_runtime_params.py`.

## Typed records and hook returns

`reflowfy` exports the names a pipeline author needs to annotate a hook without a deep import:
`Record` (`Dict[str, Any]`), `Records` (`List[Record]`), `Transformations`
(`Sequence[BaseTransformation]`), `Destinations` (one destination, a bare per-record class, or a
sequence of them — what `define_destination` returns), plus `BaseSource` and `BaseDestination`.
`Record`/`Records`/`TypedRecord` live in `core/types.py`; `Transformations` beside
`BaseTransformation` in `transformations/base.py` (so `core` never imports transformations).

**Top-level exports.** Everything a pipeline author touches is importable from `reflowfy`:
connectors (`elastic_source`, `sql_source`, `s3_source`, `id_based_api_source`, `mock_source`,
`kafka_destination`, `api_destination`, `s3_destination`, `console_destination`, `fan_out`),
`secret`, `RetryConfig`/`JobRetryConfig`, `ExecutionSummary`/`run_pipeline`, and the errors
(`PermanentDestinationError`, `SecretError`, `SourceRoundTripError`, `SourceContractError`,
`SqlTemplateError`, …), and `AsyncSource` beside `BaseSource`. `s3_source`/`s3_destination`
(optional boto3) and `run_pipeline` (pulls in the manager's database layer) load on first use
through a module `__getattr__`, with `TYPE_CHECKING` imports so they stay typed;
`tests/unit/test_top_level_exports.py` checks every `__all__` name resolves.

They are aliases, not a second generic parameter. The framework's own signatures stay `List[Any]`
because a source may yield non-dict records (raw S3 text, scalars), and `List[Any]` accepts a
`Records`-annotated override — so `AbstractPipeline` did **not** need an `R` TypeVar next to `P`.

`@transformation` is typed `Callable[[TransformFn], type[BaseTransformation]]` with `TransformFn =
Callable[[Any, Any], Any]`. `Any` in every position on purpose: it rejects a wrong-arity function
(the mistake that used to reach production as a runtime `TypeError`) without rejecting an author who
annotates `runtime_params` with their own params TypedDict — a closed TypedDict is not assignable
from `Dict[str, Any]`.

**Prefer `@transformation` over subclassing `BaseTransformation` whenever a
pipeline's own params type should be checked inside the transformation.**
`BaseTransformation.apply(self, records, runtime_params: Dict[str, Any])` can't
be narrowed on a subclass to a specific params TypedDict — mypy/pyright reject
that override as an LSP violation (a parameter type may only widen, never
narrow). A `@transformation`-decorated function has no such override relationship,
so it can be annotated with the pipeline's real params type and get full
checking — mypy validates a function's body against its own annotations
regardless of what the decorator turns the name into afterward:

```python
class ElasticTestParams(RuntimeParams, total=False):
    filter_status: Annotated[NotRequired[Literal["active", "inactive"]], Param(default="active")]

@transformation("enrich_processing_info")
def enrich_processing_info(records: Records, runtime_params: ElasticTestParams) -> Records:
    runtime_params["filter_staus"]  # mypy: TypedDict has no key "filter_staus" — caught
    ...
```

Reach for a `BaseTransformation` subclass only when the transformation needs
its own constructor state (e.g. `FilterByStatus(allowed_status="active")`) —
a plain function can't carry that.

**`TypedRecord[T]`** (`core/types.py`) is the shaped record: a generic TypedDict `{"data": T}`.
Describe what the source returns (`class Order(TypedDict)`), annotate with
`List[TypedRecord[Order]]`, and subclass it for keys transformations add (`class
TaxedOrder(TypedRecord[Order]): tax: NotRequired[float]`). It is a new name, not a change to
`Record`: a TypedDict is closed, so `Record` must stay `Dict[str, Any]` or every transformation that
adds a key breaks. `typing_extensions.TypedDict` because a generic TypedDict needs it on 3.10.

The package ships `reflowfy/py.typed` (PEP 561), so installs are type-checked by consumers. It is
registered in both `[tool.setuptools.package-data]` and `MANIFEST.in`.

Where a third-party library genuinely has no types, the suppression is **file-scoped, never
repo-wide**, with a header comment naming the library: `destinations/kafka.py`, `worker/consumer.py`
and `reflow_manager/dispatcher.py` (aiokafka ships no stubs), and `sources/s3.py`
(`reportTypedDictNotRequiredAccess`, because boto3-stubs marks `Key`/`Size`/`ETag` NotRequired).
That rule stays live everywhere else on purpose — it is what catches
`runtime_params["execution_id"]` subscripting on the all-optional `RuntimeParams`.
`boto3.client("s3", ...)` passes every argument explicitly: boto3 is typed by overloads on the
literal service name, and a `**kwargs` splat matches none of them, making the client and everything
derived from it Unknown.

## Validating records at runtime

The same TypedDict is checked against the real records with pydantic (`core/record_validation.py`),
opt in, on the pipeline class:

```python
class OrdersPipeline(AbstractPipeline[OrderParams]):
    record_type = TypedRecord[Order]   # checked right after fetch()
    on_invalid_record = "skip"         # "fail" (default) fails the job
    validate_steps = True              # check each step's output against its return annotation
```

- **Validate only, strict.** Records are never replaced by pydantic's output: it would coerce
  (`"3.5"` → float) and silently drop undeclared keys. Strict means what passes is what the
  annotated code sees; an `int` still passes as `float`. Undeclared keys do not fail. One
  `TypeAdapter(List[T])` per type, cached; ~2.7 µs per record.
- **After fetch** (`job_runner.check_record_type`): runs before `define_transformations`, which then
  sees only the kept records. `"fail"` raises `RecordValidationError` (a `PipelineError`): `record 3
  of 50 does not match TypedRecord[Order]: data.amount: missing`. `"skip"` drops them the way
  `SkipRecord` does, reason `invalid data.amount: missing`. The check is reported as an
  `AppliedStep` named `record_type` with `mode="validate"`, so the worker and `reflowfy test` show
  its time and skips with no extra code.
- **After each step** (`validate_steps`, `transformation_runner._check_step_output`): the promised
  type comes from `step_output_type` — an explicit `output_type` class attribute (a record type, not
  a list; how a `BaseTransformation` subclass declares one), else the `@transformation` function's
  `-> List[X]` (or `Tuple[X, ...]`) or the per-record function's `-> X | None`. `-> Records`,
  `List[Any]`, a `dict` type, no annotation or an unresolvable forward reference: unchecked. A
  mismatch is a bug in that step, so it **always** fails the job with `StepOutputError` (a
  `TransformationError` naming the step and `culprit_index`), whatever `on_invalid_record` says.
- Reasons and messages name a field path and pydantic's error type, never a value; list positions
  inside a record become `[]` (`data.items[].price: float_type`) so reasons group.

Observability: a skip is the existing record-skip path — `records_skipped`/`record_skip_reasons` in
the job's `stats`, the `… skipped N records` log line,
`reflowfy_records_skipped_total{transformation="record_type"}`. A failure is an ordinary `failed`
job whose `error_type` (stats and `reflowfy_jobs_failed_total`) is `RecordValidationError` (bad
source data) or `StepOutputError` (a step broke its contract), so the two are told apart from each
other and from other failures. Worked example: `pipelines/typed_records_pipeline.py` (`reflowfy test
typed_records`); tests: `tests/unit/test_record_validation.py`.
