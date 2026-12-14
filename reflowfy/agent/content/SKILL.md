---
name: reflowfy
description: Build, test and run data pipelines with the Reflowfy framework (sources, transformations, destinations, chaining pipelines). Use when the task involves a Reflowfy project, a `reflowfy` command, `AbstractPipeline`, `PushPipeline`, `@transformation`, `@destination`, `start_pipeline`, or moving data between Elasticsearch, SQL, S3, HTTP APIs and Kafka.
---

# Reflowfy

Written for reflowfy {{version}}.

Reflowfy moves data at scale. A pipeline pulls records from a source, runs transformations, and writes to destinations. Work is cut into jobs that workers run in parallel. You write the pipeline class; the framework does planning, dispatch, retries and state.

This file is a router. The `docs/` folder beside it holds the Reflowfy documentation site's pages, as bundled with this release. Read only the page you need, with the file tool, when the task calls for it. Every path is relative to this folder, and pages link to each other with relative paths. Each page names its online address under the title; prefer the bundled copy, which matches the installed version.

## Workflow for any task

1. Scaffold: `reflowfy new pipeline <name>` (add `--push` if records are pushed in). Reusable parts: `reflowfy new source|destination|transformation <name>`.
2. Write the hooks (see `docs/core-concepts/pipelines/abstract-pipeline.md`).
3. Check it with no Docker: `reflowfy test <name> --no-input --json -p key=value`. It calls the real source, so an unreachable API fails it; `--dry-run` skips only the send. Fix what it reports. Offline, the check is step 4.
4. Add a test with `reflowfy.testing.run_pipeline` (see `docs/testing/testing-pipelines.md`). It runs with no network.
5. Run the full stack only if asked: `reflowfy run --build`.

## Which page to read

| If the task is about | Read |
| --- | --- |
| A whole request at once: paged API, filter and reshape, route to Kafka by field, optional audit, daily, deduplicated | `docs/recipes.md` (start here, then adapt) |
| How a run works: planning, jobs, workers | `docs/core-concepts/pipelines/pipeline-basics.md` |
| Class attributes and hooks of a pipeline | `docs/core-concepts/pipelines/abstract-pipeline.md` |
| Records pushed in the `/run` body, `PushPipeline` | `docs/core-concepts/pipelines/push-pipeline.md` |
| Parameters, typed `runtime_params`, reserved keys | `docs/core-concepts/pipelines/pipeline-parameters.md` |
| Record types and runtime validation | `docs/core-concepts/pipelines/typed-records.md` |
| Reading data, splitting work into jobs | `docs/core-concepts/sources.md`, then `docs/sources/<elasticsearch, sql, api, s3>.md` |
| A source of your own | `docs/sources/custom-sources.md` |
| Credentials (`secret()`), redaction, the API token | `docs/core-concepts/secrets-and-auth.md` |
| Steps: batch, options, `should_apply_transformation` | `docs/core-concepts/transformations.md` |
| Per-record and async steps, concurrency, timeouts, `on_error` | `docs/core-concepts/per-record-and-async.md` |
| Dropping records or jobs (`SkipRecord`, `SkipJob`) | `docs/core-concepts/skipping.md` |
| Writing data | `docs/core-concepts/destinations.md`, then `docs/destinations/<kafka, api, console>.md` |
| A destination per record, several destinations, `fan_out` | `docs/destinations/per-record-destinations.md` |
| Local vs distributed mode | `docs/core-concepts/execution-modes.md` |
| Runs, the HTTP API, pause/cancel/retry-failed, rate limits | `docs/operations/executions.md` |
| Step retries, `job_retry` | `docs/operations/retries.md` |
| Deduplication, `dedup_key` | `docs/operations/deduplication.md` |
| Cron schedules, running later | `docs/operations/scheduling.md` |
| One pipeline starting another, lifecycle hooks | `docs/operations/chaining.md` |
| Logs, metrics, job stats | `docs/operations/observability.md` |
| `reflowfy.testing`, fixtures, mocking HTTP | `docs/testing/testing-pipelines.md` |
| A CLI command | `docs/cli/<init, new, run, build, deploy, check, test, docs>.md` |
| Project layout, environment variables | `docs/getting-started/project-structure.md`, `docs/getting-started/configuration.md` |
| Docker Compose, Kubernetes | `docs/deployment/docker-compose.md`, `docs/deployment/kubernetes.md` |

## Rules that prevent the common mistakes

- A pipeline needs a class attribute `name`. If `__init__` raises, it is not registered (an error is logged): if it does not appear in `GET /pipelines` or `reflowfy test`, check construction first.
- Never store per-execution state on `self`. One instance serves many concurrent runs.
- Import from `reflowfy` (`from reflowfy import AbstractPipeline, transformation, ...`), not from deep modules.
- Declare parameters as a TypedDict: `class P(RuntimeParams, total=False)` and `AbstractPipeline[P]`. Do not hand-write `define_parameters()` unless the parameters are computed at startup.
- `define_source` and `define_jobs` run on the manager before the execution context exists: reserved keys like `execution_id` are absent there. Read reserved keys with `.get()`.
- Prefer `@transformation` (batch) or `@transformation(per_record=True)` over subclassing `BaseTransformation`.
- A per-record step returns one dict, a list of dicts, or `None`. Raise `SkipRecord("short fixed reason")` to drop one record, `SkipJob("why")` to drop the whole job. Reasons are counted as metrics: never put record values in them.
- Sources must be rebuildable from config on a worker. Credentials go through `secret("ENV_NAME")`, never literals.
- SQL: values in `{{ }}` are bound parameters; identifiers need `{{ name | ident }}`. Never build SQL by string concatenation.
- **Pushed records are raw**: in a `PushPipeline` (without `define_source`) a step and `result.sent` see the caller's dicts as they were pushed, not `{"data": ...}`. Pulled records from built-in sources are wrapped.
- `on_error="skip"` turns a bug in your step (a `KeyError` from the wrong record shape) into a silent skip and the job still succeeds. In tests, assert `result.skip_reasons` is what you expect, not just `assert_ok`.
- A custom source's `fetch` returns what you give it; built-in sources wrap each item as `{"data": item}`. Do the same so steps read `record["data"][...]`.
- `dedup_key = "field"` indexes the top-level record; for wrapped records use `staticmethod(lambda record, params: record["data"]["id"])`.
- `kafka_destination` does not read `KAFKA_SASL_*` for you: pass `security_protocol`, `sasl_mechanism`, `sasl_username`, `sasl_password` (from env) when the cluster needs them.
- The scaffold sets a placeholder `rate_limit`; keep it only if you mean to throttle (unset means unlimited).
- Scaffolded tests are `xfail(strict=True)`: delete the marker when you implement the pipeline, or the passing test fails the suite. The scaffold has no `.gitignore` (add `__pycache__/`, `.venv/`, `.env`) and `reflowfy build` needs `uv.lock`.
- Transformation, destination and pipeline names are global and must be unique (they are metric labels): prefix them with the project or feature.
- Records from `define_jobs`/`job(...)` are not wrapped either; wrap them if your steps read `record["data"]`.
- Never log record contents or credentials.
- In your final report, list what you could not verify (Kafka sends, dedup, schedules, real API). Do not claim a requirement is met because the code is written.
- Do not add per-record `concurrency=` to Kafka destinations (removed). Kafka sends a job as one batch.
- To start another pipeline, use `start_pipeline` or `pipeline_destination` (they start after the job succeeds and survive retries), not an HTTP call to `/run`.

## Naming and layout

```
src/pipelines/       one module per pipeline (subfolders become Swagger tags)
src/sources/         reusable source factories (plain functions)
src/destinations/    reusable destination factories and per-record routers
src/transformations/ reusable @transformation functions
src/queries/         query templates, read with self.load_query("file.sql")
```

If a page cannot be opened, run `reflowfy docs <page>` to print it (for example `reflowfy docs operations/retries`; `reflowfy docs` lists them all).
