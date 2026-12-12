---
name: reflowfy
description: Build, test and run data pipelines with the Reflowfy framework (sources, transformations, destinations, chaining pipelines). Use when the task involves a Reflowfy project, a `reflowfy` command, `AbstractPipeline`, `PushPipeline`, `@transformation`, `@destination`, `start_pipeline`, or moving data between Elasticsearch, SQL, S3, HTTP APIs and Kafka.
---

# Reflowfy

Written for reflowfy {{version}}.

Reflowfy moves data at scale. A pipeline pulls records from a source, runs transformations, and writes to destinations. Work is cut into jobs that workers run in parallel. You write the pipeline class; the framework does planning, dispatch, retries and state.

This file is a router. Read only the reference you need, with the file tool, when the task calls for it. Every reference path is relative to this folder.

## Workflow for any task

1. Scaffold: `reflowfy new pipeline <name>` (add `--push` if records are pushed in). Reusable parts: `reflowfy new source|destination|transformation <name>`.
2. Write the hooks (see `references/pipeline.md`).
3. Check it with no Docker: `reflowfy test <name> --no-input --json -p key=value`. It calls the real source, so an unreachable API fails it; `--dry-run` skips only the send. Fix what it reports. Offline, the check is step 4.
4. Add a test with `reflowfy.testing.run_pipeline` (see `references/testing.md`). It runs with no network.
5. Run the full stack only if asked: `reflowfy run --build`.

## Which reference to read

| If the task is about | Read |
| --- | --- |
| Class attributes, hooks, parameters, typed `runtime_params` | `references/pipeline.md` |
| Reading data, splitting work into jobs, custom sources, secrets | `references/sources.md` |
| Steps: batch, per-record, async, options, skipping records or jobs, validation | `references/transformations.md` |
| Writing data: Kafka, HTTP, fan-out, a destination per record | `references/destinations.md` |
| One pipeline starting another, schedules, `PushPipeline`, hooks that chain runs | `references/chaining.md` |
| Retries, dedup, rate limits, pause/cancel/retry, lifecycle hooks | `references/reliability.md` |
| `reflowfy test`, `reflowfy.testing`, fixtures, mocking HTTP | `references/testing.md` |
| CLI, HTTP API, metrics, logs, deploy, environment variables | `references/operations.md` |
| A whole request at once: paged API, filter and reshape, route to Kafka by field, optional audit, daily, deduplicated | `references/recipes.md` (start here, then adapt) |

## Rules that prevent the common mistakes

- A pipeline needs a class attribute `name`. If `__init__` raises, it is silently not registered: if it does not appear in `GET /pipelines` or `reflowfy test`, check construction first.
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

If a reference file cannot be opened, run `reflowfy docs <topic>` (topics: pipeline, sources, transformations, destinations, chaining, reliability, testing, operations, recipes) to print it.
