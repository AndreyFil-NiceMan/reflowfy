---
name: reflowfy
description: Build, test and run data pipelines with the Reflowfy framework (sources, transformations, destinations, chaining pipelines). Use when the task involves a Reflowfy project, a `reflowfy` command, `AbstractPipeline`, `PushPipeline`, `@transformation`, `@destination`, `start_pipeline`, or moving data between Elasticsearch, SQL, S3, HTTP APIs and Kafka.
---

# Reflowfy

Written for reflowfy {{version}}.

Reflowfy moves data at scale. A pipeline pulls records from a source, runs transformations, and writes to destinations. Work is cut into jobs that workers run in parallel. You write the pipeline class; the framework does planning, dispatch, retries and state.

This file is a router. The documentation pages are not copied here: read the one you need when the task calls for it, by its id (the right column below), through the `reflowfy-docs` MCP tools:

- `get_page` with the id (`core-concepts/sources`), its last part when unique (`retries`), or a topic name (`pipeline`, `testing`);
- `search_docs` with a question, when you do not know the page;
- `list_pages` for every page by section.

Pages link to each other by relative `.md` paths: the target's id is that path without `.md`. If the `reflowfy-docs` tools are missing, do not guess the API from memory: tell the user to run `reflowfy skill install --docs-url <their reflowfy-docs address>` and restart the agent.

## Workflow for any task

1. Scaffold: `reflowfy new pipeline <name>` (add `--push` if records are pushed in). Reusable parts: `reflowfy new source|destination|transformation <name>`.
2. Write the hooks (see `core-concepts/pipelines/abstract-pipeline`).
3. Check it with no Docker: `reflowfy test <name> --no-input --json -p key=value`. It calls the real source, so an unreachable API fails it; `--dry-run` skips only the send. Fix what it reports. Offline, the check is step 4.
4. Add a test with `reflowfy.testing.run_pipeline` (see `testing/testing-pipelines`). It runs with no network.
5. Run the full stack only if asked: `reflowfy run --build`.

## Which page to read

| If the task is about | Read |
| --- | --- |
| A whole request at once: paged API, filter and reshape, route to Kafka by field, optional audit, daily, deduplicated | `recipes` (start here, then adapt) |
| How a run works: planning, jobs, workers | `core-concepts/pipelines/pipeline-basics` |
| Class attributes and hooks of a pipeline | `core-concepts/pipelines/abstract-pipeline` |
| Records pushed in the `/run` body, `PushPipeline` | `core-concepts/pipelines/push-pipeline` |
| Parameters, typed `runtime_params`, reserved keys | `core-concepts/pipelines/pipeline-parameters` |
| Record types and runtime validation | `core-concepts/pipelines/typed-records` |
| Reading data, splitting work into jobs | `core-concepts/sources`, then `sources/<elasticsearch, sql, api, s3>` |
| A source of your own | `sources/custom-sources` |
| Credentials (`secret()`), redaction, the API token | `core-concepts/secrets-and-auth` |
| Steps: batch, options, `should_apply_transformation` | `core-concepts/transformations` |
| Per-record and async steps, concurrency, timeouts, `on_error` | `core-concepts/per-record-and-async` |
| Dropping records or jobs (`SkipRecord`, `SkipJob`) | `core-concepts/skipping` |
| Writing data | `core-concepts/destinations`, then `destinations/<kafka, rabbitmq, ibm-mq, api, s3, console>` |
| A destination per record, several destinations, `fan_out` | `destinations/per-record-destinations` |
| Local vs distributed mode | `core-concepts/execution-modes` |
| Runs, the HTTP API, pause/cancel/retry-failed, rate limits | `operations/executions` |
| Step retries, `job_retry` | `operations/retries` |
| Deduplication, `dedup_key` | `operations/deduplication` |
| Cron schedules, running later | `operations/scheduling` |
| One pipeline starting another, lifecycle hooks | `operations/chaining` |
| Logs, metrics, job stats | `operations/observability` |
| `reflowfy.testing`, fixtures, mocking HTTP | `testing/testing-pipelines` |
| A CLI command | `cli/<init, new, run, build, deploy, check, test>` |
| Project layout, environment variables | `getting-started/project-structure`, `getting-started/configuration` |
| Docker Compose, Kubernetes | `deployment/docker-compose`, `deployment/kubernetes` |

## Rules that prevent the common mistakes

- A pipeline needs a class attribute `name`. If `__init__` raises, it is not registered (an error is logged): if it does not appear in `GET /pipelines` or `reflowfy test`, check construction first.
- Never store per-execution state on `self`. One instance serves many concurrent runs.
- Import from `reflowfy` (`from reflowfy import AbstractPipeline, transformation, ...`), not from deep modules.
- Declare parameters as a TypedDict: `class P(RuntimeParams, total=False)` and `AbstractPipeline[P]`. Do not hand-write `define_parameters()` unless the parameters are computed at startup.
- `define_source` and `define_jobs` run on the manager before the execution context exists: reserved keys like `execution_id` are absent there. Read reserved keys with `.get()`.
- Prefer `@transformation` (batch) or `@transformation(per_record=True)` over subclassing `BaseTransformation`.
- A per-record step returns one dict, a list of dicts, or `None`. Raise `SkipRecord("short fixed reason")` to drop one record, `SkipJob("why")` to drop the whole job. Reasons are counted as metrics: never put record values in them.
- Sources must be rebuildable from config on a worker. Credentials go through `secret("ENV_NAME")`, never literals. The variable goes in `.env.pipelines` (`reflowfy test` and docker compose read it; `.env` is Reflowfy's own settings and does not reach the containers); on the cluster, in a Secret passed with `reflowfy deploy --env-from-secret`.
- SQL: values in `{{ }}` are bound parameters; identifiers need `{{ name | ident }}`. Never build SQL by string concatenation.
- **Pushed records are raw**: in a `PushPipeline` (without `define_source`) a step and `result.sent` see the caller's dicts as they were pushed, not `{"data": ...}`. Pulled records from built-in sources are wrapped. To fetch with them, implement `define_source(self, records, runtime_params)`: called once per job with its share. Records another pipeline sends (`pipeline_destination`) are whole, so take the id out: `ids = [r["data"]["id"] for r in records]`; never pass whole records where a source takes ids.
- `on_error="skip"` turns a bug in your step (a `KeyError` from the wrong record shape) into a silent skip and the job still succeeds. In tests, assert `result.skip_reasons` is what you expect, not just `assert_ok`. It also hides an outage from `job_retry`: every record is skipped, the job completes, nothing is retried. Skip per-record errors (a 404 for one id); let a dependency outage fail the job.
- A `RecordTransformation` that keeps a client in `setup()` must be built inside `define_transformations` (`return [MyStep()]`), never kept in a module-level variable: one instance would be shared by concurrent jobs.
- To drop a job whose records were all skipped, end `define_transformations` with a batch step that raises `SkipJob("...")` on an empty list. An empty fetch runs no step at all.
- A custom source's `fetch` returns what you give it; built-in sources wrap each item as `{"data": item}`. Do the same so steps read `record["data"][...]`.
- `dedup_key = "field"` indexes the top-level record; for wrapped records use `staticmethod(lambda record, params: record["data"]["id"])`. Dedup holds for `CONTENT_DEDUP_RETENTION_HOURS` (default 24), then the record is sent again: for "never twice", also make the destination idempotent (Kafka key, upsert), and say so in your report.
- Fetched values are JSON types: a `date`, `datetime` or `Decimal` from a source (PostgreSQL `NUMERIC`) arrives as a **string**. Declare them as `str` in a `record_type`, or cast in the SQL (`amount::float8`).
- `sql_source(batch_size=N)` is an id-range width, not a row count. Templates are filled from the run's params; a day is `day: date` in the params type and a moment `since: datetime`; hooks get those objects, `{{ }}` and SQL their text, and the moment is on the clock of the pipeline's `timezone` attribute (Israel time unless set). As text, a day is a `str` with `Param(format="date")` (`2026-12-27`), a moment `Param(format="datetime")` (`2026-12-27T15:30:00Z`, in PostgreSQL `{{ since }}::timestamptz`): other text is refused before the run, and hooks get the text. `timezone="Asia/Jerusalem"` beside `format="datetime"` gives the hooks that zone's clock (`2026-12-27T17:30:00+02:00`), and `text_format="%Y-%m-%d %H:%M:%S"` writes it that way (`2026-12-27 17:30:00`, for `::timestamp`).
- A Kafka `topic` is not templatable: choosing the topic per record is what `@destination(per_record=True)` is for. A value that only varies inside one topic (key, header, URL id) is a `{field}` template on one destination.
- `kafka_destination` does not read `KAFKA_SASL_*` for you: pass `security_protocol`, `sasl_mechanism`, `sasl_username`, `sasl_password` (from env) when the cluster needs them.
- The scaffold sets a placeholder `rate_limit`; keep it only if you mean to throttle (unset means unlimited).
- A scaffolded test reports xfail while the pipeline is not implemented, then checks what was sent: adapt its records. The scaffold's `.gitignore` keeps `.env` (it holds the Kafka password) out of git; commit `uv.lock`, which `reflowfy build` needs.
- Transformation, destination and pipeline names are global and must be unique (they are metric labels): prefix them with the project or feature.
- Records from `define_jobs`/`job(...)` are not wrapped either; wrap them if your steps read `record["data"]`.
- Never log record contents or credentials. `get_logger(__name__)` is the logger `reflowfy.<module>`: in a `caplog` test filter on `logger.name`, and see `extra=` fields with `LOG_JSON=true` (`reflowfy test` prints plain text).
- In `reflowfy.testing`, `result.sent` is every record sent; per job, `job.records` are the records and `job.sent` is only a flag.
- Custom source: `split()` runs on the manager, `fetch()` on workers, so `fetch` must reach its data from any worker (URL, database, a shared volume), and the config must equal the constructor's arguments so `cls(**config)` rebuilds it.
- In your final report, list what you could not verify (Kafka sends, dedup, schedules, real API). Do not claim a requirement is met because the code is written.
- Do not add per-record `concurrency=` to Kafka destinations (removed). Kafka sends a job as one batch.
- To start another pipeline, use `start_pipeline` or `pipeline_destination` (they start after the job succeeds and survive retries), not an HTTP call to `/run`.

## Naming and layout

```
src/pipelines/       one module per pipeline (subfolders become Swagger tags)
src/sources/         reusable source factories (plain functions)
src/destinations/    reusable destination factories and per-record routers
src/transformations/ reusable @transformation functions
src/queries/         query templates, read with self.load_query("file.sql"), or load_query imported from reflowfy in a decorated function
```
