# Sources and cutting a run into jobs

## Built-in sources

| Factory | Key arguments | Notes |
| --- | --- | --- |
| `elastic_source` | `url`, `index`, `base_query`, `scroll`, `size`, `auth`, `verify_certs`, `docs_per_job`, `max_slices`, `pit_keep_alive`, `window_mode`, `retry` | `{{ param }}` templates in the query. `docs_per_job=N` plans `ceil(count/N)` jobs from one `search_after` pre-scan. Handles composite aggregations. |
| `sql_source` | `connection_url`, `query`, `id_column`, `time_column`, `batch_size`, `params`, `retry`, plus engine kwargs | `{{ value }}` becomes a bind parameter. Identifiers need `{{ name \| ident }}`. Lists become expanding binds. With `id_column`, `split()` cuts id ranges. |
| `s3_source` | `bucket`, `prefix`, `file_pattern`, `page_size`, `read_content`, `content_type`, `aws_access_key_id`, `aws_secret_access_key`, `region_name`, `endpoint_url`, `retry` | Needs optional `boto3`. Loaded on first use. `prefix` accepts templates. |
| `id_based_api_source` | `base_url`, `endpoint_template`, `ids`, `batch_size`, `method`, `headers`, `auth_type`, `auth_token`, `response_key`, `body`, `params`, `health_check_enabled`, `retry`, `timeout` | `{id}` in the template means one request per id. No `{id}` means one batch request with a body you build. Reads `pushed_records` in a `PushPipeline`. |
| `mock_source` | `data`, `batch_size` | In-memory data for tests and demos. `generate_sample_data(count)` helper. |
| `StaticSource` | `records` | What a `PushPipeline` uses when it has no `define_source`. A bare record list returned from `define_source` becomes one. |

## Elasticsearch window modes

- `window_mode="snapshot"` (default): all jobs read one point-in-time opened at planning, in exact `docs_per_job` windows. An Elasticsearch restart, or workers stopped longer than `pit_keep_alive` (30 minutes), fails every remaining job.
- `window_mode="range"`: windows are value ranges of the first `sort` key, and each job opens its own 5-minute PIT. A restart fails only jobs in flight; re-run them with `retry-failed`. Window sizes are approximate and live changes may or may not appear. Use it for long runs. On a numeric or date sort field the windows are cut from histogram counts (a few aggregation requests; 3M docs plan in ~1 s instead of ~1 min, also for 30 000 jobs); a keyword sort field falls back to the pre-scan. Documents without the sort field get one job of their own (a warning is logged when there are more than 2 × `docs_per_job` of them).

## Planning: how a run is cut into jobs

- **Default:** `define_jobs` calls `define_source`, and the source's `split()` yields narrowed sources, one per job.
- **Override `define_jobs`** to own the cut. Each element you return or `yield` is one job: a list of records, a `BaseSource`, or `job(records, **params)`. Yielding keeps memory constant for millions of jobs.
- `chunk(rows, size=N)` slices a list into job-sized lists.
- `job(records, **params)` gives one job its own params (tenant, shard, id). They merge into that job's `runtime_params` only.
- Jobs are written to Postgres in checkpoint groups of `CHECKPOINT_BATCH_SIZE`, in inserts of at most about 4 MiB (`PLAN_FLUSH_BYTES`); `plan_complete` is set only after the last job is saved.
- Records returned from `define_jobs` are saved in PostgreSQL with the job and travel inside its Kafka message. A job too large for a Kafka message (1 MiB by default) is sent as a reference, and the worker reads its records from PostgreSQL. Return re-fetching sources for large payloads all the same: they keep the database small. Upgrade the workers before the manager: an older worker skips such a message, and the job is sent again after `JOB_DISPATCH_LEASE_SECONDS`.

## Writing your own source

Subclass `BaseSource` (or `AsyncSource` for `async def fetch_async`). The subclass registers itself in `SourceFactory` under its class name, and every service discovers it on startup.

| Member | Role |
| --- | --- |
| `fetch(runtime_params, limit=None)` | Required. Return a list, tuple, `None`, or any iterable (a generator works). Anything else raises `SourceContractError`. |
| `health_check()` | Optional, true by default. A run never calls it; your own code can. |
| `split(runtime_params)` | Optional. Yield narrowed sources, one per job. Default is one job. |
| `from_config(config)` | Rebuilds the source on the worker. Default `cls(**config)`, or `cls(config)` for the old signature. |
| `resolve_parameters(runtime_params)` | The config with its templates filled. |
| `secret_fields` | Names credential keys so they are redacted. |
| `with_retry(RetryConfig)` or a `retry` class attribute | In-job retry of fetch. |

Planning proves the config round-trips (`SourceRoundTripError` if not). Reusable sources are plain functions returning a configured source; `reflowfy new source <name>` scaffolds one.
