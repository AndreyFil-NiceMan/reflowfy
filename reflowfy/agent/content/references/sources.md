# Sources and job planning

## Built-in sources

| Factory | Key arguments | Notes |
| --- | --- | --- |
| `elastic_source` | `url`, `index`, `base_query` (url, index and base_query are required; `base_query` is the query dict), `sort` (a list such as `[{"ts": "asc"}]`, a real field for `window_mode="range"`), `docs_per_job`, `size`, `scroll`, `auth`, `verify_certs`, `max_slices`, `pit_keep_alive`, `window_mode`, `retry` | `{{ param }}` in the query is filled from runtime params. `docs_per_job=N` plans `ceil(count / N)` jobs. |
| `sql_source` | `connection_url`, `query`, `id_column`, `batch_size`, `params`, `retry` | `{{ value }}` is a bound parameter. Identifiers need `{{ name \| ident }}`. A list becomes an expanding bind. With `id_column`, jobs are id ranges: `batch_size` is the id-range width (ids, not rows; sparse ids give smaller jobs). |
| `s3_source` | `bucket`, `prefix`, `file_pattern`, `page_size`, `read_content`, `content_type`, `aws_access_key_id`, `aws_secret_access_key`, `region_name`, `endpoint_url`, `retry` | Needs `boto3` installed. |
| `id_based_api_source` | `base_url`, `endpoint_template`, `ids`, `batch_size`, `method`, `headers`, `auth_type` (`"bearer"`, `"apikey"` or `"basic"`), `auth_token`, `health_check_enabled`, `response_key`, `body`, `params`, `retry` | `{id}` in the template: one request per id. No `{id}`: one batch request with a body you build. It also sends one request to the base endpoint as a health check (`health_check_enabled=False` turns it off). In a `PushPipeline` use `params["pushed_records"]` as the ids. |
| `mock_source` | `data`, `batch_size` | In-memory records for tests and demos. |

No built-in source pages a REST API (`page=1..N`): write a custom source, `split()` per page. See `recipes`.

`sql_source(time_column=)` is accepted but not used: time windows are not planned. Split by `id_column`, or own the cut with `define_jobs`.

Every source factory accepts `retry=RetryConfig(...)` to retry a failed fetch inside the job.

## Elasticsearch windows (`docs_per_job` only)

- `window_mode="snapshot"` (default): one point-in-time for the whole run; exact window sizes. An Elasticsearch restart fails all remaining jobs.
- `window_mode="range"`: windows are ranges of the first `sort` key (must be a real field), one short PIT per job. A restart fails only jobs in flight. Use it for long runs. On a numeric or date sort field planning is a few aggregation requests (seconds for millions of docs); a keyword field is planned by scanning every doc's sort key (one request per `size` docs), so sort range windows by a number or a date. Documents without the sort field are read by one extra job of their own.

## How a run is cut into jobs

- Default: `define_source` returns a source and its `split()` yields one narrowed source per job.
- Own the cut with `define_jobs` instead. Each element you return or `yield` is one job: a list of records, a source, or `job(records, **params)`. Yield to keep memory flat for millions of jobs.
- `chunk(rows, size=N)` slices a list into job-sized lists.
- `job(records, **params)` gives one job its own params (tenant, shard). They merge into that job's `runtime_params` only.
- Records returned from `define_jobs` travel inside the Kafka message. Keep a job under about 1 MB; return a re-fetching source for more.
- `define_jobs` runs on the manager: keep it cheap.

```python
# example: runs as-is
from reflowfy import AbstractPipeline, RuntimeParams, chunk, console_destination, job
from reflowfy.testing import run_pipeline


class ShardParams(RuntimeParams, total=False):
    pass


class ShardedPipeline(AbstractPipeline[ShardParams]):
    name = "sources_ref_sharded"

    def define_jobs(self, runtime_params: ShardParams):
        for tenant in ("a", "b"):
            yield job([{"n": 1}, {"n": 2}], tenant=tenant)  # tenant is this job's own param
        yield from chunk([{"n": 3}, {"n": 4}, {"n": 5}], size=2)

    def define_transformations(self, records, runtime_params):
        return []

    def define_destination(self, records, runtime_params):
        return console_destination()


result = run_pipeline("sources_ref_sharded")
assert len(result.sent) == 7
```

## Writing your own source

Subclass `BaseSource` (or `AsyncSource` with `async def fetch_async`). It registers itself under its class name when defined, and every service imports your `src/sources/` on startup.

| Member | Role |
| --- | --- |
| `fetch(runtime_params, limit=None)` | Required. Return a list, tuple, `None`, or any iterable (a generator works). Anything else raises `SourceContractError`. |
| `health_check()` | Required. Return a bool. |
| `split(runtime_params)` | Optional. Yield narrowed sources, one per job. Default: one job. |
| `from_config(config)` | Rebuilds the source on the worker. Default `cls(**config)`, or `cls(config)` if `__init__(self, config)`. |
| `secret_fields` | Class tuple naming credential keys so they are redacted. |
| `retry` | Class attribute or `with_retry(RetryConfig)`: retry fetch in the job. |

The config must be JSON-serializable and rebuild an equal source, or planning raises `SourceRoundTripError`. `split()` must not fetch bulk data.

**Record shape.** Records from `define_jobs` / `job(...)` are not wrapped either: wrap them as `{"data": ...}` if your steps read `record["data"]`. The framework does not wrap what `fetch` returns. Built-in sources yield `{"data": item}` and the steps, `make_records` and `value_field="data"` assume it, so wrap your items the same way. A credential in the config is `secret("ENV")` plus its key in `secret_fields` (see `recipes`).

```python
# example: runs as-is
from typing import Any, Dict, Iterator, List, Optional

from reflowfy import BaseSource, chunk
from reflowfy.testing import run_pipeline


class NumbersSource(BaseSource):
    def __init__(self, start: int, stop: int, per_job: int = 5):
        super().__init__({"start": start, "stop": stop, "per_job": per_job})

    def split(self, runtime_params: Dict[str, Any]) -> Iterator["NumbersSource"]:
        cfg = self.config
        for lo in range(cfg["start"], cfg["stop"], cfg["per_job"]):
            yield NumbersSource(lo, min(lo + cfg["per_job"], cfg["stop"]), cfg["per_job"])

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> List[Any]:
        return [{"n": n} for n in range(self.config["start"], self.config["stop"])]

    def health_check(self) -> bool:
        return True


assert NumbersSource.from_config({"start": 0, "stop": 3, "per_job": 5}).fetch({}) == [
    {"n": 0},
    {"n": 1},
    {"n": 2},
]
```

Reusable sources are plain functions that return a configured source (`reflowfy new source <name>` scaffolds one).

## Without the services

`elastic_source` and `s3_source` need their service to read. Offline you can verify: they construct, the config is JSON, a `secret()` is a reference (see below), and `reflowfy test` fails cleanly with a connection error; pytest raises `UnmockedCallError` naming the first call (`POST /<index>/_count`). `docs_per_job` planning and `window_mode="range"` reads need a real or stub cluster. An S3 stub that answers `ListObjectsV2` with XML makes `s3_source` fully testable. State what you could not run.

## Secrets

`secret("ENV_NAME")` carries the value of an environment variable but serializes as a reference, so the credential never travels in a job message. Each worker reads it from its own environment. Set the variable on the manager and the workers. To prove it in a test: `from reflowfy.factories import SourceFactory`, `SourceFactory.serialize(source)` gives `{"type": ..., "config": {... {"$secret": "ENV"} ...}}`, assert the value is not in `json.dumps(...)`, change the variable, `SourceFactory.create(type, config)` reads the worker's value, and an unset variable raises `SecretError`. A literal credential in a source config logs `literal_secret_serialized`.

```python
from reflowfy import secret, sql_source

source = sql_source(connection_url=secret("EVENTS_DB_URL"), query="SELECT 1")
```
