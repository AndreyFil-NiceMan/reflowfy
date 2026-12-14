# Elasticsearch Source

> Online: https://reflowfy.dev/sources/elasticsearch

`elastic_source` reads documents (or composite-aggregation buckets) from Elasticsearch. By default a run is **one job** that scrolls through every matching document; set `docs_per_job` to spread the run over many jobs and workers.

## Import

```python
from reflowfy import elastic_source
```

## Configuration

| Parameter | Type | Default | Description |
|---|---|---|---|
| `url` | `str` | required | Elasticsearch URL |
| `index` | `str` | required | Index or index pattern |
| `base_query` | `dict` | required | Query body (`query`, `sort`, `_source`, `aggs`...). Supports `{{ param }}` templates |
| `size` | `int` | `1000` | Documents per search page (and per pre-scan page when planning needs one) |
| `scroll` | `str` | `"2m"` | Scroll timeout per page, used when a job scrolls |
| `auth` | `tuple` | `None` | `(username, password)` for basic auth. Pass the password as `secret("ENV")` |
| `verify_certs` | `bool` | `True` | Verify TLS certificates |
| `docs_per_job` | `int` | `None` | Plan `ceil(count / docs_per_job)` jobs. Unset: one job |
| `max_slices` | `int` | `1024` | Upper bound on the number of jobs `docs_per_job` plans |
| `window_mode` | `str` | `"snapshot"` | `"snapshot"` or `"range"`; how `docs_per_job` windows are read (see below) |
| `pit_keep_alive` | `str` | `"30m"` | Lifetime of the point-in-time a snapshot run reads from |
| `retry` | `RetryConfig` | `None` | Retry a failed fetch inside the job. See [Retries](../operations/retries.md) |

Each record is `{"data": hit["_source"]}`, plus `"fields"` when the hit has `fields` (from `fields`, `script_fields` or `stored_fields` in the query).

## Example

```python
from reflowfy import AbstractPipeline, RuntimeParams, console_destination, elastic_source, secret


class LogsPipeline(AbstractPipeline[RuntimeParams]):
    name = "logs_pipeline"

    def define_source(self, runtime_params: RuntimeParams):
        return elastic_source(
            url="https://elasticsearch:9200",
            index="app-logs-*",
            base_query={
                "query": {"range": {"@timestamp": {"gte": "now-1d/d", "lt": "now/d"}}},
                "sort": [{"@timestamp": "asc"}],
            },
            auth=("reader", secret("ELASTIC_PASSWORD")),
            docs_per_job=5000,
        )

    def define_transformations(self, records, runtime_params):
        return []

    def define_destination(self, records, runtime_params):
        return console_destination()
```

## How a run is cut into jobs

The manager first counts the matching documents; a query that matches nothing plans no jobs.

- **Without `docs_per_job`** the run is one job: one worker scrolls through every match, `size` documents per page. Fine for small result sets; nothing runs in parallel.
- **With `docs_per_job=N`** the manager plans `min(ceil(count / N), max_slices)` jobs. In snapshot mode it finds the window boundaries with one `search_after` pre-scan of the sort keys (no document bodies), so it scales past `index.max_result_window`; range mode usually cuts them from counts instead (see [Planning range windows](#planning-range-windows)). No documents are fetched while planning.

`docs_per_job=1` gives one job per document. On large result sets that is a very large number of jobs (each its own message, database row and query), so pick a larger value unless you need per-document isolation.

## Window modes

`window_mode` applies only with `docs_per_job`.

| | `"snapshot"` (default) | `"range"` |
|---|---|---|
| What a job reads | An exact window of `docs_per_job` documents from one point-in-time (PIT) opened at planning | A value range `(a, b]` of the **first `sort` key**, under a short PIT the job opens for itself |
| Consistency | The whole run sees the index as it was when the run started | Documents indexed or deleted during the run may or may not appear |
| Job sizes | Exact | Approximate: documents sharing a boundary value stay in one window |
| Elasticsearch restart | Destroys the shared PIT: every remaining job fails with `No search context found` | Fails only the jobs in flight |
| Requirements | None (sorts by `_shard_doc` if the query has no sort) | `base_query["sort"]` must start with a real field (not `_doc`, `_shard_doc` or `_score`) |

Use `"range"` for long runs:

```python
elastic_source(
    url="http://elasticsearch:9200",
    index="events-*",
    base_query={"query": {"match_all": {}}, "sort": [{"@timestamp": "asc"}]},
    docs_per_job=10_000,
    window_mode="range",
)
```

After an Elasticsearch restart in range mode, re-run the failed jobs with `POST /executions/{id}/retry-failed` (see [Executions](../operations/executions.md)). A field whose values are all equal cannot be cut and gives one big job.

### Planning range windows

How long planning takes depends on the type of the first sort field:

- **A number or a date:** the window edges are cut from document counts (a few aggregation requests), so planning takes seconds even for millions of documents. A window that needs only part of a value bucket is cut inside it in proportion, so jobs stay close to `docs_per_job`.
- **A keyword field** (or when the cluster refuses the aggregation, for example a lower `search.max_buckets`): planning falls back to scanning every document's sort key, one request per `size` documents. That can take a minute on millions of documents, so **sort range windows by a number or a date**.

**Documents without the sort field** match no range. Planning counts them and adds one extra job that reads exactly those. If there are more than twice `docs_per_job` of them, the manager logs the warning `range_missing_sort_field`, since that one job holds them all.

Each plan logs `range_windows_planned` on the manager, with `method` (`histogram` or `scan`), `fallback_reason`, `windows`, `missing_docs`, `requests` and `duration_seconds`.

### `pit_keep_alive`

In snapshot mode every job searches the PIT opened at planning, and each search extends it. `pit_keep_alive` only has to cover the gap between two consecutive fetches, not the whole run. If that gap can exceed 30 minutes (a very low rate limit, workers stopped for a while), raise it, or use `window_mode="range"`. An expired PIT fails the remaining jobs with `No search context found`.

## Parameters in the query

String values anywhere in the configuration accept `{{ param }}` templates, filled from the run's parameters (as strings). Plain Python in `define_source` works just as well and keeps the types:

```python
from typing import Literal

from typing_extensions import Annotated, NotRequired

from reflowfy import AbstractPipeline, Param, RuntimeParams, console_destination, elastic_source


class FilteredLogsParams(RuntimeParams, total=False):
    env: Annotated[NotRequired[Literal["dev", "prod"]], Param("environment", default="prod")]
    level: Annotated[NotRequired[str], Param("log level", default="ERROR")]


class FilteredLogsPipeline(AbstractPipeline[FilteredLogsParams]):
    name = "filtered_logs"

    def define_source(self, runtime_params: FilteredLogsParams):
        return elastic_source(
            url="http://elasticsearch:9200",
            index="logs-{{ env }}",
            base_query={
                "query": {
                    "bool": {
                        "must": [
                            {"term": {"level": "{{ level }}"}},
                            {"term": {"env": runtime_params.get("env", "prod")}},
                        ]
                    }
                }
            },
        )

    def define_transformations(self, records, runtime_params):
        return []

    def define_destination(self, records, runtime_params):
        return console_destination()
```

A query kept in `queries/logs.json` is loaded with `self.load_query("logs.json")` (parsed to a dict).

## Composite aggregations

A query with one `composite` aggregation (at the top level, or under single-bucket parents such as `filter` or `nested`) produces **one record per bucket**, `{"data": bucket}`, paged with `after_key`. Other aggregations in the query are ignored, and a query with more than one composite aggregation is refused.

```python
elastic_source(
    url="http://elasticsearch:9200",
    index="orders",
    base_query={
        "aggs": {
            "per_customer": {
                "composite": {"sources": [{"customer": {"terms": {"field": "customer_id"}}}]},
                "aggs": {"total": {"sum": {"field": "amount"}}},
            }
        }
    },
    docs_per_job=500,  # 500 buckets per job; without it, one job reads every bucket
)
```

## Your own `search_after`

A query that brings its own `search_after` cursor (and a `sort`) is read page by page from that cursor, without a scroll. Without a PIT, the sort should end in a unique tiebreaker or ties can repeat or be skipped across pages.

## Errors and health check

A failed search raises `SourceError` (retried by `retry=` and by `job_retry` by default). `health_check()` is healthy when the cluster status is green or yellow.
