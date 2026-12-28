---
paths:
  - "reflowfy/sources/**"
  - "reflowfy/factories/**"
  - "reflowfy/core/literal.py"
  - "reflowfy/core/query_loader.py"
---

# Sources: Elasticsearch, SQL, custom, and sources read inside steps

## Elasticsearch window modes

`elastic_source(..., docs_per_job=N)` plans `ceil(count / N)` jobs (capped by `max_slices`) after
one `search_after` pre-scan of the sort keys. `window_mode` decides what a job reads from:

- `"snapshot"` (default): every job reads one PIT opened at planning, so the run sees the index as
  it was at the start, in exact `docs_per_job` windows. The PIT is shared state: an Elasticsearch
  restart, or workers stopped longer than `pit_keep_alive` (30m), destroys it and every remaining
  job fails with `No search context found`.
- `"range"`: windows are value ranges `(a, b]` of the **first `sort` key** (which must be a real
  field — `_doc`, `_shard_doc`, `_score` or no sort raise), and each job opens its own 5-minute PIT,
  pages through its range and closes it. An ES restart fails only the jobs in flight — re-run them
  with `POST /executions/{id}/retry-failed`. Documents sharing a boundary value all fall in one
  window (sizes are approximate; an all-equal field degenerates to one big job), and documents
  indexed or deleted while the run progresses may or may not appear. Use it for long runs.

**Planning range windows:** when the first sort key is numeric or a date (`HISTOGRAM_FIELD_TYPES`,
checked with `_field_caps`), `_histogram_boundaries` cuts the edges from counts — min/max, one 50
000-bucket histogram, then up to `HISTOGRAM_REFINE_ROUNDS` (3) requests that split every bucket
holding more than a window (a `range` agg with a histogram inside, all heavy buckets at once) — no
PIT, a few requests whatever the count. A window that needs only part of a bucket is cut inside it
in proportion (`_cut_buckets`, as if the bucket's documents were spread evenly; integers round to a
whole value, edge `c - 1`), so jobs stay near `docs_per_job` when buckets are coarser than jobs; any
edges partition the axis, so this moves sizes, never coverage. Refinement asks at most
`HISTOGRAM_BUCKETS // 3` heavy buckets per request (several requests per round when needed), so the
response stays under the bucket cap. A keyword field, no values, or a refused aggregation (e.g. a
cluster's lower `search.max_buckets`) falls back to the old pre-scan (`_scan_boundaries`, one
request per `size` docs). Info log `range_windows_planned` (`method` histogram|scan,
`fallback_reason`, `windows`, `missing_docs`, `requests`, `duration_seconds`).

**Documents without the sort field** match no range, so they used to be read by no job once a plan
had two windows or more: planning counts them (`_count_missing`, `must_not exists`), sizes the
windows on the rest and adds one job with `window["missing"] = True` (fetched with the same filter);
more than 2 × `docs_per_job` of them logs the warning `range_missing_sort_field` (one job holds them
all). A payload without the key still reads a plain range. Measured on 3M docs (local ES, 1 shard):
scan 53 s (`size=10000`: 30 s), histogram 0.2–1.8 s; 30 000 jobs: scan 54 s, histogram 0.2–1.2 s at
a median of `docs_per_job` (decimals with ties vary more).
`tests/unit/test_elastic_range_windows.py` checks exactly-once reads on tied values with a fake ES;
`tests/e2e/sources/test_elastic_source.py::TestElasticRangeWindows` does it on a real index, and
`tests/e2e/sources/test_elastic_range_planning.py` checks which planner ran (the manager's shipped
`range_windows_planned` log) for integer, keyword, skewed-date and decimal-descending sort keys; the
distributed `test_range_windows_cut_from_counts_hold_exactly_docs_per_job` reads that log from
`E2E_DIST_LOGS_ES_URL` (default `http://localhost:9201`).

**Whole answers, one point in time.** Every search, scroll page and count goes through
`_search`/`_complete` (`sources/elastic.py`): `allow_partial_search_results=false`, and
`_shards.failed` or `timed_out` raise a retryable `SourceError` ("Incomplete results: 1 of 5 shards
failed"), since a dead shard otherwise answers 200 with the other shards' documents. Skipped shards
are not failures. Snapshot windows are counted on the PIT they read (a first `_count` only decides
whether a PIT is needed), and composite pages (`docs_per_job` on a composite) are planned and read
on one PIT too, so `pit_keep_alive` applies to them. `_split_on_pit` closes the PIT when no job was
given it; a shared one expires. Extra keyword arguments of `elastic_source`/`s3_source` go to the
client (`CLIENT_SETTINGS`, kept by every slice); an unknown name raises `TypeError`. An
`id_based_api_source` id is percent-encoded into the URL (not into `body`): never encode it
yourself. Map: `docs/features/breaking-points.toml`; tests
`tests/unit/test_sources_lose_nothing.py`, `tests/e2e/test_sources_lossless.py`,
`tests/e2e_distributed/test_sources_lossless.py`.

**The plan's view holds for every job.** Slices carry a fixed `now` (`_with_fixed_now`, `range`
clauses only; `elastic_now_in_query_string` warns about the rest): each job read its own `now`, and
snapshot windows then lost and repeated documents. Range mode refuses at planning what a `range`
query cannot split: arrays in the sort field (`_check_one_value_each`), a `search_after` of its own,
integer types an edge does not fit. A count takes the query's `min_score` and `runtime_mappings` too
(`_matching`, `_count`).

A `size` inside `base_query` is dropped in `_checked_config` (the client refuses it beside the
page's) and `source_option_ignored` warns: at planning, and once per process and index for a lookup
in a step. Every match is read, as the count says. A source holds no state of a fetch: a step's
fetches are remembered by `vars(source)`.

## Custom sources

**A built-in source that holds a client** subclasses `ConnectedSource`; a new key of a slice goes in
its `_slice_settings`, one that only planning reads in `_plan_settings`, so that no slice inherits
it (`_narrowed`).

**Templates.** A source reads its settings from the resolved config, connection settings included:
`connection_settings(config)` names the ones its client is built from, and `filled(resolved)`
returns a copy with a client of its own when a template changed them (`disconnect()`). Read
`self.config` only for what is passed on to slices. `to_json_safe` gives bytes as base64 text.

A `BaseSource` subclass in the user's project runs on workers like a built-in one: every
concrete subclass registers itself in `SourceFactory` under its class name when the class is
defined (`BaseSource.__init_subclass__`; abstract ones are skipped), and discovery imports the
module on every service. A source needs `fetch`, and usually `split`
(default: one job); `health_check` is optional and no run calls it. `fetch` may return a list, a tuple, `None` (an empty slice) or any
iterable — a generator that `yield`s rows works — and `materialize_fetch`
(`sources/base.py`) consumes it into a list in the worker thread
(`job_runner.fetch_records`); anything else (a dict, a str, a coroutine) raises
`SourceContractError` (a `TypeError`, so `job_retry` never retries it). It used to go
through `to_json_safe`, which `str()`-ed it: a generator or an `async def fetch` sent the
characters of its repr, one per record, and the job succeeded. An async source subclasses
`AsyncSource` and implements `async def fetch_async` (awaited on the job's loop; its sync
`fetch` runs it via `run_coroutine_sync`, for callers that are not async); `split` stays
sync. `reflowfy.testing`'s cassette wraps both `fetch` and `fetch_async`, materializes
before storing what the job's own source returned, and keeps its re-entrancy flags in
`ContextVar`s (an async fetch awaits while other tasks run on the thread). The legacy `split_jobs`
(manager-side fetch) was removed; a user
source that still defines it keeps working, but it is never called. The worker rebuilds each job's
slice with the classmethod
`from_config(config)`: `cls(**config)` by default, `cls(config)` when `__init__` keeps
`BaseSource`'s `(self, config)` signature, or an override. `SourceFactory.serialize` proves
that contract at planning, once per `(type, config keys)` shape per process
(`check_round_trip`): JSON-encodable config, type registered to this very class, rebuild
succeeds and gives the same config — otherwise `SourceRoundTripError` naming the fix, instead
of every job failing on the worker. Two classes with one name log `source_type_replaced`; a
constructor argument missing from `config`, which every worker would leave at its default, logs
`source_config_incomplete`.
Tests: `tests/unit/test_custom_sources.py`; E2E `tests/e2e/test_custom_source.py`
(`e2e_custom_source`).

## Sources read inside transformations (`sources/step_fetch.py`)

A pipeline's own code may read any source: `source.fetch(runtime_params)` in a `def` step or
hook, `await source.fetch_async(runtime_params)` in an `async def`. `BaseSource.fetch_async` runs
`fetch` in a thread pool of its own (32; asyncio's default has cpu+4); `AsyncSource` implements it.
`fetch` in an `async def` still works, blocks the loop and warns once per class
(`fetch_blocks_event_loop`). `runtime_params` is typed `Any` there so a params TypedDict fits.

- `BaseSource.__init_subclass__` wraps each class's own `fetch`/`fetch_async`
  (`wrap_source_class`). The wrapper steps aside for the job's main source (`main_source`, set by
  `job_runner.fetch_records`, which retries it itself) and for `super().fetch()` on the same
  instance; otherwise it applies the source's `retry=` (used to be ignored on a direct fetch).
- **Per-job scope** `job_fetches()` around `run_job_records_async`: connections shared by
  address + credentials + settings (`shared_client`, closed at the job's end; in-memory
  SQLite/DuckDB excepted; a source object a second job reads too, e.g. built at module level, keeps
  its own connection between jobs), and counts. Outside a job a source keeps its own client.
- **`define_transformations` is called before every step**, so a fetch made there is remembered
  for the job (`remembering()`; key = class, everything the instance holds, all params and `limit`,
  pickled: what cannot be pickled is just read again; failures and empty results not kept (a hook
  may poll); 1 MB in all, more logs
  `hook_fetch_not_kept`). A fetch in a step is never kept.
- The worker's own calls of `define_destination` (a resumed parked job, after dedup dropped
  records) run in a `job_fetches()` of their own; the counts add up (`add_fetches`).
- A job transformed per slice (`JobSlices`) opens one `job_fetches()` per delivery and marks its
  records and params again after reading them from the job row, which does not keep the marks.
  `per_record_steps` asks `define_transformations` once per slice, each inside `asking(known)`: a
  fetch an earlier question made is reused, empty and large ones too, but only the first time a
  question asks for it (a hook may poll until there are rows).
- A source whose `fetch` reads another source leaves the pool (`_in_pool`), or 32 of them would
  wait for each other forever.
- Elasticsearch: such a lookup is one plain search; only a full page falls back to a scroll.
  `id_based_api_source(ids=[])` means no ids (it used to take the pushed ones); `None` takes them.
- Observability: `source_fetches: {class: {calls, records, seconds}}` in the job's `stats` and the
  `source_fetches` log line (only when there were any), `reflowfy_source_fetches_total{pipeline, source}`.
- **`load_query` imported from `reflowfy`** searches the first `queries/` folder that has the file:
  above the calling file, `./queries`, `./src/queries` (it looked in `./queries` only, so it found
  nothing in a scaffolded project).

**Record values are data, not templates (`core/literal.py`).** Every string of a source's config is
a Jinja2 template, so a pushed `{{ 6*7 }}` put into a query was sent as `42`, and any code in it ran.
Now strings holding `{{`/`{%` in params (`literal_params`, in `AbstractPipeline.resolve` and again on
the worker; a value equal to the parameter's default is the author's text and still renders), pushed
records, the rows a source fetched (dicts, lists, strings: not objects), what `split()`
read while planning (cursors, range edges, S3 keys) and the end-of-run hooks' params are marked
`LiteralStr`, which `ParameterResolver` passes through, and
what a template renders to is marked too. The mark is on the string: `f"{value}*"` loses it, so
`literal(f"{value}*")`. The fields are plain `str` again for the send (`unmark_records`). Templates
render in a `SandboxedEnvironment`. On the wire a marked string is
`{"$literal": …}`, as is a data dict shaped like `{"$secret": …}`: a pushed one used to be replaced
by the worker's environment variable of that name. Map: `docs/features/step-fetch.toml`; tests
`tests/unit/test_step_fetch.py`, `test_literal_values.py`, `tests/cli/test_queries_in_transformations.py`,
E2E `tests/e2e/test_step_fetch.py`, distributed `tests/e2e_distributed/test_step_fetch.py`.

## SQL source: bound values, `| ident`

`sql_source` query templates are rendered by `render_sql_template` (`sources/sql.py`), not the
generic resolver: every `{{ expr }}` **value is a bind parameter** (`:reflowfy_p0`…), never
spliced into the SQL. Values are written unquoted (`d >= {{ day }}::timestamp`; a space keeps
the `::` cast parseable); a quoted `'{{ x }}'` raises like any value in a literal (the old
quoted form was removed, 2026-11); a list/tuple is an
expanding bind (`id IN {{ ids }}` or `IN ({{ ids }})`); a value in a comment is dropped; a
missing parameter fails.

**Identifiers need `{{ name | ident }}`** (validated
`[A-Za-z_][A-Za-z0-9_.]*`): a plain `{{ }}` after `FROM`/`JOIN`/`INTO`/`UPDATE`/`TABLE`/`BY`/`AS`,
next to a `.`, inside `"…"` or inside a longer `'…'` literal raises `SqlTemplateError`
pointing at `| ident` — this was a behaviour change (it used to be string substitution, i.e.
injection). `params={...}` binds hand-written `:name`s (in a `'…'` literal too, `interval ':n
days'`; any other colon there is text); `id_column` is validated as an
identifier. `split()` wraps the rendered SQL (`WHERE id >= :reflowfy_lo AND id < :reflowfy_hi`)
and each slice carries the SQL and every value in `config["params"]` with `template=False`, so
the worker runs the same statement without the runtime params. One trailing `;` is dropped
before any wrapping (and the wrappers put `)` on a new line, so a trailing `--` comment is
harmless); `fetch(limit=n)` is `fetchmany(n)`. Unless `connect_args` or the URL sets them,
PostgreSQL drivers get `connect_timeout` 10 s and TCP keepalives, MySQL ones the connect timeout
(`_connect_args`). `split()` disposes its engine when planning ends (not a database in memory).
Without `id_column` planning asks for one row (`_first_row_probe`): with a `LIMIT 1` around the
query, but on SQL Server and Oracle, which have none, by the query as written.
`id_column` values are floored and text ids refused. Tests: `tests/unit/sources/test_sql_binds.py`.
