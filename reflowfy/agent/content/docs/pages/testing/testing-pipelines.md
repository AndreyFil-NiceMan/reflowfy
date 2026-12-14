# Testing Pipelines

> Online: https://reflowfy.dev/testing/testing-pipelines

`reflowfy.testing` runs a pipeline inside a pytest test, through the same per-job code the worker runs, with nothing real on either end: no Docker, Kafka, PostgreSQL or network. It works hand in hand with [`reflowfy test`](../cli/test.md), the CLI preview, which can record a real run as a fixture that pytest then replays offline.

| | You write | Good for |
|---|---|---|
| [Hand-written tests](#hand-written-tests) | input records and assertions | specific cases and edge cases |
| [Recorded fixtures](#recorded-fixtures) | nothing: one CLI command | catching any change in behaviour on real data |

## Setup

```bash
uv add --dev "reflowfy[test]"     # pytest + pytest-asyncio
uv run pytest
```

The pytest plugin ships with `reflowfy` and loads by itself once pytest is installed. `reflowfy init` creates `tests/` with a `conftest.py` (which makes `src/` importable) and a working test for the sample pipeline, and `reflowfy new pipeline <name>` writes `tests/test_<name>.py` beside the new pipeline.

## Hand-written tests

### A complete test file

A pipeline and two tests: one step on its own, and the whole pipeline on records you choose. It
runs as it is, under pytest or as a script:

```python
# example: runs as-is
from reflowfy import AbstractPipeline, RuntimeParams, SkipRecord, console_destination, transformation
from reflowfy.testing import apply_transformation, assert_ok, make_records, run_pipeline


@transformation("doc_drop_odd", per_record=True)
def drop_odd(record, runtime_params):
    if record["data"]["n"] % 2:
        raise SkipRecord("odd")
    return record


class EvenOnly(AbstractPipeline[RuntimeParams]):
    name = "doc_even_only"

    def define_source(self, runtime_params):
        raise NotImplementedError  # run_pipeline(records=...) replaces the source

    def define_transformations(self, records, runtime_params):
        return [drop_odd]

    def define_destination(self, records, runtime_params):
        return console_destination()


def test_one_step():
    out, skipped = apply_transformation(drop_odd, make_records([{"n": 1}, {"n": 2}]))
    assert out == [{"data": {"n": 2}}]
    assert skipped == {"odd": 1}


def test_whole_pipeline():
    result = run_pipeline("doc_even_only", records=[{"n": 1}, {"n": 2}, {"n": 4}])
    assert_ok(result)
    assert [r["data"]["n"] for r in result.sent] == [2, 4]
    assert result.skip_reasons == {"odd": 1}


test_one_step()
test_whole_pipeline()
```

### A whole pipeline

```python
from reflowfy.testing import assert_ok, run_pipeline


def test_orders_are_taxed():
    result = run_pipeline("orders", params={"region": "eu"}, records=[{"id": 1, "amount": 10.0}])

    assert_ok(result)
    assert result.sent == [{"data": {"id": 1, "amount": 10.0}, "tax": 2.0}]
```

What happens:

- **The pipeline** is looked up by name (project discovery runs if it is not registered yet), or pass the class or an instance. The run uses a private copy; the registered instance is never touched.
- **Params** get their defaults and are validated as a `/run` request would be. Invalid params raise `ValueError`.
- **`records=`** replaces the source: `define_source` is not called. Each record is wrapped as `{"data": record}`, the shape built-in sources return (`wrap=False` to pass them as they are). On a `PushPipeline`, `records=` is the pushed input: the pipeline plans it into jobs of `records_per_job`, as `/run` would, without wrapping.
- **Transformations run for real**: sync, async and per-record, with `SkipRecord`, `SkipJob`, `record_type` and `validate_steps` behaving exactly as in a job.
- **`define_destination` is called**, so a broken one fails the test, but the records go to an in-memory capture instead of the destination it returned.
- **The network is blocked.** A request that no mock answers raises `UnmockedCallError`, naming the step and the URL.

Other inputs and options:

```python
from reflowfy import job

run_pipeline("orders")                                         # the pipeline's own source and plan
run_pipeline("orders", jobs=[[{"id": 1}], [{"id": 2}]])        # two jobs
run_pipeline("orders", jobs=[job([{"data": 1}], tenant="a")])  # per-job params
run_pipeline("orders", source=my_source)                       # a source of your choice
run_pipeline("orders", records=rows, send=False)               # stop after define_destination
run_pipeline("orders", records=rows, destination="real", allow_network=True)  # really send
```

| Argument | Description |
|----------|-------------|
| `params` | The pipeline's parameters. |
| `records` | Input for one job (or the pushed input of a `PushPipeline`). |
| `jobs` | Input for several jobs: lists of records, or `job(records, **params)`. |
| `source` | A source to use instead of the pipeline's own. |
| `wrap` | Wrap `records`/`jobs` as `{"data": ...}` (default `True`). |
| `destination` | `"capture"` (default), `"real"`, or a destination instance. |
| `send` | `False` stops after `define_destination`. |
| `limit` | Cap the records fetched. |
| `allow_network` | Let outside calls through. |
| `source_stubs` | Records for sources a step fetches itself, by source class or type name (`{ElasticSource: [...]}`). |

### The result

`run_pipeline` never raises for a failing pipeline; it returns a `PipelineResult`:

| Attribute | Description |
|-----------|-------------|
| `ok`, `error` | Whether it failed, and with what. `result.raise_for_error()` raises it. |
| `sent` | Every record sent, across jobs. |
| `records` | Every transformed record, sent or not. |
| `fetched` | How many records the jobs fetched. |
| `skip_reasons`, `records_skipped` | `SkipRecord` reasons with counts. |
| `jobs_dropped` | The reason of each job dropped with `SkipJob`. |
| `steps` | One `AppliedStep` per step: `name`, `mode`, `records_in`, `records_out`, `skip_reasons`, `duration`. |
| `destinations` | What `define_destination` returned, per job. |
| `started_pipelines` | Child runs the jobs would start (see [Chaining](../operations/chaining.md#testing-a-chain)). |
| `jobs` | One `JobResult` per job (below). |

A `JobResult` describes one job. Its names differ from the `PipelineResult`'s in one place: `sent` is a **flag**, the job's records are `records`.

| Attribute | Description |
|-----------|-------------|
| `index` | The job's position, from 0. |
| `params` | The runtime params the job's hooks saw. `job_params` holds only the ones the plan attached to this job. |
| `fetched` | The records the job's source returned (a list, not a count). |
| `records` | The job's records after its steps. |
| `sent` | `True` when the records were sent (to the capture, or for real in `reflowfy test`). |
| `steps`, `destination` | The job's `AppliedStep`s and what `define_destination` returned. |
| `skip_reason` | The `SkipJob` reason, when the job was dropped. |
| `error` | The job's exception, or `None`. |
| `started_pipelines` | The child runs this job would start. |

So records per job are `[len(job.records) for job in result.jobs]`.

Assertions that explain themselves when they fail:

```python
from reflowfy.testing import assert_job_dropped, assert_ok, assert_sent, assert_skipped

assert_ok(result)                                          # fails with the pipeline's error
assert_sent(result, expected, ordered=False, ignore=["processed_at"])
assert_skipped(result, reason="customer not found", count=2)
assert_job_dropped(result, reason="nothing to do")
```

:::tip
To assert a log line with pytest's `caplog`, use the logger's real name: `get_logger(__name__)` returns the logger `reflowfy.<your module>`, so `caplog.at_level(logging.INFO, logger=module.logger.name)` (or no `logger=` at all), not `logger=__name__`.
:::

:::tip
A passing test can hide a dead dependency. With `on_error="skip"`, a step whose call failed skips every record and `assert_ok` still passes. Assert `result.skip_reasons` (or `assert_skipped`) as well as what was sent.
:::

### One transformation

```python
from reflowfy.testing import apply_transformation, make_records


def test_add_tax():
    out, skipped = apply_transformation(add_tax, make_records([{"amount": 10.0}]), params={"region": "eu"})
    assert out[0]["tax"] == 2.0
    assert skipped == {}
```

Pass an instance, or the class a `@transformation` decorator returns. It runs through the real runner (per-record steps with their real concurrency). A failure raises `TransformationError`, with the cause on `.original_error`.

Input helpers:

- `make_records([...])` wraps each item as `{"data": item}`.
- `record({"id": 1}, tax=2.0)` is `{"data": {"id": 1}, "tax": 2.0}`.
- `make_params("orders", region="us")` builds the `runtime_params` a job of that pipeline would see (defaults applied, reserved keys such as `execution_id` filled in): handy for calling a hook directly.

### Steps that call out

Use the `mock_http` and `mock_source` pytest fixtures:

```python
def test_enrich(mock_http):
    mock_http.get("https://crm.internal/customers/7", json={"tier": "gold"})
    mock_http.get("https://crm.internal/customers/8", status=404)

    result = run_pipeline("orders", records=[{"customer_id": 7}, {"customer_id": 8}])

    assert result.sent[0]["tier"] == "gold"
    assert mock_http.calls[0].step == "enrich_customer"


def test_invoices(mock_source):
    mock_source(ElasticSource, records=[{"invoice_id": "A1"}])  # a source a step fetches itself
    ...
```

- Routes: `get`, `post`, `put`, `patch`, `delete`, or `add(method, url, ...)`. A URL matches exactly (query string included) or by a compiled regular expression. Answer with `json=`, `text=` or `body=`, plus `status=` and `headers=`.
- `mock_http.calls` lists what was requested (method, URL, body, JSON, the step that made it).
- `mock_source(SourceClass, records=[...], where=lambda config: ...)` answers any `fetch()` a step makes on that kind of source.
- Outside pytest: `with mock_network() as net:` gives the same two as `net.http` and `net.sources`.

**Covered:** HTTP sent with `httpx` (sync and async), `aiohttp`, `requests`, `urllib3`, the Elasticsearch client and `boto3`, and `fetch()` on any Reflowfy source. **Not covered:** raw sockets and database drivers used directly; those still reach the network (freeze the step, see below).

Mock routes are static: they cannot fail twice then succeed, or simulate a timeout. To test retries, run a tiny local HTTP server inside the test and use `allow_network=True`; to test a timeout rule, test the step with `apply_transformation` and a call that raises `TimeoutError`.

Limits of `mock_http`:

- The answer takes `status=` (not `status_code=`): `mock_http.post(url, status=500)`.
- `mock_http.calls` records `method`, `url`, `body`, `json()` and `step`, but **no request headers**: to assert headers, send to a stub server (below).
- There is no `.head()` route. A destination's `HEAD` health check is not run by `run_pipeline` anyway.
- `apply_transformation` has no `allow_network`: a step that calls out needs `mock_http`, or `run_pipeline(..., allow_network=True)`.

### Retries, timeouts and real sends: a stub server

For anything a static mock cannot answer, run a small `http.server.ThreadingHTTPServer` inside the test (port 0, a counter, a handler that fails the first N calls), point the pipeline at it (read the base URL from an environment variable or a module constant you patch with `monkeypatch`), and call `run_pipeline(..., allow_network=True)`. Assert the call count, and the `step_retry` log events with pytest's `caplog`; a `SkipRecord(..., extra={...})` logs a `record_skipped` line you can assert the same way.

`run_pipeline(..., destination="real", allow_network=True)` sends to what `define_destination` returned, which is the only way to assert the URL, query, headers and body a destination really sent. Unlike `reflowfy test`, it does not call the destination's `health_check()`. A stub that also serves `reflowfy test` needs a `do_HEAD`, since `api_destination` probes with `HEAD` before it sends there.

- A 4xx from the destination shows as `PermanentDestinationError` in `result.error` (where `reflowfy test` prints the underlying `HTTPStatusError` with the URL).
- A destination's own `retry_config` cannot be tested with the default capture, which replaces the destination: use a stub server and `destination="real"` (or `reflowfy test` without `--dry-run`).
- A step's `RetryConfig` waits `multiplier * 2 ** (n - 1)` seconds clamped to `min_wait_seconds`, so `min_wait_seconds=0.05` alone still waits 2 s (the default `multiplier` is 2). In tests set both: `RetryConfig(max_attempts=3, multiplier=0.05, min_wait_seconds=0.05)`.

### How outside calls are handled

The test harness runs every run inside a session with one of three modes:

| Mode | Used by | An outside call |
|------|---------|-----------------|
| `replay` | `run_pipeline` (default), fixture replays | Answered from mocks or the fixture; anything else raises `UnmockedCallError`. |
| `record` | `reflowfy test --save-fixture` | Goes out for real and its answer is stored. |
| `passthrough` | `allow_network=True`, the `reflowfy test` preview | Goes out for real. |

`UnmockedCallError` is re-raised to the test (instead of landing in `result.error`), so a test can never reach the network by accident.

## Recorded fixtures

Run the pipeline once against the real source and save the run:

```bash
reflowfy test orders -p region=eu --limit 50 \
    --save-fixture tests/fixtures/orders_eu.json \
    --redact customer.email
```

Nothing is sent to the destination. The file holds the input, what every outside call answered, and the expected output, so it **is a test**: every fixture file under `tests/fixtures/` is collected by pytest as `test_fixture[<file name>]` and replayed offline.

```bash
uv run pytest                                                   # includes test_fixture[orders_eu]
reflowfy test orders --fixture tests/fixtures/orders_eu.json    # the same check from the CLI
```

A replay never builds the source, never sends, and fails on any request not in the file, so it keeps passing after the source has dropped the data. When the output changes, the test fails with what changed:

```
pipeline 'orders' no longer matches its fixture (tests/fixtures/orders_eu.json):
  job 0, record 3: tax: 2.0 → 2.2
```

If the change is intended, recompute the expected output from the saved input and review the file's diff:

```bash
reflowfy test orders --fixture tests/fixtures/orders_eu.json --update-fixture
```

| Flag | Description |
|------|-------------|
| `--save-fixture FILE` | Record this run (uses `--limit`, `-p` and the other `reflowfy test` options). |
| `--fixture FILE` | Replay offline and compare; exits 1 on a difference. |
| `--update-fixture` | With `--fixture`: rewrite the expected output. |
| `--redact a,b.c` | Replace these fields with `"<redacted>"` everywhere in the file (a key, or a dotted path). |
| `--ignore a,b` | Leave fields out of the comparison (for a timestamp a step stamps). |
| `--freeze-step NAME` | Save a step's output and replay it instead of running the step. |
| `--max-body-kb N` | Largest HTTP response stored (default 256). |

Notes:

- The expected output is computed by **replaying the fixture as saved** (after redaction), and a second replay must match. If it does not, recording fails and names the fields to `--ignore`.
- The run's `execution_id`, `batch_id` and `created_at` are saved and reused on replay, so stamping those needs no `--ignore`.
- `--freeze-step` is for a step whose calls cannot be recorded (a database driver, gRPC, a raw socket) or that is random.
- Requests are matched by method, URL and a hash of the body, not by order, so concurrent per-record steps replay correctly. Request headers are never stored; response headers are, without `Set-Cookie`.
- `--redact` masks only the fields you name. Review the file before committing it.
- Keep `--limit` small for a pipeline that makes one lookup per record: the file stores one answer per record.

Fixture directories other than `tests/fixtures`:

```toml
[tool.pytest.ini_options]
reflowfy_fixtures = ["tests/fixtures", "tests/golden"]
```

In your own tests:

```python
from reflowfy.testing import run_fixture


def test_orders_eu():
    run_fixture("tests/fixtures/orders_eu.json")             # replay + compare


def test_every_order_is_taxed():
    result = run_fixture("tests/fixtures/orders_eu.json", check=False)
    assert all(r["tax"] > 0 for r in result.sent)
```

Also available: `load_fixture`, `record_fixture`, `assert_matches_fixture`, `diff_fixture`, `update_fixture`.

## pytest plugin

The plugin (package `reflowfy_pytest`, registered automatically) provides:

| Fixture | Description |
|---------|-------------|
| `mock_http` | Canned HTTP answers; `mock_http.calls`. |
| `mock_source` | Canned records for a source a step fetches itself. |
| `reflowfy_network` | The session behind both (replay mode). |
| `capture_destination` | A fresh in-memory `CaptureDestination`. |
| `reflowfy_pipelines` | The pipeline registry after project discovery (session scope). |

plus collection of fixture files as tests, configured with the `reflowfy_fixtures` ini option.

## Testing hooks and chains

- `reflowfy.testing.run_pipeline` never runs the children a job starts: assert `result.started_pipelines` and feed the next hop yourself. See [Chaining pipelines](../operations/chaining.md#testing-a-chain).
- Lifecycle hooks never fire in a test. Call the hook yourself with a hand-built `ExecutionSummary` and patch the `run_pipeline` it calls where the pipeline's module imported it (`patch.object(my_module, "run_pipeline")`). The real chain stays unverified until it runs on the stack.

## Other results worth knowing

- A missing `secret("ENV")` does not raise out of `run_pipeline`: `result.ok` is `False` and `result.error` is the `SecretError` naming the variable.
- An optional destination of a `fan_out` that fails shows only in the job's logs and stats in production; the capture never fails, so `result.ok` says nothing about it.
- A source that needs its service (Elasticsearch, S3) raises `UnmockedCallError` naming its first call, such as `POST http://es:9200/orders/_count`; pass `records=` or mock the call. See [Sources](../core-concepts/sources.md#checking-a-source-without-its-service).
- To check a per-record router's choice, ask it: `by_region().destination_for_record(record, {})`. For an `async def` router that returns a coroutine; `asyncio.run(...)` it first. See [Per-record destinations](../destinations/per-record-destinations.md).

## What a test run does not cover

`run_pipeline` sends to a capture, so `result.sent` never shows a Kafka topic, a routed group or an optional destination failing; test routing by asking the router directly. Content deduplication, rate limits, job retries, schedules, lifecycle hooks and the real send need the manager, PostgreSQL and Kafka: run the stack with `reflowfy run --build` for those.
