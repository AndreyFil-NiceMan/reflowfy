# Testing

Two tools, both with no Docker, Kafka or Postgres. Both run the pipeline through the same per-job code the worker uses. Only `reflowfy.testing` is offline: `reflowfy test` reads the real source.

## `reflowfy test <pipeline or file>`

Fetches a capped sample, applies the steps and reports what each did (`5 -> 2 records (-3)`). A failing step names itself, the record index and the line. The exit code is non-zero on failure, so it is the check to run after every change.

```bash
reflowfy test my_pipeline --no-input --json -p region=eu --dry-run
```

| Flag | Effect |
| --- | --- |
| `--dry-run` | Print records instead of sending them. |
| `-l, --limit N` | Cap records fetched (default 100). |
| `-v`, `-vv` | Step timings and `runtime_params`; `-vv` shows every record and full tracebacks. |
| `-p, --param k=v` | Set a parameter (repeatable). Use with `--no-input` in scripts. |
| `--no-input` | Never prompt; fail on a missing required parameter. |
| `--json` | Machine-readable report on stdout (pipeline prints go to stderr). |
| `--fail-fast` | For a push pipeline, stop at the first failed job. |
| `--save-fixture F`, `--fixture F`, `--update-fixture` | Record, replay, refresh a fixture of the run. |
| `--redact`, `--ignore`, `--freeze-step`, `--max-body-kb` | Fixture controls. |
| `--follow-starts / --no-follow-starts` | Run children started by `start_pipeline` and `pipeline_destination` (default), or only list them. |

A pipeline file path works instead of a name. It reads only a sample (`-l`, default 100 records), so use `-l 100000` to cover every row of a small source, and compare the counts with the data you know.

**`reflowfy test` calls the real source and any outside call a step makes.** `--dry-run` skips only the send. If the API is unreachable (or does not exist yet) it fails with the connection error, so: prove the logic offline with `run_pipeline(records=...)` in pytest, and point `reflowfy test` at a real or stub endpoint when you want the end-to-end read (let the source take its base URL from an environment variable, `SHOP_API_URL`, so a local stub can stand in). `--save-fixture` records against a reachable source; the fixture file cannot be hand-written. If you could not run it against the real source, say so.

A `PushPipeline` takes its records as JSON: `-p 'records=[{"id": 1}]'`. **Exit code:** `reflowfy test` exits 0 when every record was skipped (an unreachable API inside a skipping step looks like that); read the final line (`N records processed, M skipped`) and the step lines, do not rely on the exit code alone.

A dict parameter is JSON: `-p 'tax_rates={"eu": 0.2}'`.

## `reflowfy.testing` in pytest

Install: `uv add --dev "reflowfy[test]"`.

```python
# example: runs as-is
from reflowfy import AbstractPipeline, RuntimeParams, SkipRecord, console_destination, transformation
from reflowfy.testing import apply_transformation, assert_ok, make_records, run_pipeline


@transformation("testing_ref_drop_odd", per_record=True)
def drop_odd(record, runtime_params):
    if record["data"]["n"] % 2:
        raise SkipRecord("odd")
    return record


class EvenOnly(AbstractPipeline[RuntimeParams]):
    name = "testing_ref_even_only"

    def define_source(self, runtime_params):
        raise NotImplementedError  # run_pipeline(records=...) replaces the source

    def define_transformations(self, records, runtime_params):
        return [drop_odd]

    def define_destination(self, records, runtime_params):
        return console_destination()


def test_one_step():
    out, _ = apply_transformation(drop_odd, make_records([{"n": 1}, {"n": 2}]))
    assert out == [{"data": {"n": 2}}]


def test_whole_pipeline():
    result = run_pipeline("testing_ref_even_only", records=[{"n": 1}, {"n": 2}, {"n": 4}])
    assert_ok(result)
    assert [r["data"]["n"] for r in result.sent] == [2, 4]


test_one_step()
test_whole_pipeline()
```

| Tool | Use |
| --- | --- |
| `run_pipeline(name, params=, records=, jobs=, source=, destination=, send=, limit=, allow_network=, source_stubs=)` | Whole pipeline on your records. Returns `PipelineResult`: `ok`, `sent`, per-job `JobResult`, `started_pipelines`. Invalid params raise `ValueError`. On a `PushPipeline`, `records=` is the pushed input. |
| `apply_transformation(step, records)` | One step through the real runner. Returns `(records, StepResult)`; `StepResult` is a dict of skip reasons. It has no `allow_network`: a step that calls out needs `run_pipeline(..., allow_network=True)` or `mock_http`. |
| `make_records`, `record`, `make_params` | Build inputs. `make_records` wraps dicts as `{"data": ...}`. |
| `assert_ok`, `assert_sent`, `assert_skipped`, `assert_job_dropped`, `assert_valid_records` | Assertions with readable failures. |
| `CaptureDestination`, `Sent` | What records go to instead of the real destination. |

## Outside calls

By default an unanswered outside call raises `UnmockedCallError`, so a test cannot reach the network by accident. httpx, requests, urllib3, elasticsearch, boto3 and aiohttp are covered; raw sockets and database drivers are not.

```python
def test_enrich(mock_http):  # pytest fixture from the reflowfy plugin
    mock_http.get("https://crm.internal/customers/7", json={"tier": "gold"})
    result = run_pipeline("orders", records=[{"customer_id": 7}])
    assert result.sent[0]["tier"] == "gold"
```

Routes take `status=` (not `status_code`), `json=`, `text=`, `body=` and `headers=`: `mock_http.post(url, status=500)`. `mock_http.calls` lists what was requested. It cannot simulate a timeout or a dropped connection: test a timeout rule with a step test (`apply_transformation`) whose call raises `TimeoutError` or sleeps past `timeout=`.

`mock_source` is a fixture for stubbing a source's fetch. `allow_network=True` lets calls through.

## Reading a `PipelineResult`

`ok`, `error`, `sent`, `fetched`, `skip_reasons` (a dict of reason to count), `records_skipped`, `jobs_dropped` (reasons of dropped jobs), `steps` (each an `AppliedStep`: `name`, `mode`, `records_in`, `records_out`, `skip_reasons`; `mode` is `sync`, `async`, `per_record`, `skipped` (declined by `should_apply_transformation`), `validate` or `route`), `jobs`, `params`, `started_pipelines`. Assert a declined step with `[s.mode for s in result.steps]`, a dropped job with `assert_job_dropped(result, "why")`.

**A passing test can hide a dead dependency.** With `on_error="skip"` a step whose call failed (`ConnectError`, `TimeoutError`) skips every record and `assert_ok(result)` still passes. Always assert `result.skip_reasons` (or `assert_skipped`) as well as the count of `result.sent`.

## Testing retries and timeouts

`mock_http` routes are static: several registrations for one URL do not make a sequence (fail twice, then succeed). For retries and timeouts run a tiny `ThreadingHTTPServer` inside the test (port 0, a counter, a handler that fails the first N calls), point the pipeline at it (read the base URL from an environment variable or module constant you can patch with `monkeypatch`), and call `run_pipeline(..., allow_network=True)`. Assert the call count and the `step_retry` log events (`caplog`). `SkipRecord(..., extra={...})` logs a `record_skipped` line you can assert the same way.

`run_pipeline(..., destination="real", allow_network=True)` sends to what `define_destination` returned (a local stub server): the only way to assert the URL, query, headers and body a destination really sent. Unlike `reflowfy test` it does not call `health_check()`. `mock_http.calls` records `method`, `url`, `body`, `json` and `step` but **no headers**, and `mock_http` has no `.head()`. A 404 from the destination is `PermanentDestinationError` in `result.error`; `reflowfy test` prints the raw `HTTPStatusError` with the URL. An `async def` router's `destination_for_record(...)` returns a coroutine: `asyncio.run(...)` it before reading `.config`.

A missing `secret("ENV")` does not raise out of `run_pipeline`: you get `result.ok == False` and the `SecretError` in `result.error`. `api_destination` health-checks with a `HEAD` before it sends, so a stub server for a real send needs `do_HEAD`. The destination's retry layer cannot be tested through `run_pipeline` (it swaps the destination for a capture): use a stub server and `reflowfy test` without `--dry-run`, or test the retry with a step.

## What `run_pipeline` cannot show

`run_pipeline` sends to a capture instead of what `define_destination` returned, so `result.sent` never shows a Kafka topic, a routed group or an optional destination failing. Test routing by asking the router: put the choice in a plain function (`topic_for(region)`) and assert on it, and assert `by_region().destination_for_record(record, {}).config["topic"]` for the built destination (see `recipes`). Dedup, schedules, retries and the real send need Postgres, Kafka and the manager (`reflowfy run --build`); report them as unverified unless you ran them.

## Fixtures: record once, replay offline

`reflowfy test my_pipeline --save-fixture tests/fixtures/sample.json` records the run's input, HTTP answers and result. Every file in `tests/fixtures/` is picked up by pytest and replayed offline. Use `--redact` for secrets and `--update-fixture` after an intended change. In code: `load_fixture`, `run_fixture`, `assert_matches_fixture`, `diff_fixture`, `update_fixture`.

## Checklist

1. `reflowfy test <name> --no-input --json -p ...` passes.
2. A test with `run_pipeline` covers the happy path and one dropped or failing record.
3. `uv run pytest` passes.
