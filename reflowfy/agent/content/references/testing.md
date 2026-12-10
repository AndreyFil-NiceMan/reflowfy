# Testing

Two tools, both with no Docker, Kafka, Postgres or network. Both run the pipeline through the same per-job code the worker uses.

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

A pipeline file path works instead of a name.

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
| `apply_transformation(step, records)` | One step through the real runner. Returns `(records, StepResult)`. |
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

`mock_source` is a fixture for stubbing a source's fetch. `allow_network=True` lets calls through.

## Fixtures: record once, replay offline

`reflowfy test my_pipeline --save-fixture tests/fixtures/sample.json` records the run's input, HTTP answers and result. Every file in `tests/fixtures/` is picked up by pytest and replayed offline. Use `--redact` for secrets and `--update-fixture` after an intended change. In code: `load_fixture`, `run_fixture`, `assert_matches_fixture`, `diff_fixture`, `update_fixture`.

## Checklist

1. `reflowfy test <name> --no-input --json -p ...` passes.
2. A test with `run_pipeline` covers the happy path and one dropped or failing record.
3. `uv run pytest` passes.
