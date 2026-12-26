# Testing pipelines

## Testing toolkit: `reflowfy.testing`

Install with `pip install "reflowfy[test]"`. Everything runs through the worker's own per-job core with no services.

| Tool | Use |
| --- | --- |
| `run_pipeline(name, params=, records=, jobs=, source=, destination=, send=, limit=, allow_network=, source_stubs=)` | Whole pipeline on your records. Returns a `PipelineResult` with `ok`, `sent`, per-job `JobResult`, `failed_records` (set aside by `on_error="keep"`) and `started_pipelines`. |
| `apply_transformation(...)` and `StepResult` | One step through the real runner. `failed_records` holds what `on_error="keep"` set aside. |
| `make_records`, `record`, `make_params` | Build inputs. |
| `CaptureDestination`, `Sent` | Where records go instead of the real destination. |
| `mock_network`, `Session`, `MockHttp`, `MockSources` | Replay, record or pass through outside calls (httpx, requests, urllib3, elasticsearch, boto3, aiohttp). An unanswered call raises `UnmockedCallError`. |
| `assert_ok`, `assert_sent`, `assert_skipped`, `assert_job_dropped`, `assert_valid_records` | Assertions. |
| `load_fixture`, `record_fixture`, `run_fixture`, `assert_matches_fixture`, `diff_fixture`, `update_fixture`, `PipelineFixture`, `FixtureError` | Fixtures recorded from `reflowfy test --save-fixture`. |
| pytest plugin `reflowfy_pytest` | Fixtures `mock_http` and `mock_source`. |

## Testing chains

`reflowfy test` runs child pipelines at the call (default `--follow-starts`), indented under `start_pipeline -> X (depth n, k records)`. A child failure fails the command. It notes where production would differ, for example calls merged into one run. `--no-follow-starts` only lists them. `reflowfy.testing` exposes `started_pipelines` on job and pipeline results without running them.
