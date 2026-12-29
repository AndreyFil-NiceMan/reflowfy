---
paths:
  - "reflowfy/testing/**"
  - "reflowfy_pytest/**"
  - "reflowfy/cli/commands/test.py"
---

# `reflowfy.testing`, for people who test their pipelines

## Testing user pipelines (`reflowfy.testing`)

The supported way for a pipeline author to test their own pipeline; user guide in
`docs/TESTING_PIPELINES.md`. `run_pipeline(name, params=, records=)` forks the
pipeline and drives `plan_slices` → `run_job_records` (the worker's core, via
`testing/runner.py::execute`), sending to a `CaptureDestination` instead of what
`define_destination` returned (which is still called). `apply_transformation` runs
one step through the real transformation runner. Nothing here is imported by the
services.

- **The outside world** (`testing/cassette.py`): one `Session` at a time patches
  `httpx.HTTPTransport.handle_request`, `httpx.AsyncHTTPTransport.handle_async_request`
  and `urllib3.HTTPConnectionPool.urlopen` (what `requests`, `elasticsearch` and
  `boto3` send through), and wraps `fetch` on every `BaseSource` subclass. Modes:
  `replay` (default; an unanswered request raises `UnmockedCallError`, which
  `execute` re-raises to the test instead of leaving it in `result.error`),
  `record`, `passthrough` (`allow_network=True`). aiohttp has its own patch on
  `ClientSession._request` (`testing/aiohttp_layer.py`, installed only if aiohttp
  imports); its replayed answer is a duck-typed `ReplayedResponse`, because a real
  `ClientResponse` needs private constructor args that change between releases.
  Not covered: raw sockets, DB drivers. Reflowfy's own log shipper is let through in every mode
  (`shipping_logs`): its `_bulk` on another thread failed users' tests and got into fixtures.
- **`reflowfy test` runs on the same loop**: `cli/commands/test.py::run_batch` calls
  `runner.execute` in a `passthrough` session, passing a `sender` (prints,
  health-checks, sends) and its own `job_logger`. So the preview, `run_pipeline`
  and fixtures cannot drift; like production, a PushPipeline preview's jobs do not
  see the whole `records` list.
- **Which step is running** is told by the transformation runner itself (`watching_steps`, to
  `runner._Watcher`). Frozen/recording steps are swapped in at that step only.
- **Fixtures** (`testing/fixtures.py`, `reflowfy test --save-fixture/--fixture/
  --update-fixture`): the file holds input (`params`, `context`, `jobs`,
  `job_params`), answers (`http`, `source_calls`, `step_outputs`) and `expected`.
  A name instead of a path (`preview_inputs.fixture_file`) goes under
  `core/pipeline_discovery.pipeline_folder`, the folder of the run route; `run_fixture` takes paths only.
  `expected` is computed by *replaying the fixture as saved* (after `--redact`),
  never taken from the recording run, and a second replay must match or recording
  fails naming the fields to `--ignore`. Only what happens after a job's fetch is
  recorded (`Session.in_job`), so planning and the main fetch are not stored twice.
  A frozen step is keyed by its use in the chain (`step_use`: `name`, `name#2`), with its output in
  `step_outputs` and what it wrote to `runtime_params` in `step_params`; recording notes when the
  replay gives other records than the run just recorded.
- **pytest plugin** is the top-level package `reflowfy_pytest`, not
  `reflowfy.testing.*`, on purpose: an entry-point plugin is imported before
  pytest-cov starts, and importing `reflowfy` there would drop every module-level
  line from this repo's coverage. It imports reflowfy lazily. CI does not install
  the project, so `tests/unit/conftest.py` registers the plugin when the entry
  point is absent.
- `reflowfy init` / `new pipeline` write starter tests from
  `templates/*.py.tmpl` (`.tmpl` so linters and type checkers skip them).

Tests: `tests/unit/test_testing_{toolkit,cassette,aiohttp,fixtures,pytest_plugin}.py`
(the cassette tests record against a real localhost server through each client;
the plugin tests scaffold a project and run pytest in it).
