# Reflowfy project

This project uses the Reflowfy framework (`pip install reflowfy`). Pipelines live in `src/pipelines/`.

For anything about writing, testing or running a pipeline, load the `reflowfy` skill first. The documentation is served by the `reflowfy-docs` MCP server (`search_docs`, `get_page`, `list_pages`); read the page before using a feature. If those tools are missing, ask the user to run `reflowfy skill install --docs-url <their reflowfy-docs address>`.

## Commands

- `reflowfy test <pipeline> --no-input --json -p key=value`: run a pipeline locally, no Docker. It reads the REAL source (network included); `--dry-run` only skips the send. For an offline check use `uv run pytest` with `run_pipeline(records=...)`. Exits non-zero on failure, except when only some jobs of a `PushPipeline` fail: check `"ok"` in the JSON, or pass `--fail-fast`.
- `reflowfy new pipeline <name> [--push]`, `reflowfy new source|destination|transformation <name>`: scaffold.
- `uv run pytest`: project tests. `uv add <package>`: add a dependency (updates `uv.lock`).
- `reflowfy run --build`: full local stack in Docker. Only when asked.

## Rules

- Declare parameters as a TypedDict subclassing `RuntimeParams` and pass it as `AbstractPipeline[MyParams]`.
- No per-execution state on the pipeline instance.
- Credentials via `secret("ENV_NAME")`; never log records or credentials.
- Done means `reflowfy test` passes (or you say it could not reach the source), a test using `reflowfy.testing.run_pipeline` exists, and your report lists what no test could verify (Kafka, dedup, schedules).
