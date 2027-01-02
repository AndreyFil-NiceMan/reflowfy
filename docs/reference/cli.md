# The `reflowfy` command

## The `reflowfy` CLI

| Command | What it does |
| --- | --- |
| `reflowfy init [path] --name --lock/--no-lock` | Scaffold a project: `src/pipelines`, `sources`, `destinations`, `transformations`, `queries`, `pyproject.toml`, `uv.lock`, three Dockerfiles, `.env`, `docker-compose.yml`, starter tests. A file that cannot be written stops it with an error (exit 1); only a failed `uv lock` is a warning. |
| `reflowfy new pipeline <name> [--push]` | Scaffold a pipeline and its test. `--push` makes a `PushPipeline`. |
| `reflowfy new source \| destination \| transformation <name>` | Scaffold a reusable component. |
| `reflowfy test <pipeline or file>` | Run a pipeline locally, no Docker (see below). |
| `reflowfy run [--build] [--detach]` | Start the local Docker Compose stack. |
| `reflowfy build` | Build and push images (`--registry`, `--project`, `--push/--no-push`, `--no-cache`, `--tag`). |
| `reflowfy deploy` | Helm deploy to Kubernetes or OpenShift ([operations.md](operations.md)). |
| `reflowfy check` | `kubectl get pods`: cluster health only. |
| `reflowfy validate` | Import the project as the services do and list what does not load, and parameters and schedules that cannot be read or satisfied. For CI. |
| `reflowfy analytics init \| status` | Create or check the tables of the run history in ClickHouse, and check that `CLICKHOUSE_URL` reaches one shard (exit 1 when it reaches servers with different rows). |
| `reflowfy skill install [--docs-url URL]` | Give a project's coding agents `AGENTS.md`, the Reflowfy skill and the docs server. |
| `reflowfy version` or `-v` | Print the version. |

Every command reads the `.env` of the current folder, or of the nearest folder above it that has one,
and the `.env.pipelines` and `deploy/values.yaml` beside it when the current folder has none of its own.

## `reflowfy test`

Fetches a capped sample through the same execution core the worker uses, applies the steps, and reports what each did (`5 -> 2 records (-3)`). A failing step names itself, the failing record index and the line. Parameters that `validate_parameters` refuses stop it with exit code 2, as `/run` answers 422. Exit code is non-zero on failure, so it works as a CI gate. The exception: when only some jobs of a `PushPipeline` fail, the exit code is 0 (`"ok": false` in `--json`); pass `--fail-fast` in CI.

| Flag | Effect |
| --- | --- |
| `--dry-run` | Print records instead of sending them. Messages and requests are built all the same: one that cannot be built fails the run (an optional destination only warns and is counted). So does a record rate limit the destination cannot follow. |
| `-l, --limit N` | Cap records fetched (default 100). |
| `-v`, `-vv` | Each job's steps, step timings and `runtime_params`; `-vv` shows every record and full tracebacks. |
| `-p, --param k=v` | Set a parameter without a prompt (repeatable). A moment without a zone, `-p since="2026-12-27 17:30:00"`, is on the pipeline's clock ([parameters.md](parameters.md)). |
| `--no-input` | Never prompt; fail on a missing required parameter. |
| `--json` | Machine-readable report on stdout; pipeline prints go to stderr. |
| `--fail-fast` | On a push pipeline, stop at the first failed job. |
| `--save-fixture NAME`, `--fixture NAME`, `--update-fixture` | Record, replay and refresh a fixture of the run. A name is kept as `tests/fixtures/<folder>/<pipeline>/<name>.json`, `<folder>` being where the pipeline is under `pipelines/`; a value with a slash or ending in `.json` is a path. |
| `--redact`, `--ignore`, `--freeze-step`, `--max-body-kb` | Fixture controls: hide values, ignore fields, freeze a step's recorded output, cap stored bodies. |
| `--follow-starts / --no-follow-starts` | Run the children of `start_pipeline` and `pipeline_destination` (default) or only list them. |

Parameters with `Literal` choices are picked with arrow keys in a terminal (`REFLOWFY_NO_MENU=1` keeps the typed prompt).
