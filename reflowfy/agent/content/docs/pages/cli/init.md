# reflowfy init

> Online: https://reflowfy.dev/cli/init

Create a Reflowfy project: a uv project with a sample pipeline, example components, starter
tests, Dockerfiles, a Compose stack, a `.env`, and context for coding agents.

## Usage

```bash
reflowfy init [PATH] [--name NAME] [--lock/--no-lock] [--agent claude|opencode|both|none]
              [--docs remote|local|none] [--docs-url URL]
```

## Arguments and options

| Argument / option | Default | Description |
|---|---|---|
| `PATH` | `.` | Directory to initialize (created if missing). |
| `--name NAME` | `my_pipeline` | Name of the sample pipeline (`src/pipelines/NAME.py`, `tests/test_NAME.py`). Must be a Python identifier and not a keyword. |
| `--lock` / `--no-lock` | `--lock` | Run `uv lock` to create `uv.lock`. If uv is not installed, or locking fails, init warns and goes on; run `uv lock` yourself later. |
| `--agent` | `both` | Write the coding-agent context for `claude`, `opencode` or `both`; `none` skips it. See [`reflowfy docs`](./docs.md). |
| `--docs` | `remote` when the docs server is known, else `local` | How the agents read these pages: `remote` (the docs server's MCP endpoint), `local` (`reflowfy mcp`, offline) or `none`. |
| `--docs-url` | `$REFLOWFY_DOCS_URL` | The docs server's address, for `--docs remote`. |

## Examples

```bash
# A new directory
reflowfy init my_project
cd my_project

# The current directory
reflowfy init

# Name the first pipeline
reflowfy init my_project --name user_sync

# No agent files, no lock (e.g. offline)
reflowfy init my_project --agent none --no-lock
```

## What it creates

```
my_project/
├── src/
│   ├── pipelines/my_pipeline.py
│   ├── sources/example_source.py
│   ├── destinations/example_destination.py
│   ├── transformations/example_transform.py
│   └── queries/example_query.sql, example_query.json
├── tests/
│   ├── conftest.py
│   ├── test_my_pipeline.py
│   └── fixtures/
├── pyproject.toml
├── uv.lock                     (with --lock and uv installed)
├── Dockerfile.api
├── Dockerfile.reflow-manager
├── Dockerfile.worker
├── docker-compose.yml
├── .dockerignore
├── .env                        (mode 600, random POSTGRES_PASSWORD)
├── AGENTS.md                   (with --agent)
├── CLAUDE.md                   (claude or both)
├── .mcp.json                   (claude or both: the reflowfy-docs MCP server)
├── opencode.json               (opencode or both: the same, for OpenCode)
└── .claude/skills/reflowfy/    (SKILL.md; claude or both, .opencode/skills/reflowfy/ for opencode)
```

Each folder under `src/` gets an `__init__.py`. See [Project Structure](../getting-started/project-structure.md)
for what each part is for.

- **The sample pipeline** reads 500 generated users from `mock_source`, filters, transforms and
  prints them with `console_destination`. It declares its parameters as a `RuntimeParams`
  TypedDict, so it is the pattern to copy.
- **Starter tests** run the sample pipeline with `reflowfy.testing` and show how to mock HTTP
  calls and record fixtures. Install the test tools with `uv add --dev "reflowfy[test]"`, then
  `uv run pytest`.
- **`pyproject.toml`** lists `reflowfy>=<installed version>` and sets `package = false` (your
  code under `src/` is loaded from `PYTHONPATH`, not installed).
- **The Dockerfiles** are uv-only: they build `FROM` the Reflowfy base image, run
  `uv sync --locked` against your `pyproject.toml` / `uv.lock`, copy `src/`, and run as user
  `10001` (group `0`). See [Docker Compose](../deployment/docker-compose.md).

## Running it again

`init` is safe to rerun in an existing project: it creates only what is missing and prints
`Kept existing …` for files you already have. `.env`, `pyproject.toml`, the Dockerfiles,
`AGENTS.md` and `CLAUDE.md` are never overwritten. The skill folder is refreshed, and the
`reflowfy-docs` entry is added to `.mcp.json` / `opencode.json` only where it is missing.

## Next steps

```bash
cd my_project
reflowfy test my_pipeline --dry-run   # no Docker, fastest loop
uv add --dev "reflowfy[test]" && uv run pytest
reflowfy run --build                  # the full local stack
```

Before the first commit, add a `.gitignore` (at least `.env`, `.venv/`, `__pycache__/`); the
scaffold does not write one. Commit `uv.lock`: the images need it.
