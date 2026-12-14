# Project Structure

> Online: https://reflowfy.dev/getting-started/project-structure

`reflowfy init my_project` writes:

```
my_project/
├── src/
│   ├── pipelines/
│   │   ├── __init__.py
│   │   └── my_pipeline.py          # sample pipeline (name from --name)
│   ├── sources/
│   │   └── example_source.py       # reusable source factory (plain function)
│   ├── destinations/
│   │   └── example_destination.py  # reusable destination factory (plain function)
│   ├── transformations/
│   │   └── example_transform.py    # shared transformation
│   └── queries/
│       ├── example_query.sql       # SQL template ({{ }} values are bound)
│       └── example_query.json      # Elasticsearch query template
├── tests/
│   ├── conftest.py                 # puts src/ on sys.path for pytest
│   ├── test_my_pipeline.py         # starter tests (reflowfy.testing)
│   └── fixtures/                   # recorded fixtures, replayed by pytest
├── pyproject.toml                  # uv project; lists reflowfy
├── uv.lock                         # what the images install (uv lock)
├── Dockerfile.api
├── Dockerfile.reflow-manager
├── Dockerfile.worker
├── docker-compose.yml              # local stack (reflowfy run)
├── .dockerignore
├── .env                            # deployment configuration (mode 600)
├── AGENTS.md                       # coding-agent context
├── CLAUDE.md                       # "@AGENTS.md"
├── .mcp.json / opencode.json       # the reflowfy-docs MCP server: these pages, for agents
└── .claude/skills/reflowfy/        # the reflowfy skill (SKILL.md)
```

Running `reflowfy init` again in an existing project only adds what is missing: it never
overwrites a file you already have.

:::note No `.gitignore`
The scaffold does not write a `.gitignore`. Add one (at least `.env`, `.venv/`, `__pycache__/`)
before your first commit: `.env` can hold credentials. Do commit `pyproject.toml` and `uv.lock`.
:::

## `src/`

Your code lives under `src/`, which the images and the CLI put on `PYTHONPATH`. It is not an
installable package (`[tool.uv] package = false`), so modules import each other by their folder
name: `from transformations.example_transform import ExampleTransform`.

At startup every service imports every module under `src/pipelines/` (the `PIPELINE_MODULE`,
default `pipelines`) and the sibling `sources/`, `destinations/` and `transformations/` folders.
Importing a pipeline class registers it.

### `src/pipelines/`

One module per pipeline (or several per module). Any subclass of `AbstractPipeline` or
`PushPipeline` with a `name` attribute is registered automatically:

```python
# src/pipelines/user_sync.py
from reflowfy import AbstractPipeline, RuntimeParams


class UserSyncParams(RuntimeParams, total=False):
    region: str


class UserSyncPipeline(AbstractPipeline[UserSyncParams]):
    name = "user_sync"
    ...
```

Pipeline names are global: keep them unique across the project.

:::caution A pipeline that fails to construct is skipped silently
If the class's `__init__` raises (for example because a configuration value is missing), it is
not registered and no error is shown. When a pipeline does not appear in `GET /pipelines` or
`reflowfy test`, check that it can be constructed.
:::

**Subfolders become URL segments and Swagger groups.** A pipeline in
`src/pipelines/billing/invoices.py` named `invoices` is run with
`POST /pipelines/billing/invoices/run` and listed under a `billing` tag in the Swagger UI; a
pipeline at the top level is `POST /pipelines/<name>/run`. `GET /pipelines` reports each
pipeline's `folder` and `run_path`.

### `src/sources/` and `src/destinations/`

Reusable, pre-configured connectors are **plain functions** that return a source or destination.
There is no decorator to register them: import and call them from your pipeline's
`define_source` / `define_destination`.

```python
# src/sources/prod_elastic.py
from typing import Any

from reflowfy import BaseSource, elastic_source, secret


def prod_elastic(index: str, **overrides: Any) -> BaseSource:
    return elastic_source(
        url="https://es.internal:9200",
        index=index,
        auth=("reflowfy", secret("ES_PASSWORD")),
        **overrides,
    )
```

```python
# src/destinations/prod_kafka.py
from typing import Any

from reflowfy import BaseDestination, kafka_destination


def prod_kafka(topic: str, **overrides: Any) -> BaseDestination:
    return kafka_destination(bootstrap_servers="kafka:9092", topic=topic, **overrides)
```

`src/destinations/` is also where a router written with `@destination(per_record=True)` goes;
see [Per-record destinations](../destinations/per-record-destinations.md). A custom
`BaseSource` subclass can live in `src/sources/` too: it is registered when its module is
imported, so workers can rebuild it ([Custom sources](../sources/custom-sources.md)).

### `src/transformations/`

Shared steps, usually `@transformation` functions:

```python
# src/transformations/add_display_name.py
from typing import Any, Dict

from reflowfy import Records, transformation


@transformation
def add_display_name(records: Records, runtime_params: Dict[str, Any]) -> Records:
    for record in records:
        data = record["data"]
        data["display_name"] = f"{data.get('name', '')} <{data.get('email', '')}>"
    return records
```

```python
# in a pipeline
from transformations.add_display_name import add_display_name

def define_transformations(self, records, runtime_params):
    return [add_display_name]
```

Transformation names (the function name by default) are metric labels and must be unique.
See [Transformations](../core-concepts/transformations.md) and
[Per-record and async steps](../core-concepts/per-record-and-async.md).

### `src/queries/`

Query templates. Inside a pipeline or transformation, `self.load_query("example_query.sql")`
finds the file anywhere under `queries/` (subfolders too), returning `.json` parsed to a dict
and `.sql`/`.txt` as text. Outside a class, `from reflowfy import load_query`.

In SQL templates every `{{ value }}` becomes a bound parameter (never pasted into the SQL), and a
table or column name needs `{{ name | ident }}`. See [SQL source](../sources/sql.md).

## `tests/`

Starter tests written with `reflowfy.testing`; run them with `uv run pytest` after
`uv add --dev "reflowfy[test]"`. `reflowfy new pipeline` adds a `tests/test_<name>.py` for each
new pipeline, marked `xfail(strict=True)` until you implement it (remove the marker then).
Every JSON file you record into `tests/fixtures/` with `reflowfy test --save-fixture` is
replayed by pytest. See [Testing pipelines](../testing/testing-pipelines.md).

## `pyproject.toml` and `uv.lock`

The project is managed with uv. Add a dependency with `uv add <package>`, which updates both
files. The service images install exactly what `uv.lock` pins (`uv sync --locked`), and the
build fails if the lock is stale; `reflowfy build` and `reflowfy run --build` refuse to start
without both files. Inside the images, Reflowfy itself comes from the base image, not from the
lock.

## Dockerfiles and `docker-compose.yml`

`Dockerfile.api`, `Dockerfile.reflow-manager` and `Dockerfile.worker` build `FROM` the
Reflowfy base image (`REFLOWFY_BASE_IMAGE`), install your locked dependencies, copy `src/`, and
run as the non-root user `10001` (group `0`, the OpenShift convention). They use no
`requirements.txt`. `docker-compose.yml` is the local stack started by `reflowfy run`; see
[Docker Compose](../deployment/docker-compose.md).

## `.env`

Deployment configuration (registry, Kafka, database, KEDA, logging) read by the CLI and the
Compose file. `reflowfy init` fills a random `POSTGRES_PASSWORD` per project. See
[Configuration](configuration.md).

## Agent context

`AGENTS.md`, `CLAUDE.md` and the skill folder teach coding agents (Claude Code, OpenCode) how to
work in a Reflowfy project. Choose the target with `reflowfy init --agent`, skip it with
`--agent none`, and refresh the skill after an upgrade with `reflowfy skill install`. See
[`reflowfy docs` and the agent skill](../cli/docs.md).
