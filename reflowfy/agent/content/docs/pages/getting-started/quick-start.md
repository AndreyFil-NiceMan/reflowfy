# Quick Start

> Online: https://reflowfy.dev/getting-started/quick-start

Scaffold a project, run its sample pipeline in your terminal, test it with pytest, then run it on
the local Docker stack.

## 1. Create a project

```bash
reflowfy init my_project
cd my_project
```

This writes a [uv](https://docs.astral.sh/uv/) project (`pyproject.toml` and `uv.lock`), your
code under `src/`, starter tests, the Dockerfiles and `docker-compose.yml`, a `.env`, and the
context for coding agents. See [Project Structure](project-structure.md) for every file.

```
my_project/
├── src/
│   ├── pipelines/my_pipeline.py      ← sample pipeline
│   ├── sources/  destinations/  transformations/  queries/
├── tests/test_my_pipeline.py          ← starter tests
├── pyproject.toml  uv.lock
├── Dockerfile.api  Dockerfile.reflow-manager  Dockerfile.worker
├── docker-compose.yml
├── .env
└── AGENTS.md  CLAUDE.md  .claude/skills/reflowfy/
```

## 2. Look at the sample pipeline

`src/pipelines/my_pipeline.py` reads generated users from a mock source, keeps the active ones,
upper-cases their names and prints them. Trimmed, with the transformations as `@transformation`
functions:

```python
from reflowfy import (
    AbstractPipeline,
    Records,
    RuntimeParams,
    console_destination,
    mock_source,
    transformation,
)
from reflowfy.sources.mock import generate_sample_data

SAMPLE_DATA = generate_sample_data(count=500)


class MyParams(RuntimeParams, total=False):
    """This pipeline's parameters (none yet)."""


@transformation
def filter_active_users(records: Records, runtime_params: MyParams) -> Records:
    return [r for r in records if r["data"].get("active", False)]


@transformation
def uppercase_names(records: Records, runtime_params: MyParams) -> Records:
    for r in records:
        r["data"]["first_name"] = r["data"]["first_name"].upper()
    return records


class MyPipeline(AbstractPipeline[MyParams]):
    name = "my_pipeline"

    def define_source(self, runtime_params: MyParams):
        return mock_source(data=SAMPLE_DATA, batch_size=10)  # 10 records per job

    def define_transformations(self, records, runtime_params: MyParams):
        return [filter_active_users, uppercase_names]

    def define_destination(self, records, runtime_params: MyParams):
        return console_destination(pretty_print=True, max_records_display=10)
```

There is no registration call: any class with a `name` under `src/pipelines/` is discovered
when a service (or the CLI) starts.

## 3. Run it in your terminal (no Docker)

```bash
reflowfy test my_pipeline --dry-run -l 5
```

```
╭────────────────────────────────────────────╮
│ 🧪 Testing my_pipeline                     │
╰────────────────────────────────────────────╯

No parameters needed for this pipeline.

⚙️  Params: {}
📊 Record limit: 5
...
Fetching records (limit=5)...
✓ Fetched 5 records
  ✓ filter_active_users  5 → 3 records  (-2)
  ✓ uppercase_names  3 → 3 records  (±0)

📋 Sample output (3 of 3 records):
  Record 1:
    {
      "data": {
        "id": 2,
        "first_name": "FRANK",
        ...
        "active": true
      }
    }
  ...

🏜️  Dry run — skipped destination send

✅ Test complete: 3 records processed
```

`reflowfy test` runs the pipeline through the same per-job code a worker uses. It reads the
**real** source; `--dry-run` only skips the send. It exits non-zero on failure, so it can gate
CI. See [`reflowfy test`](../cli/test.md).

## 4. Test it with pytest (offline)

The starter test runs the pipeline on records you give it, with no network:

```bash
uv add --dev "reflowfy[test]"
uv run pytest
```

```python
from reflowfy.testing import assert_ok, run_pipeline


def test_pipeline_end_to_end():
    result = run_pipeline(
        "my_pipeline",
        records=[
            {"id": 1, "first_name": "ada", "last_name": "lovelace", "active": True},
            {"id": 2, "first_name": "alan", "last_name": "turing", "active": False},
        ],
    )
    assert_ok(result)
    assert len(result.sent) == 1
    assert result.sent[0]["data"]["first_name"] == "ADA"
```

More in [Testing pipelines](../testing/testing-pipelines.md).

## 5. Run the local stack (Docker)

Load the Reflowfy base image once (see [Installation](installation.md#the-base-image-for-docker-builds)),
then:

```bash
reflowfy run --build -d
```

This starts PostgreSQL, pgAdmin, the ReflowManager (in `local` mode: jobs run in the manager
process, no Kafka) and the API. Open the Swagger UI at
[http://localhost:8000/docs](http://localhost:8000/docs), or call the pipeline's route:

```bash
curl -X POST "http://localhost:8000/pipelines/my_pipeline/run?mode=local"
```

```json
{
  "execution_id": "4f1c…",
  "pipeline_name": "my_pipeline",
  "mode": "local",
  "rate_limit": null,
  "status": {"state": "pending", "...": "..."}
}
```

:::tip Pass `mode=local` on the Compose stack
The run route's `mode` defaults to `distributed`. The scaffolded Compose stack has no Kafka and no
workers, so pass `?mode=local` there.
:::

Follow the execution:

```bash
curl http://localhost:8000/executions/<execution_id>/status
curl http://localhost:8001/executions/<execution_id>/stats   # the manager: job counts, errors
docker compose logs -f reflow-manager                         # the console destination prints here
```

## Next steps

- [Project Structure](project-structure.md): what each file is for.
- [Pipeline basics](../core-concepts/pipelines/pipeline-basics.md): the full pipeline API.
- [Sources](../sources/elasticsearch.md): connect to real data.
- [Kubernetes](../deployment/kubernetes.md): deploy with Kafka and autoscaled workers.
