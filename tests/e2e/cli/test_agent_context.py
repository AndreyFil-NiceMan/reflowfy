"""The agent context in a project made by the real CLI, with the E2E stack up: a project
scaffolded by `reflowfy init` carries AGENTS.md and the skill's router, `skill install
--docs-url` points its agents at the reflowfy-docs server, and a pipeline written from the
docs' pipeline example runs with `reflowfy test`."""

import json

from tests.e2e.cli.conftest import live_env

PIPELINE = """
from typing import Literal

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    Param,
    Records,
    RuntimeParams,
    console_destination,
    mock_source,
    transformation,
)


class OrdersParams(RuntimeParams, total=False):
    region: Required[Literal["eu", "us"]]
    min_amount: Annotated[NotRequired[int], Param("Smallest order to keep", default=0)]


@transformation("e2e_agent_keep_large")
def keep_large(records: Records, runtime_params: OrdersParams) -> Records:
    floor = runtime_params.get("min_amount", 0)
    return [r for r in records if r["data"]["amount"] >= floor]


class OrdersPipeline(AbstractPipeline[OrdersParams]):
    name = "e2e_agent_orders"

    def define_source(self, runtime_params: OrdersParams):
        return mock_source(data=[{"id": 1, "amount": 5}, {"id": 2, "amount": 50}])

    def define_transformations(self, records, runtime_params: OrdersParams):
        return [keep_large]

    def define_destination(self, records, runtime_params: OrdersParams):
        return console_destination()
"""


def test_the_scaffolded_context_is_there_and_its_example_pipeline_runs(project):
    skill = project.path / ".claude/skills/reflowfy"
    assert [f.name for f in skill.iterdir()] == ["SKILL.md"]
    # No docs server was named: no MCP entry. `skill install --docs-url` adds it.
    assert not (project.path / ".mcp.json").exists()
    # The .env init writes holds the Kafka password: the project's .gitignore keeps it out.
    assert ".env" in (project.path / ".gitignore").read_text().splitlines()
    refused = project.cli("skill", "install", "--docs-url", "docs.example.com", env=live_env())
    assert refused.code == 2 and "must be a full URL" in refused.text, str(refused)
    assert not (project.path / ".mcp.json").exists()
    added = project.cli(
        "skill", "install", "--docs-url", "https://docs.example.com", env=live_env()
    )
    assert added.code == 0, str(added)
    mcp = json.loads((project.path / ".mcp.json").read_text())["mcpServers"]["reflowfy-docs"]
    assert mcp == {"type": "http", "url": "https://docs.example.com/mcp"}
    for gone in ("docs", "mcp"):  # the docs are read from the server only
        assert project.cli(gone, env=live_env()).code == 2

    project.write_pipeline("e2e_agent_orders", PIPELINE)
    result = project.cli(
        "test",
        "e2e_agent_orders",
        "--no-input",
        "--json",
        "-p",
        "region=eu",
        "-p",
        "min_amount=10",
        env=live_env(),
    )
    assert result.code == 0, str(result)
    (batch,) = result.json["batches"]
    assert batch["records_fetched"] == 2
    assert batch["records_out"] == 1  # min_amount=10 keeps the order of 50, drops the 5
    assert [(s["name"], s["records_in"], s["records_out"]) for s in batch["steps"]] == [
        ("e2e_agent_keep_large", 2, 1)
    ]

    # What `reflowfy new pipeline` writes from the wheel is what an agent copies: its imports
    # come from the top-level package only.
    for name, extra in (("e2e_agent_new", []), ("e2e_agent_new_push", ["--push"])):
        made = project.cli("new", "pipeline", name, *extra, env=live_env())
        assert made.code == 0, str(made)
        text = (project.path / "src" / "pipelines" / f"{name}.py").read_text()
        assert "from reflowfy." not in text
        assert "from reflowfy import BaseDestination" in text
        assert 'runtime_params["pushed_records"]' not in text

    # An agent runs `--json` and reads stdout; a failure before the report says why on stderr.
    missing = project.cli("test", "e2e_agent_orders", "--no-input", "--json", env=live_env())
    assert missing.code == 2, str(missing)
    assert missing.out == ""
    assert "Required parameter 'region' not supplied" in missing.err
