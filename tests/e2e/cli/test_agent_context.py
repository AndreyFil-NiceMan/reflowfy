"""The agent context in a project made by the real CLI, with the E2E stack up: a project
scaffolded by `reflowfy init` carries AGENTS.md and the skill (its router and the docs site's
pages), `reflowfy docs` prints a page, and a pipeline written from the docs' pipeline example
runs with `reflowfy test`."""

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
    assert (skill / "docs/core-concepts/pipelines/abstract-pipeline.md").is_file()
    assert not (skill / "references").exists()

    docs = project.cli("docs", "pipeline", env=live_env())
    assert docs.code == 0, str(docs)
    assert docs.out.startswith("# AbstractPipeline\n\n> Online: https://reflowfy.dev/")
    assert "AbstractPipeline[" in docs.out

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
