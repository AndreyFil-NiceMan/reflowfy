"""`reflowfy test` against the stack: a chain that breaks the append-only rule still shows the
steps that ran before it did."""

import json

from tests.cli.conftest import Project
from tests.e2e.cli.conftest import ELASTICSEARCH, live_env

PIPELINE = f"""
from reflowfy import AbstractPipeline, RuntimeParams, console_destination, elastic_source
from reflowfy import transformation


@transformation("untangle_first")
def untangle_first(records, runtime_params):
    runtime_params["seen"] = True
    return records


@transformation("untangle_other")
def untangle_other(records, runtime_params):
    return records


class UntangleChain(AbstractPipeline[RuntimeParams]):
    name = "cli_untangle_chain"

    def define_source(self, runtime_params):
        return elastic_source(
            url="{ELASTICSEARCH}",
            index="e2e-test-events",
            base_query={{"query": {{"match_all": {{}}}}}},
        )

    def define_transformations(self, records, runtime_params):
        if runtime_params.get("seen"):
            return [untangle_other]
        return [untangle_first]

    def define_destination(self, records, runtime_params):
        return console_destination()
"""


def test_a_chain_that_changes_behind_itself_shows_the_steps_that_ran(project: Project) -> None:
    project.write_pipeline("cli_untangle_chain", PIPELINE)
    result = project.cli(
        "test", "cli_untangle_chain", "--no-input", "--limit", "5", "--json", env=live_env()
    )
    assert result.code == 1, result.out + result.err
    [batch] = json.loads(result.out)["batches"]
    assert [step["name"] for step in batch["steps"]] == ["untangle_first"], batch
