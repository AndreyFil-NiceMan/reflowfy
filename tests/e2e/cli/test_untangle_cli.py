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
    looked_up = events().fetch(runtime_params, limit=5)
    if len(looked_up) != 5:  # five of them, from pages of two
        raise ValueError(f"looked up {{len(looked_up)}}")
    runtime_params["seen"] = True
    return records


@transformation("untangle_other")
def untangle_other(records, runtime_params):
    return records


def events():
    return elastic_source(
        url="{ELASTICSEARCH}",
        index="e2e-test-events",
        size=2,
        base_query={{"query": {{"match_all": {{}}}}}},
    )


class UntangleChain(AbstractPipeline[RuntimeParams]):
    name = "cli_untangle_chain"

    def define_source(self, runtime_params):
        return events()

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


MISTAKES = {
    "on_error": (
        "from reflowfy import transformation\n\n\n"
        "@transformation(per_record=True, on_error='drop')\n"
        "def keep(record, runtime_params):\n    return record\n",
        "transformation: on_error must be 'fail', 'skip' or 'keep', got 'drop'",
    ),
    "timeout": (
        "from reflowfy import transformation\n\n\n"
        "@transformation(per_record=True, timeout=0)\n"
        "async def keep_soon(record, runtime_params):\n    return record\n",
        "transformation: timeout must be > 0",
    ),
    "retry_on": (
        "from reflowfy import JobRetryConfig\n\nRETRY = JobRetryConfig(retry_on='TimeoutError')\n",
        "retry_on must be a tuple of exception classes",
    ),
}


def test_a_setting_that_a_step_cannot_have_is_named_by_validate(project: Project) -> None:
    for name, (text, _) in MISTAKES.items():
        project.write_pipeline(f"cli_untangle_{name}", text)
    result = project.cli("validate")
    assert result.code == 1, result.out + result.err
    shown = " ".join(result.text.split())
    for _, told in MISTAKES.values():
        assert told in shown, shown
