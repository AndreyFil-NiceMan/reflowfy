"""Pipelines with one mistake each, shared by tests/cli, tests/e2e/cli and
tests/e2e_distributed: what the author wrote, and what reflowfy must say about it."""

from typing import Dict

HEADER = """
from typing import Any

from reflowfy import AbstractPipeline, PushPipeline, RuntimeParams, console_destination
from reflowfy.sources.mock import mock_source


"""

GOOD: Dict[str, str] = {
    "define_source": "return mock_source(data=[{'id': 1}, {'id': 2}])",
    "define_transformations": "return []",
    "define_destination": "return console_destination()",
}
ARGS = {
    "define_source": "self, runtime_params: Any",
    "define_transformations": "self, records: Any, runtime_params: Any",
    "define_destination": "self, records: Any, runtime_params: Any",
}


def pipeline(
    name: str, settings: str = "", base: str = "AbstractPipeline", named: bool = True, **hooks: str
) -> str:
    """The file of a pipeline ``name``: ``hooks`` replaces a hook's body ("" leaves it out)."""
    lines = [f"class Orders({base}[RuntimeParams]):"]
    if named:
        lines.append(f'    name = "{name}"')
    if settings:
        lines.append(f"    {settings}")
    for hook, body in {**GOOD, **hooks}.items():
        if body:
            args = ARGS.get(hook, ARGS["define_transformations"])
            lines += ["", f"    def {hook}({args}) -> Any:", f"        {body}"]
    return HEADER + "\n".join(lines) + "\n"
