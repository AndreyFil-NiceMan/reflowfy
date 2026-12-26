"""docs/reference/ is what the agents that plan a feature know of the framework: it names
everything a pipeline author can import, set, implement or type, in small files with an index."""

import ast
import inspect
import re
from pathlib import Path

import click
import pytest
import typer

import reflowfy
from reflowfy.cli.main import app
from reflowfy.core.abstract_pipeline import (
    ASYNC_CAPABLE_HOOKS,
    SYNC_ONLY_HOOKS,
    AbstractPipeline,
)
from reflowfy.core.push_pipeline import PushPipeline

DOCS = Path(__file__).resolve().parents[2] / "docs"
INDEX = DOCS / "reference/README.md"
FILES = sorted((DOCS / "reference").glob("*.md"))
FEATURES = "\n".join(file.read_text() for file in FILES)
MAX_BYTES = 8192
NOT_AUTHORED = {"execution_only_params"}


def settings() -> set[str]:
    declared = {**AbstractPipeline.__annotations__, **PushPipeline.__annotations__}
    return {name for name in declared if not name.startswith("_")} - NOT_AUTHORED


def options() -> set[str]:
    """``factory(option)`` for every built-in source and destination."""
    made = [n for n in reflowfy.__all__ if n.endswith(("_source", "_destination"))]
    return {
        f"{name}({option.name})"
        for name in made
        for option in inspect.signature(getattr(reflowfy, name)).parameters.values()
        if option.kind is not option.VAR_KEYWORD
    }


def commands() -> set[str]:
    group = typer.main.get_command(app)
    assert isinstance(group, click.Group)
    return {f"reflowfy {name}" for name, command in group.commands.items() if not command.hidden}


@pytest.mark.parametrize(
    "names",
    [
        set(reflowfy.__all__),
        settings(),
        {*SYNC_ONLY_HOOKS, *ASYNC_CAPABLE_HOOKS},
        commands(),
    ],
    ids=["imports", "settings", "hooks", "commands"],
)
def test_the_reference_names_it(names):
    assert names
    assert {n for n in names if not re.search(rf"`{re.escape(n)}\b", FEATURES)} == set()


def test_the_reference_names_every_option_of_a_connector():
    missing = set()
    for option in options():
        factory, name = option[:-1].split("(")
        rows = "\n".join(ln for ln in FEATURES.splitlines() if f"`{factory}" in ln)
        if not re.search(rf"\b{name}\b", rows):
            missing.add(option)
    assert missing == set()


def test_every_file_is_small_and_in_the_index():
    index = INDEX.read_text()
    assert {f.name for f in FILES if f.stat().st_size > MAX_BYTES} == set()
    assert {f.name for f in FILES if f != INDEX and f"]({f.name})" not in index} == set()


def test_the_index_has_every_feature_a_plan_answers_for():
    script = (DOCS.parent / "scripts/feature_plan.py").read_text()
    listed = ast.literal_eval(re.search(r"^FEATURES = (\(.*?^\))", script, re.S | re.M)[1])
    index = INDEX.read_text()
    assert listed and [name for name in listed if f"| {name} | [" not in index] == []


def test_the_map_of_the_docs_names_every_document():
    text = (DOCS / "README.md").read_text()
    documents = {f.name for f in DOCS.glob("*.md")} - {"README.md"}
    assert {name for name in documents if f"]({name})" not in text} == set()


def test_the_links_between_them_work():
    pages = [DOCS / "README.md", *FILES, *(DOCS / "factory").glob("*.md")]
    broken = {
        f"{page.name}: {link}"
        for page in pages
        for link in re.findall(r"\]\(([^)#:]+)(?:#[^)]*)?\)", page.read_text())
        if not (page.parent / link).exists()
    }
    assert broken == set()
