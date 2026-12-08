"""Plan row 8: `reflowfy test` on a pipeline that starts others, the target in another file."""

import pytest

CHILD = """
from typing import Any, List

from reflowfy import AbstractPipeline, PushPipeline, RuntimeParams, console_destination, mock_source


class Child(PushPipeline[RuntimeParams]):
    name = "child"

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()


class Plain(AbstractPipeline[RuntimeParams]):
    name = "plain_child"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
"""

PARENT = """
from typing import Any, Dict, List

from reflowfy import (
    AbstractPipeline,
    Records,
    RuntimeParams,
    console_destination,
    mock_source,
    pipeline_destination,
    start_pipeline,
    transformation,
)


@transformation
def kick_off(records: Records, runtime_params: Dict[str, Any]) -> Records:
    MODE
    return records


class Parent(AbstractPipeline[RuntimeParams]):
    name = "parent"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return mock_source([{"id": 1}, {"id": 2}, {"id": 3}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [kick_off]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        DESTINATION
"""

CONSOLE = "return console_destination()"


def parent(mode: str, destination: str = CONSOLE) -> str:
    return PARENT.replace("MODE", mode).replace("DESTINATION", destination)


@pytest.fixture
def proj(project):
    project.write_pipeline("child", CHILD, folder="pipelines/team_b")
    project.write("src/pipelines/team_b/__init__.py", "")
    return project


def _both(proj, *args):
    """Run by name and by path; both must give the same answer."""
    by_name = proj.cli("test", "parent", "--no-input", *args)
    by_path = proj.cli("test", "src/pipelines/parent.py", "--no-input", *args)
    return by_name, by_path


def test_start_pipeline_from_a_transformation(proj):
    proj.write_pipeline("parent", parent('start_pipeline("child", records=records)'))
    for result in _both(proj, "--dry-run"):
        assert result.code == 0, str(result)
        assert "would start child (3 records" in result.out


def test_start_a_plain_pipeline_with_params(proj):
    proj.write_pipeline("parent", parent('start_pipeline("plain_child", params={"day": "x"})'))
    for result in _both(proj, "--dry-run", "--json"):
        assert result.code == 0, str(result)
        started = result.json["batches"][0]["started_pipelines"]
        assert started == [
            {"pipeline": "plain_child", "records": 0, "params": {"day": "x"}, "rate_limit": None}
        ]


def test_pipeline_destination(proj):
    proj.write_pipeline("parent", parent("pass", 'return pipeline_destination("child")'))
    for result in _both(proj):
        assert result.code == 0, str(result)
        assert "would start child (3 records" in result.out


def test_a_bare_push_pipeline_class_as_the_destination(proj):
    proj.write_pipeline(
        "parent",
        parent(
            "pass",
            "from pipelines.team_b.child import Child\n        return Child",
        ),
    )
    for result in _both(proj, "--json"):
        assert result.code == 0, str(result)
        started = result.json["batches"][0]["started_pipelines"]
        assert [(s["pipeline"], s["records"]) for s in started] == [("child", 3)]


@pytest.mark.parametrize(
    "call, message",
    [
        ('start_pipeline("ghost", records=records)', "ghost"),
        ('start_pipeline("plain_child", records=records)', "plain_child"),
    ],
)
def test_a_bad_call_fails_the_job(proj, call, message):
    proj.write_pipeline("parent", parent(call))
    for result in _both(proj, "--dry-run"):
        assert result.code == 1, str(result)
        assert "PipelineStartError" in result.text and message in result.text
