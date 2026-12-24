"""Scaffold new Reflowfy components."""

import keyword
from pathlib import Path

import typer

from reflowfy.cli.project import components_dir, not_in_project


def _folder(kind: str) -> Path:
    """The project's folder for new ``kind`` files. Exits 1 outside a project's root, with
    nothing written: a second src/ made there is one the services never load."""
    base = components_dir()
    if base is None:
        from reflowfy.cli.utils import console

        console.print(f"❌ {not_in_project()}", style="red", markup=False, soft_wrap=True)
        raise typer.Exit(1)
    return base / kind


def check_name(name: str, what: str) -> None:
    """Refuse a name the generated code cannot use: it becomes a module, a function or a
    class's ``name`` and is imported as ``pipelines.<name>``, so it must be a Python
    identifier and not a keyword, in plain English letters as pipeline names are
    (``core.registry`` refuses ``café``). Exits 2 (a usage error) with nothing written."""
    if name.isascii() and name.isidentifier() and not keyword.iskeyword(name):
        return
    from reflowfy.cli.utils import console

    console.print(
        f"❌ {name!r} is not a valid {what} name: use English letters, digits and underscores, "
        "not starting with a digit, and not a Python keyword (e.g. my_pipeline).",
        style="red",
    )
    raise typer.Exit(2)


def _pipeline_test(name: str, push: bool = False) -> str:
    """The starter test written beside a new pipeline.

    The new pipeline does nothing yet (its hooks raise "not implemented"), so that error is
    an expected failure; once the hooks are written the test simply runs.

    For a PushPipeline ``records`` is the pushed input, sent as it is; for any other
    pipeline it replaces the source and is wrapped as built-in sources return it.
    """
    if push:
        how = "# `records` is the pushed input, as in the /run body."
        expected = '[{"id": 1, "name": "example"}]'
    else:
        how = "# `records` replaces the pipeline's source, so define_source is not called."
        expected = '[{"data": {"id": 1, "name": "example"}}]'
    return f'''"""
Tests for the {name} pipeline. Run them with:  uv run pytest
(needs reflowfy[test] in the dev dependencies; if it is not there yet:
uv add --dev "reflowfy[test]")

reflowfy.testing runs the pipeline through the same code the worker runs, on the
records you give it, and keeps what it would have sent in memory: no Docker,
Kafka or database.
"""

import pytest

from reflowfy.testing import assert_ok, run_pipeline


def test_{name}_on_sample_records():
    {how}
    result = run_pipeline("{name}", records=[{{"id": 1, "name": "example"}}])
    # Only the stub's own error is expected; any other failure fails the test.
    if result.error is not None and "is not implemented" in str(result.error):
        pytest.xfail(f"{name} is not implemented yet: {{result.error}}")

    assert_ok(result)
    assert result.sent == {expected}


# One transformation on its own:
#
#   from reflowfy.testing import apply_transformation, make_records
#
#   def test_my_step():
#       out, skipped = apply_transformation(my_step, make_records([{{"id": 1}}]))
#       assert out == [...]
#
# A step that calls an HTTP API (anything not mocked fails the test):
#
#   def test_enrich(mock_http):
#       mock_http.get("https://api.internal/items/1", json={{"tier": "gold"}})
#       result = run_pipeline("{name}", records=[{{"id": 1}}])
#
# Or record one real run and let pytest replay it offline:
#
#   reflowfy test {name} --save-fixture tests/fixtures/{name}.json
'''


def _push_pipeline_source(name: str, class_name: str) -> str:
    """The file ``reflowfy new pipeline --push`` writes."""
    return f'''"""
Pipeline: {name}

A PushPipeline: the records are pushed to it — {{"records": [...]}} in the /run body,
or another pipeline's start_pipeline / pipeline_destination — and split into jobs
of records_per_job. Auto-registered — no need to call pipeline_registry.register().
"""

from typing import Any, List, Sequence

from typing_extensions import override

from reflowfy import BaseTransformation, PushPipeline, RuntimeParams
from reflowfy import BaseDestination, PipelineError, get_logger

logger = get_logger(__name__)


class {class_name}Params(RuntimeParams, total=False):
    """Parameters for {class_name} beyond the built-in `records`, declared as types."""


class {class_name}(PushPipeline[{class_name}Params]):
    """{class_name} pipeline."""

    name = "{name}"
    description = ""  # shown in the Swagger UI
    records_per_job = 100  # pushed records per job

    # The pushed records are each job's records: nothing is fetched. To use them
    # to fetch others instead, implement define_source; `records` is the job's share
    # (r["data"]["id"] for records another pipeline sends). It needs, at the top of the file,
    # from reflowfy import BaseSource, id_based_api_source
    #
    # @override
    # def define_source(
    #     self, records: List[Any], runtime_params: {class_name}Params
    # ) -> BaseSource:
    #     return id_based_api_source(base_url="https://api.example.com",
    #                                endpoint_template="/users/{{id}}",
    #                                ids=[r["id"] for r in records])

    @override
    def define_transformations(
        self, records: List[Any], runtime_params: {class_name}Params
    ) -> Sequence[BaseTransformation]:
        return []

    @override
    def define_destination(
        self, records: List[Any], runtime_params: {class_name}Params
    ) -> BaseDestination:
        logger.info("Resolving destination for %d records", len(records))
        # from reflowfy import kafka_destination
        # return kafka_destination(bootstrap_servers="kafka:9092", topic="output")
        raise PipelineError("define_destination is not implemented for {name}")
'''


def register(app: typer.Typer) -> None:
    """Register the new command."""

    new_app = typer.Typer(
        help="Add a pipeline, source, destination or transformation.", no_args_is_help=True
    )
    app.add_typer(new_app, name="new")

    @new_app.command()
    def pipeline(
        name: str = typer.Argument(help="Name of the pipeline (snake_case)"),
        push: bool = typer.Option(
            False,
            "--push",
            help="A PushPipeline: its records are pushed to it (the /run body, or "
            "another pipeline) instead of read from a source.",
        ),
    ) -> None:
        """Create a new pipeline file."""
        from rich.console import Console

        console = Console()

        check_name(name, "pipeline")
        target = _folder("pipelines") / f"{name}.py"
        if target.exists():
            console.print(f"⚠️  File already exists: {target}", style="yellow")
            raise typer.Exit(1)

        target.parent.mkdir(parents=True, exist_ok=True)

        class_name = "".join(word.capitalize() for word in name.split("_"))
        if not class_name.endswith("Pipeline"):
            class_name += "Pipeline"

        if push:
            target.write_text(_push_pipeline_source(name, class_name))
        else:
            target.write_text(f'''"""
Pipeline: {name}

Auto-registered — no need to call pipeline_registry.register().
"""

from typing import Any, List, Sequence

from typing_extensions import override

from reflowfy import AbstractPipeline, BaseTransformation, RuntimeParams
from reflowfy import BaseDestination, BaseSource, PipelineError, get_logger

# Uncomment when you declare parameters on {class_name}Params:
# from typing import Literal
# from typing_extensions import Annotated, NotRequired, Required
# from reflowfy import Param

# Works from anywhere — no `self` needed, so transformations, source functions
# and plain helpers can log too. execution_id / job_id / pipeline_name are
# attached to every record automatically.
logger = get_logger(__name__)


class {class_name}Params(RuntimeParams, total=False):
    """Parameters for {class_name}, declared once as types.

    Subclassing RuntimeParams brings in the execution-context keys
    (execution_id, batch_id, pipeline_name, created_at, ...). Add your own —
    each one becomes a validated, documented pipeline parameter, so there is no
    define_parameters() to write:

        env: Required[Literal["dev", "prod"]]
        limit: Annotated[NotRequired[int], Param("Max rows", default=100)]

    Declare here, too, any key your own code writes into runtime_params.
    """


class {class_name}(AbstractPipeline[{class_name}Params]):
    """{class_name} pipeline."""

    name = "{name}"
    description = ""  # shown in the Swagger UI
    rate_limit = 3000  # jobs per minute

    # define_parameters() is derived from {class_name}Params. Override it to
    # build the list by hand instead.

    @override
    def define_source(self, runtime_params: {class_name}Params) -> BaseSource:
        logger.info("Resolving source for {name}")
        # Raise from any define_* hook to fail deliberately; the message, type and
        # traceback land on the job record, and the error names the failing step.
        #   raise PipelineError("missing required config")
        #
        # Return a configured source
        # from reflowfy import elastic_source
        # return elastic_source(url="http://elasticsearch:9200", index="my-index")
        raise PipelineError("define_source is not implemented for {name}")

    # Or, to split the work into jobs yourself, implement define_jobs INSTEAD
    # of define_source — each element of the returned list is one job:
    #
    # @override
    # def define_jobs(self, runtime_params: {class_name}Params) -> Iterable[Any]:
    #     from reflowfy import chunk
    #     rows = httpx.get(runtime_params["url"]).json()["items"]
    #     return chunk(rows, size=10)   # 10 records per job

    @override
    def define_destination(
        self, records: List[Any], runtime_params: {class_name}Params
    ) -> BaseDestination:
        logger.info("Resolving destination for %d records", len(records))
        # Return a configured destination
        # from reflowfy import kafka_destination
        # return kafka_destination(bootstrap_servers="kafka:9092", topic="output")
        raise PipelineError("define_destination is not implemented for {name}")

    @override
    def define_transformations(
        self, records: List[Any], runtime_params: {class_name}Params
    ) -> Sequence[BaseTransformation]:
        return []
''')
        console.print(f"✅ Created pipeline: {target}", style="green")
        console.print(
            "   Next: implement "
            + ("define_destination" if push else "define_source and define_destination")
            + ": they raise 'is not implemented' until you do, so reflowfy test fails.",
            markup=False,
        )

        test_file = Path("tests") / f"test_{name}.py"
        if not test_file.exists():
            test_file.parent.mkdir(parents=True, exist_ok=True)
            test_file.write_text(_pipeline_test(name, push))
            console.print(f"✅ Created test: {test_file}  (run: uv run pytest)", style="green")

    @new_app.command(name="source")
    def source_(
        name: str = typer.Argument(help="Name of the reusable source (snake_case)"),
    ) -> None:
        """Create a new reusable source configuration."""
        from rich.console import Console

        console = Console()

        check_name(name, "source")
        target = _folder("sources") / f"{name}.py"
        if target.exists():
            console.print(f"⚠️  File already exists: {target}", style="yellow")
            raise typer.Exit(1)

        target.parent.mkdir(parents=True, exist_ok=True)

        target.write_text(f'''"""
Reusable source: {name}

A plain function returning a configured source: import it in any pipeline.
"""

from typing import Any

from reflowfy import BaseSource


def {name}(**overrides: Any) -> BaseSource:
    """
    Reusable source configuration.

    Usage in a pipeline:
        from sources.{name} import {name}

        def define_source(self, runtime_params):
            return {name}(index="my-index")
    """
    # Example (import os, and elastic_source from reflowfy):
    #   return elastic_source(url=os.environ["ELASTICSEARCH_URL"], **overrides)
    raise NotImplementedError("Configure your source here")
''')
        console.print(f"✅ Created source: {target}", style="green")

    @new_app.command(name="destination")
    def destination_(
        name: str = typer.Argument(help="Name of the reusable destination (snake_case)"),
    ) -> None:
        """Create a new reusable destination configuration."""
        from rich.console import Console

        console = Console()

        check_name(name, "destination")
        target = _folder("destinations") / f"{name}.py"
        if target.exists():
            console.print(f"⚠️  File already exists: {target}", style="yellow")
            raise typer.Exit(1)

        target.parent.mkdir(parents=True, exist_ok=True)

        target.write_text(f'''"""
Reusable destination: {name}

A plain function returning a configured destination: import it in any pipeline.
To send each record to its own destination, use @destination(per_record=True).
"""

from typing import Any

from reflowfy import BaseDestination


def {name}(**overrides: Any) -> BaseDestination:
    """
    Reusable destination configuration.

    Usage in a pipeline:
        from destinations.{name} import {name}

        def define_destination(self, records, runtime_params):
            return {name}(topic="my-topic")
    """
    # Example (import os, and kafka_destination from reflowfy):
    #   return kafka_destination(bootstrap_servers=os.environ["KAFKA_SERVERS"], **overrides)
    raise NotImplementedError("Configure your destination here")
''')
        console.print(f"✅ Created destination: {target}", style="green")

    @new_app.command(name="transformation")
    def transformation_(
        name: str = typer.Argument(help="Name of the transformation (snake_case)"),
    ) -> None:
        """Create a new reusable transformation."""
        from rich.console import Console

        console = Console()

        check_name(name, "transformation")
        target = _folder("transformations") / f"{name}.py"
        if target.exists():
            console.print(f"⚠️  File already exists: {target}", style="yellow")
            raise typer.Exit(1)

        target.parent.mkdir(parents=True, exist_ok=True)

        target.write_text(f'''"""
Transformation: {name}

Registered when the module is imported. Use it in any pipeline:

    from transformations.{name} import {name}

    def define_transformations(self, records, runtime_params):
        return [{name}]
"""

from typing import Any, Dict

from reflowfy import Records, transformation


@transformation
def {name}(records: Records, runtime_params: Dict[str, Any]) -> Records:
    """
    Transform a batch of records.

    runtime_params is a flat dict of your pipeline's params and the execution-context
    keys; annotate it with your pipeline's params type to have it checked. For one
    record at a time, use @transformation(per_record=True) on a function of
    (record, runtime_params) that returns the record, a list of records, or None.
    """
    # Your transformation logic here
    return records
''')
        console.print(f"✅ Created transformation: {target}", style="green")
