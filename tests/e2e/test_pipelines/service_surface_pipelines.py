"""Pipelines for tests/e2e/test_service_surface.py.

``e2e_surface_list_default``: a list parameter with a default (``tags``, ``["a"]``),
carried in the API run route's request body; one job to the console.
"""

from typing import Any, Iterator, List

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    Records,
    RuntimeParams,
    Transformations,
    console_destination,
    job,
)


class SurfaceListDefaultParams(RuntimeParams, total=False):
    tags: Annotated[NotRequired[List[str]], Param("Tags", default=["a"])]


class E2ESurfaceListDefault(AbstractPipeline[SurfaceListDefaultParams]):
    name = "e2e_surface_list_default"
    description = "A list parameter with a default, in the run route's body"

    def define_jobs(self, runtime_params: SurfaceListDefaultParams) -> Iterator[Any]:
        yield job([{"id": 1}])

    def define_transformations(
        self, records: Records, runtime_params: SurfaceListDefaultParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: Records, runtime_params: SurfaceListDefaultParams
    ) -> BaseDestination:
        return console_destination(max_records_display=1)
