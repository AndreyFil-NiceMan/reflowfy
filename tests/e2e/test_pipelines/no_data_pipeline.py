"""A pipeline whose source has no data, for ``tests/e2e/test_no_data.py``.

``mode="no_jobs"`` plans no job at all (the source is empty, as an Elasticsearch count of
0 or an empty SQL table plans none): the manager completes the execution at once,
marked ``no_data``, without a dispatch loop. ``mode="no_records"`` plans two jobs whose
fetch returns nothing: they run, and the execution completes marked ``no_data`` too. ``mode="with_data"``: one of the two jobs fetches a record, so
the run is an ordinary success (``no_data`` false).
Writes to the console: nothing should ever be sent.
"""

from typing import Iterator, Literal

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    Records,
    RuntimeParams,
    Transformations,
    job,
)
from reflowfy.core.planning import PlannedJob
from tests.e2e.test_pipelines.destinations import e2e_console


class NoDataParams(RuntimeParams, total=False):
    mode: Annotated[
        NotRequired[Literal["no_jobs", "no_records", "with_data"]],
        Param("What is empty", default="no_jobs"),
    ]


class E2ENoDataPipeline(AbstractPipeline[NoDataParams]):
    name = "e2e_no_data"

    def define_jobs(self, runtime_params: NoDataParams) -> Iterator[PlannedJob]:
        mode = runtime_params.get("mode", "no_jobs")
        if mode == "no_records":
            yield job([], part=1)
            yield job([], part=2)
        elif mode == "with_data":
            yield job([], part=1)
            yield job([{"id": 1}], part=2)

    def define_transformations(
        self, records: Records, runtime_params: NoDataParams
    ) -> Transformations:
        return []

    def define_destination(self, records: Records, runtime_params: NoDataParams) -> BaseDestination:
        return e2e_console()
