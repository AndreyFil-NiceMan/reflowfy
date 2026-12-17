"""Pipelines for ``tests/e2e/test_review32_e.py``.

- ``e2e_r32e_mixed``: ``level: Literal["auto", 1, 2]`` (a mixed Literal, typed ``str``),
  default ``"auto"``; one job to the console. A test reads the value the run received
  from the execution's ``runtime_params``.
"""

from typing import Any, Iterator, Literal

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


class R32eMixedParams(RuntimeParams, total=False):
    level: Annotated[NotRequired[Literal["auto", 1, 2]], Param("A mixed choice", default="auto")]


class E2ER32eMixed(AbstractPipeline[R32eMixedParams]):
    name = "e2e_r32e_mixed"
    description = "A mixed Literal parameter (str and int choices)"

    def define_jobs(self, runtime_params: R32eMixedParams) -> Iterator[Any]:
        yield job([{"id": 1}])

    def define_transformations(
        self, records: Records, runtime_params: R32eMixedParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: Records, runtime_params: R32eMixedParams
    ) -> BaseDestination:
        return console_destination(max_records_display=1)
