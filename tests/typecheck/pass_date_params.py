"""A ``date`` parameter is a ``date`` in every hook."""

from datetime import date, timedelta
from typing import Any, List

from typing_extensions import Required

from reflowfy import AbstractPipeline, BaseDestination, BaseSource, RuntimeParams, Transformations
from reflowfy.destinations.console import ConsoleDestination
from reflowfy.sources.static import StaticSource


class DayParams(RuntimeParams, total=False):
    day: Required[date]


class DayPipeline(AbstractPipeline[DayParams]):
    name = "typecheck_pass_day"

    def define_source(self, runtime_params: DayParams) -> BaseSource:
        before: date = runtime_params["day"] - timedelta(days=1)
        return StaticSource([{"day": f"{before:%d/%m/%Y}"}])

    def define_transformations(
        self, records: List[Any], runtime_params: DayParams
    ) -> Transformations:
        return []

    def define_destination(self, records: List[Any], runtime_params: DayParams) -> BaseDestination:
        return ConsoleDestination()
