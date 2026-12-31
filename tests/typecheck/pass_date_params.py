"""A ``date`` parameter is a ``date`` in every hook, a ``datetime`` one a ``datetime``."""

from datetime import date, datetime, timedelta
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


class SinceParams(RuntimeParams, total=False):
    since: Required[datetime]
    until: datetime


class SincePipeline(AbstractPipeline[SinceParams]):
    name = "typecheck_pass_since"
    timezone = "UTC"

    def define_source(self, runtime_params: SinceParams) -> BaseSource:
        since: datetime = runtime_params["since"] - timedelta(days=1)
        open_for: timedelta = runtime_params.get("until", since) - since
        return StaticSource([{"since": f"{since:%d/%m/%Y}", "days": open_for.days}])

    def define_transformations(
        self, records: List[Any], runtime_params: SinceParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: List[Any], runtime_params: SinceParams
    ) -> BaseDestination:
        return ConsoleDestination()
