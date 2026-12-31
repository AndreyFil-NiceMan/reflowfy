"""``e2e_date_params``: a day and a moment, echoed to the mock webhook as the hooks got them.
``e2e_zoned_params``: a moment in the pipeline's own zone; every hook reports what it got.
``e2e_written_params``: moments written the author's way, one of them put into a SQL query.
``e2e_date_objects``: a day as a ``date`` in every hook and as text in the SQL query.
``e2e_parked_date``: a job its record rate limit parks, with a day in its params; it starts
``e2e_date_objects`` for that day as it ends."""

import os
from datetime import date, timedelta
from typing import Any, Dict, List, Optional

import httpx
from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseSource,
    ExecutionSummary,
    Param,
    RuntimeParams,
    api_destination,
    run_pipeline,
    sql_source,
    transformation,
)
from reflowfy.core.planning import PlannedJob
from tests.e2e.test_pipelines.destinations import e2e_http_runtime_params
from tests.e2e.test_pipelines.framework_gaps_pipelines import SQL_URL, gap_url
from tests.e2e.test_pipelines.sources import e2e_mock

MOCK_HTTP_URL = os.getenv("MOCK_HTTP_URL", "http://localhost:8091/webhook")


class DateParams(RuntimeParams, total=False):
    from_day: Required[Annotated[str, Param("First day to send", format="date")]]
    since: Annotated[NotRequired[str], Param("Updated from here", format="datetime")]


class E2EDateParams(AbstractPipeline[DateParams]):
    name = "e2e_date_params"

    def define_source(self, runtime_params: DateParams) -> Any:
        return e2e_mock(count=1, batch_size=1)

    def define_transformations(self, records: List[Any], runtime_params: DateParams) -> List[Any]:
        return []

    def define_destination(self, records: List[Any], runtime_params: DateParams) -> Any:
        return e2e_http_runtime_params(body={"records": records, "runtime_params": runtime_params})


class ZonedParams(RuntimeParams, total=False):
    since: Required[
        Annotated[str, Param("Updated from", format="datetime", timezone="Asia/Jerusalem")]
    ]
    at_source: Annotated[str, Param(internal=True)]


class E2EZonedParams(AbstractPipeline[ZonedParams]):
    name = "e2e_zoned_params"

    def define_source(self, runtime_params: ZonedParams) -> Any:
        runtime_params["at_source"] = runtime_params["since"]
        return e2e_mock(count=1, batch_size=1)

    def define_transformations(self, records: List[Any], runtime_params: ZonedParams) -> List[Any]:
        return []

    def define_destination(self, records: List[Any], runtime_params: ZonedParams) -> Any:
        return e2e_http_runtime_params(body={"records": records, "runtime_params": runtime_params})

    def on_execution_complete(self, summary: ExecutionSummary, runtime_params: ZonedParams) -> None:
        url = gap_url(summary.execution_id, "zoned")
        httpx.post(url, json={"since": runtime_params["since"]}, timeout=10).raise_for_status()


class WrittenParams(RuntimeParams, total=False):
    since: Required[
        Annotated[
            str,
            Param(
                "Updated from",
                format="datetime",
                timezone="Asia/Jerusalem",
                text_format="%Y-%m-%d %H:%M:%S",
            ),
        ]
    ]
    until: Annotated[
        NotRequired[str],
        Param(
            "Up to", format="datetime", timezone="Asia/Jerusalem", text_format="%d/%m/%Y %H:%M%z"
        ),
    ]


class E2EWrittenParams(AbstractPipeline[WrittenParams]):
    name = "e2e_written_params"

    def define_source(self, runtime_params: WrittenParams) -> Any:
        # PostgreSQL reads it as its own local time: no conversion in the query.
        query = "SELECT 1 AS id, to_char({{ since }}::timestamp, 'HH24:MI') AS clock"
        return sql_source(connection_url=SQL_URL, query=query)

    def define_transformations(
        self, records: List[Any], runtime_params: WrittenParams
    ) -> List[Any]:
        return []

    def define_destination(self, records: List[Any], runtime_params: WrittenParams) -> Any:
        body = {"records": records, "rows": records, "runtime_params": runtime_params}
        return e2e_http_runtime_params(body=body)

    def on_execution_complete(
        self, summary: ExecutionSummary, runtime_params: WrittenParams
    ) -> None:
        url = gap_url(summary.execution_id, "zoned")
        httpx.post(url, json={"since": runtime_params["since"]}, timeout=10).raise_for_status()


class DayObjectParams(RuntimeParams, total=False):
    day: Required[date]
    at_source: Annotated[str, Param(internal=True)]


@transformation("e2e_day_before", per_record=True)
def day_before(record: Any, runtime_params: DayObjectParams) -> Any:
    before = runtime_params["day"] - timedelta(days=1)
    return {**record, "before": f"{before:%d/%m/%Y}"}


class E2EDateObjects(AbstractPipeline[DayObjectParams]):
    name = "e2e_date_objects"

    def define_source(self, runtime_params: DayObjectParams) -> Any:
        runtime_params["at_source"] = f"{runtime_params['day']:%A}"
        query = """
            SELECT id FROM (VALUES (1, DATE '2026-12-26'), (2, DATE '2026-12-27')) AS orders (id, day)
            WHERE day >= {{ day }} AND day >= CAST(:same AS date)
        """
        same = runtime_params["day"]
        return sql_source(SQL_URL, query, params={"same": same}, id_column="id")

    def define_transformations(
        self, records: List[Any], runtime_params: DayObjectParams
    ) -> List[Any]:
        return [day_before]

    def define_destination(self, records: List[Any], runtime_params: DayObjectParams) -> Any:
        params = {**runtime_params, "week": runtime_params["day"].isocalendar().week}
        params["day"] = str(runtime_params["day"])
        return e2e_http_runtime_params(
            body={"records": records, "rows": records, "runtime_params": params}
        )

    def on_execution_complete(
        self, summary: ExecutionSummary, runtime_params: DayObjectParams
    ) -> None:
        url = gap_url(summary.execution_id, "zoned")
        after = runtime_params["day"] + timedelta(days=1)
        httpx.post(url, json={"after": str(after)}, timeout=10).raise_for_status()


class ParkedDateParams(RuntimeParams, total=False):
    day: Required[date]
    until: date  # never sent: a parked job without it
    run: Required[str]
    how: Required[Annotated[str, Param("What the pipeline does with the day")]]


class FifteenRecords(BaseSource):
    """An own source with a date in a list of its config; ``how="fetch"`` writes the day as text."""

    def __init__(self, days: List[Any], how: str) -> None:
        super().__init__({"days": days, "how": how})

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> List[Any]:
        assert self.config["days"] == [str(runtime_params["day"])] or self.config["how"] == "job"
        if self.config["how"] == "fetch":
            runtime_params["day"] = str(runtime_params["day"])
        return [{"id": number} for number in range(1, 16)]

    def health_check(self) -> bool:
        return True


@transformation("e2e_batch_with_a_day")
def batch_with_a_day(records: List[Any], runtime_params: Any) -> List[Any]:
    """For all records at once: a job that can be parked is parked transformed."""
    day, how = runtime_params["day"], runtime_params["how"]
    if how == "whole":
        runtime_params["day"] = day - timedelta(days=1)
    elif how == "text":
        runtime_params["day"] = str(day)
    elif how == "key":
        runtime_params["seen"] = day
    return records


@transformation("e2e_each_day_before", per_record=True)
def each_day_before(record: Any, runtime_params: ParkedDateParams) -> Any:
    return {**record, "before": str(runtime_params["day"] - timedelta(days=1))}


@transformation("e2e_each_id", per_record=True)
def each_id(record: Any, runtime_params: ParkedDateParams) -> Any:
    return {"id": record["id"]}


class E2EParkedDate(AbstractPipeline[ParkedDateParams]):
    name = "e2e_parked_date"
    record_rate_limit = 60

    def define_jobs(self, runtime_params: ParkedDateParams) -> Any:
        how = runtime_params["how"]
        own: Dict[str, Any] = {"job": date(2026, 1, 1), "job_text": "27/12/2026"}
        source = FifteenRecords([runtime_params["day"]], how)
        yield PlannedJob(source, {"day": own[how]} if how in own else {})

    def define_transformations(
        self, records: List[Any], runtime_params: ParkedDateParams
    ) -> List[Any]:
        steps = {"slices": each_day_before, "job": each_day_before, "fetch": each_id}
        return [steps.get(runtime_params["how"], batch_with_a_day)]

    def define_destination(self, records: List[Any], runtime_params: ParkedDateParams) -> Any:
        base, run = MOCK_HTTP_URL.removesuffix("/webhook"), runtime_params["run"]
        return api_destination(
            url=f"{base}/items/{run}-{runtime_params['day']}/{{id}}",
            method="PUT",
            auth_type="bearer",
            auth_token="test-webhook-token",
            per_record=True,
        )

    def on_execution_complete(
        self, summary: ExecutionSummary, runtime_params: ParkedDateParams
    ) -> None:
        run_pipeline(E2EDateObjects.name, {"day": runtime_params["day"]})
