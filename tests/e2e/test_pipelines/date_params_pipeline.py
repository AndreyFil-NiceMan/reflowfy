"""``e2e_date_params``: a day and a moment, echoed to the mock webhook as the hooks got them.
``e2e_zoned_params``: a moment in the pipeline's own zone; every hook reports what it got.
``e2e_written_params``: moments written the author's way, one of them put into a SQL query."""

from typing import Any, List

import httpx
from typing_extensions import Annotated, NotRequired, Required

from reflowfy import AbstractPipeline, ExecutionSummary, Param, RuntimeParams, sql_source
from tests.e2e.test_pipelines.destinations import e2e_http_runtime_params
from tests.e2e.test_pipelines.framework_gaps_pipelines import SQL_URL, gap_url
from tests.e2e.test_pipelines.sources import e2e_mock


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
