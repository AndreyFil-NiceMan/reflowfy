"""``e2e_date_params``: a day and a moment, echoed to the mock webhook as the hooks got them.
``e2e_zoned_params``: a moment in the pipeline's own zone; every hook reports what it got.
``e2e_written_params``: moments written the author's way, one of them put into a SQL query.
``e2e_date_objects``: a day as a ``date`` in every hook and as text in the SQL query.
``e2e_moment_objects``: a moment as a ``datetime`` in every hook and as text in the SQL query.
``e2e_moment_windows``: a job for each hour between two moments, or one job with a wrong date.
``e2e_parked_date``: a job its record rate limit parks, with a day in its params; it starts
``e2e_date_objects`` for that day as it ends."""

import os
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, cast

import httpx
from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseSource,
    ExecutionSummary,
    Param,
    RuntimeParams,
    api_destination,
    job,
    run_pipeline,
    sql_source,
    start_pipeline,
    transformation,
)
from reflowfy.core.planning import PlannedJob
from tests.e2e.test_pipelines.destinations import e2e_http_runtime_params
from tests.e2e.test_pipelines.framework_gaps_pipelines import SQL_URL, gap_url
from tests.e2e.test_pipelines.sources import e2e_mock
from tests.e2e.test_pipelines.each_record import each_record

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


class MomentObjectParams(RuntimeParams, total=False):
    since: Required[datetime]
    at_source: Annotated[str, Param(internal=True)]


@transformation("e2e_hour_after", per_record=True)
def hour_after(record: Any, runtime_params: MomentObjectParams) -> Any:
    return {**record, "after": f"{runtime_params['since'] + timedelta(hours=1):%d/%m/%Y %H:%M%z}"}


class E2EMomentObjects(AbstractPipeline[MomentObjectParams]):
    name = "e2e_moment_objects"  # names no timezone: Israel time

    def define_source(self, runtime_params: MomentObjectParams) -> Any:
        runtime_params["at_source"] = f"{runtime_params['since']:%A %H:%M}"
        # The two moments around it, in a column without a zone (the local clock) and one with.
        query = """
            SELECT id FROM (VALUES
                (1, TIMESTAMP '2026-12-27 17:29', TIMESTAMPTZ '2026-12-27 15:29Z'),
                (2, TIMESTAMP '2026-12-27 17:31', TIMESTAMPTZ '2026-12-27 15:31Z')
            ) AS orders (id, on_the_clock, in_real_time)
            WHERE on_the_clock >= {{ since }} AND in_real_time >= :same
        """
        same = runtime_params["since"]
        return sql_source(SQL_URL, query, params={"same": same}, id_column="id")

    def define_transformations(
        self, records: List[Any], runtime_params: MomentObjectParams
    ) -> List[Any]:
        return [hour_after]

    def define_destination(self, records: List[Any], runtime_params: MomentObjectParams) -> Any:
        since = runtime_params["since"]
        params = {**runtime_params, "since": str(since), "zone": str(since.tzinfo)}
        return e2e_http_runtime_params(
            body={"records": records, "rows": records, "runtime_params": params}
        )

    def on_execution_complete(
        self, summary: ExecutionSummary, runtime_params: MomentObjectParams
    ) -> None:
        url = gap_url(summary.execution_id, "zoned")
        before = runtime_params["since"] - timedelta(hours=1)
        httpx.post(url, json={"before": str(before)}, timeout=10).raise_for_status()


class WindowParams(RuntimeParams, total=False):
    since: Required[datetime]
    until: Required[datetime]
    day: date
    wrong: str


@transformation("e2e_windows_hour")
def windows_hour(records: List[Any], runtime_params: WindowParams) -> List[Any]:
    since, until = runtime_params["since"], runtime_params["until"]
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    right = {
        "an hour long": until - since == timedelta(hours=1) and timedelta(hours=1) + since == until,
        "in order": since < until and until > since and since <= since and until >= until,
        "one moment": since == since.astimezone(timezone.utc) and len({since, until}) == 2,
        "counted from another": epoch + (since - epoch) == since and since - epoch > epoch - since,
    }
    assert all(right.values()), right
    # Python's own datetime, in UTC.
    runtime_params["until"] = epoch + (until - epoch) - timedelta(seconds=1)
    return [{"id": f"{since:%H%M}-{since:%z}"[:-2].replace("+", "")}]


class E2EMomentWindows(AbstractPipeline[WindowParams]):
    name = "e2e_moment_windows"

    def define_jobs(self, runtime_params: WindowParams) -> Any:
        start, end = runtime_params["since"], runtime_params["until"]
        mistakes: Dict[str, Dict[str, Any]] = {
            "no zone": {"since": start.replace(tzinfo=None)},
            "a day": {"since": start.date()},
            "a moment": {"day": start},
            "too old": {"since": datetime(1900, 1, 1, tzinfo=timezone.utc)},
            "before year 1": {"since": datetime(1, 1, 1, tzinfo=timezone(timedelta(hours=14)))},
        }
        wrong = runtime_params.get("wrong")
        if wrong == "a number":
            start += cast(Any, 1)
        elif wrong:
            yield job([{}], **mistakes[wrong])
            return
        while start < end:
            yield job([{}], since=start, until=start + timedelta(hours=1))
            start += timedelta(hours=1)

    def define_transformations(self, records: List[Any], runtime_params: WindowParams) -> List[Any]:
        return [windows_hour]

    def define_destination(self, records: List[Any], runtime_params: WindowParams) -> Any:
        run: Any = runtime_params
        return each_record(
            api_destination(
                url=f"{MOCK_HTTP_URL.removesuffix('/webhook')}/items/{run['execution_id']}/{{id}}",
                method="PUT",
                auth_type="bearer",
                auth_token="test-webhook-token",
            )
        )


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
        if runtime_params["how"] == "start":
            no_zone = datetime(2026, 12, 27, 17, 30)
            return start_pipeline(E2EMomentObjects.name, params={"since": no_zone})
        base, run = MOCK_HTTP_URL.removesuffix("/webhook"), runtime_params["run"]
        return each_record(
            api_destination(
                url=f"{base}/items/{run}-{runtime_params['day']}/{{id}}",
                method="PUT",
                auth_type="bearer",
                auth_token="test-webhook-token",
            )
        )

    def on_execution_complete(
        self, summary: ExecutionSummary, runtime_params: ParkedDateParams
    ) -> None:
        run_pipeline(E2EDateObjects.name, {"day": runtime_params["day"]})
