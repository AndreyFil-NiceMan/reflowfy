"""A ``date`` or ``datetime`` parameter used as text is caught."""

from datetime import date, datetime

from typing_extensions import Required

from reflowfy import Records, RuntimeParams, transformation


class DayParams(RuntimeParams, total=False):
    day: Required[date]
    since: Required[datetime]


@transformation("typecheck_fail_day")
def shout(records: Records, runtime_params: DayParams) -> Records:
    text: str = runtime_params["day"]  # expect: reportAssignmentType
    since: str = runtime_params["since"]  # expect: reportAssignmentType
    return [{**record, "day": text, "since": since} for record in records]
