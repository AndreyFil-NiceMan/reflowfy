"""A ``date`` parameter used as text is caught."""

from datetime import date

from typing_extensions import Required

from reflowfy import Records, RuntimeParams, transformation


class DayParams(RuntimeParams, total=False):
    day: Required[date]


@transformation("typecheck_fail_day")
def shout(records: Records, runtime_params: DayParams) -> Records:
    text: str = runtime_params["day"]  # expect: reportAssignmentType
    return [{**record, "day": text} for record in records]
