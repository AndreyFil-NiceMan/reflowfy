"""The filters of a list of runs, and of a run's jobs, as the query of every route that lists or
counts them."""

from datetime import datetime
from typing import List, Optional, Sequence, Tuple

from fastapi import HTTPException, Query

from reflowfy.analytics.queries import QueryError, asked
from reflowfy.contracts.run_list import JOB_FILTERS, RunFilters
from reflowfy.reflow_manager.job_history import naive_utc
from reflowfy.reflow_manager.job_list import JobFilters
from reflowfy.reflow_manager.route_errors import refused
from reflowfy.store.states import ExecutionState, ExecutionTrigger, JobState


def listed(name: str, value: Optional[str], allowed: Sequence[str]) -> Tuple[str, ...]:
    """A comma-separated filter's values; a 422 naming the first one not in ``allowed``, for
    an empty answer would read as "nothing happened".

    "" and "," alike mean no filter: an empty list would filter everything out.
    """
    values = [v.strip() for v in (value or "").split(",") if v.strip()]
    unknown = sorted(set(values) - set(allowed))
    if unknown:
        choices = ", ".join(sorted(allowed))
        raise HTTPException(
            422, f"Unknown {name} '{unknown[0]}': {name} is one or more of {choices}"
        )
    return tuple(values)


def _moment(value: datetime) -> datetime:
    try:
        return naive_utc(asked(value))
    except QueryError as error:
        raise refused(422, error) from None


def run_filters(
    pipeline: Optional[List[str]] = Query(None, description="One pipeline; repeat it for more"),
    state: Optional[str] = Query(None, description="One state, or several comma-separated"),
    triggered_by: Optional[str] = Query(
        None, description="What started it (api, schedule, dlq, …), one or several comma-separated"
    ),
    jobs: Optional[str] = Query(
        None,
        description="failed (one or more failed jobs), none (completed without jobs), "
        "some (every run but those), one or several comma-separated",
    ),
    id_prefix: Optional[str] = Query(
        None, alias="id", max_length=255, description="How the execution id begins"
    ),
    active_since: Optional[datetime] = Query(
        None, description="Still open, or ended at or after (UTC)"
    ),
) -> RunFilters:
    return RunFilters(
        pipelines=tuple(name for name in pipeline or () if name),
        states=listed("state", state, ExecutionState.ALL),
        triggers=listed("triggered_by", triggered_by, ExecutionTrigger.ALL),
        jobs=listed("jobs", jobs, JOB_FILTERS),
        id_prefix=id_prefix or "",
        active_since=None if active_since is None else _moment(active_since),
    )


def job_filters(
    state: Optional[str] = Query(None, description="One state, or several comma-separated"),
    error_type: Optional[List[str]] = Query(
        None,
        description="One error type; repeat it for more. Empty: the failed jobs without one",
    ),
    job: Optional[str] = Query(
        None, max_length=255, description="How the job id begins, or its batch number"
    ),
) -> JobFilters:
    return JobFilters(
        states=listed("job state", state, JobState.ALL),
        error_types=tuple(error_type or ()),
        job=(job or "").strip(),
    )
