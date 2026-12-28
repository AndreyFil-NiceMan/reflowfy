"""What a list of runs is asked for: the filters, the order and the counts beside it.

``GET /executions`` answers from Postgres and ``GET /analytics/executions`` from Postgres and
ClickHouse together, so both stores must read a request the same way: it is written down here
once, and each store turns it into its own statement.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable, Dict, Iterable, Literal, NamedTuple, Optional, Sequence, Tuple

#: What a list is sorted by. ``duration`` is from its start (its creation, when it has not started)
#: to its end (or to now), without the time it lay ended before a retry.
RunSort = Literal["created_at", "pipeline", "jobs", "records_out", "duration"]
SortOrder = Literal["desc", "asc"]
#: Runs picked by their jobs: with one or more failed, completed without any, or all but the
#: last (so also a run still planning, and one that failed before its plan was whole).
WITH_FAILED_JOBS = "failed"
WITHOUT_JOBS = "none"
WITH_JOBS = "some"
JOB_FILTERS = (WITH_FAILED_JOBS, WITHOUT_JOBS, WITH_JOBS)


@dataclass(frozen=True)
class RunFilters:
    """Each empty one lets every run pass; of several values one is enough."""

    pipelines: Tuple[str, ...] = ()
    states: Tuple[str, ...] = ()
    #: What started them (``ExecutionTrigger`` values).
    triggers: Tuple[str, ...] = ()
    #: :data:`JOB_FILTERS` values.
    jobs: Tuple[str, ...] = ()
    #: How the execution id begins, or the part of it the console shows, in any case.
    id_prefix: str = ""
    #: Still open, or ended at or after.
    active_since: Optional[datetime] = None


@dataclass(frozen=True)
class RunOrder:
    """The order of a list; runs with the same value go by id, in the same direction."""

    sort: RunSort = "created_at"
    descending: bool = True


class RunPosition(NamedTuple):
    """The last run of a page: its value in the list's order, and its id."""

    value: Any
    execution_id: str


class RunGroup(NamedTuple):
    """How many runs are alike in everything a list is filtered by."""

    pipeline: str
    state: str
    triggered_by: Optional[str]
    failed_jobs: bool
    no_jobs: bool
    runs: int


def count_runs(groups: Iterable[RunGroup], filters: RunFilters) -> Dict[str, Any]:
    """What ``GET /executions/counts`` answers. ``groups`` passed the filters on id and time.

    ``total`` is the length of the list. The other counts say how many runs each choice of a
    filter would show: they leave out that filter itself and keep the others.
    """
    total = 0
    counts: Dict[str, Dict[str, int]] = {
        "pipelines": {},
        "states": {},
        "triggers": {},
        "jobs": dict.fromkeys(JOB_FILTERS, 0),
    }
    chosen = {
        "pipelines": filters.pipelines,
        "states": filters.states,
        "triggers": filters.triggers,
        "jobs": filters.jobs,
    }
    values: Dict[str, Callable[[RunGroup], Sequence[Optional[str]]]] = {
        "pipelines": lambda g: [g.pipeline],
        "states": lambda g: [g.state],
        "triggers": lambda g: [g.triggered_by],
        "jobs": lambda g: [WITHOUT_JOBS if g.no_jobs else WITH_JOBS]
        + [WITH_FAILED_JOBS] * g.failed_jobs,
    }
    for group in groups:
        has = {name: read(group) for name, read in values.items()}
        refused = [n for n, wanted in chosen.items() if wanted and not set(wanted) & set(has[n])]
        if not refused:
            total += group.runs
        for name, found in counts.items():
            if refused in ([], [name]):
                for value in has[name]:
                    if value is not None:
                        found[value] = found.get(value, 0) + group.runs
    # A choice whose runs history held and Postgres took back adds up to nothing.
    shown = {
        name: {value: runs for value, runs in found.items() if runs > 0 or name == "jobs"}
        for name, found in counts.items()
    }
    return {"total": total, **shown}
