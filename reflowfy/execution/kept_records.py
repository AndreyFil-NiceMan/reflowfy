"""Records a per-record step failed on, set aside with ``on_error="keep"``.

The job sends its other records. A kept one is stored as the source gave it, so running it
again runs every step on it: for that the runner must know which fetched record each record
of a step came from. Per-record steps say so, and a batch step that hands on the objects it was
given (a filter, a sort) can be followed. One that builds new records, or adds one up into
another, cannot: a step after it fails the job, as with ``on_error="fail"``.
"""

import copy
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from reflowfy.core.exceptions import TransformationError
from reflowfy.core.record_steps import MAX_KEPT_PER_JOB
from reflowfy.core.start_buffer import current_buffer

TOO_MANY = f"; the job fails because more than {MAX_KEPT_PER_JOB} of its records failed"
UNTRACED = (
    "; on_error='keep' cannot keep it, because an earlier step that is not per record made new "
    "records, or changed some and left out others: which one was fetched is not known"
)
LATE = (
    "; on_error='keep' cannot keep it, because define_transformations did not list the step "
    "before the first one ran"
)


@dataclass(frozen=True)
class KeptRecord:
    """One record kept back from a job."""

    position: int
    """Its place among the records the job transformed, from 0."""
    record: Any
    """As the source gave it."""
    error: TransformationError
    """What the job would have failed with; its ``culprit_key`` names the record."""

    def refused(self, why: str) -> TransformationError:
        """The error the job fails with after all, as this record cannot be kept."""
        self.error.args = (f"{self.error}; on_error='keep' cannot keep it: {why}",)
        return self.error


class Lineage:
    """Which fetched record each record of the running chain came from."""

    def __init__(self, fetched: List[Any]):
        # A step may change its records in place.
        self._fetched = copy.deepcopy(fetched)
        self.origins: Optional[List[int]] = list(range(len(fetched)))
        # What the job's earlier slices asked for is not this chain's to take back.
        starts = current_buffer()
        self._asked = len(starts.requests) if starts is not None else 0

    def fetched(self, index: int) -> Any:
        """The one that the step's record ``index`` came from (None: not known)."""
        return None if self.origins is None else self._fetched[self.origins[index]]

    def through_record_step(self, sources: Sequence[int]) -> None:
        """A per-record step gave records that came from ``sources`` of its input."""
        if self.origins is not None:
            self.origins = [self.origins[source] for source in sources]

    def through_batch_step(
        self, given: List[Any], before: List[Any], returned: Sequence[Any]
    ) -> None:
        """A batch step was ``given`` records, as ``before`` has them, and ``returned`` others,
        or the same objects."""
        if self.origins is None:
            return
        known: Dict[int, int] = {
            id(record): origin for record, origin in zip(given, self.origins, strict=True)
        }
        followed = [known.get(id(record)) for record in returned]
        # Equal numbers or strings can be one object: whose it is cannot be told.
        if len(known) < len(given) or None in followed or _merged(given, before, returned):
            self.origins = None
        else:
            self.origins = [origin for origin in followed if origin is not None]

    def keep_back(
        self, records: List[Any], failures: Dict[int, TransformationError]
    ) -> Tuple[List[Any], List[KeptRecord]]:
        """Take the fetched records in ``failures`` (by position) out of the chain, with all
        that came of them and the runs they asked to start: both come back when they run again.
        """
        assert self.origins is not None
        failed: Set[int] = set(failures)
        kept = [
            KeptRecord(position, self._fetched[position], error)
            for position, error in failures.items()
        ]
        left = [at for at, origin in enumerate(self.origins) if origin not in failed]
        self.origins = [self.origins[at] for at in left]
        starts = current_buffer()
        if starts is not None:
            starts.drop_records(failed, self._asked)
        return [records[at] for at in left], kept


def _merged(given: List[Any], before: List[Any], returned: Sequence[Any]) -> bool:
    """Whether the step may have added records it left out up into those it returned."""
    still = {id(record) for record in returned}
    if all(id(record) in still for record in given):
        return False
    try:
        return any(
            record != was for record, was in zip(given, before, strict=True) if id(record) in still
        )
    except Exception:  # values that cannot be compared
        return True
