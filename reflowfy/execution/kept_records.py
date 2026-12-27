"""Records a per-record step failed on, set aside with ``on_error="keep"``.

The job sends its other records. A kept one is stored as the source gave it, so running it
again runs every step on it: for that the runner must know which fetched record each record
of a step came from. Per-record steps say so, and a batch step that hands on the objects it was
given as they were (a filter, a sort) can be followed. One that builds new records cannot, nor
one that changes them or ``runtime_params``: what one held may be in another, or in a total. A
record that fails after that fails the job, as with ``on_error="fail"``.
"""

import copy
import pickle
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple, cast

from reflowfy.core.exceptions import TransformationError
from reflowfy.core.record_steps import MAX_KEPT_PER_JOB
from reflowfy.core.start_buffer import current_buffer

TOO_MANY = f"; the job fails because more than {MAX_KEPT_PER_JOB} of its records failed"
UNTRACED = (
    "; on_error='keep' cannot keep it, because an earlier step that is not per record made new "
    "records, or changed them or runtime_params, so what this one is made of is not known. Put "
    "this step before it, or make it @transformation(per_record=True)"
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
    fetched_at: Optional[int] = None
    """Its place among the records the job fetched, when that is another one: the
    ``record_type`` check left some out. Only of a job transformed whole."""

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
        self, given: List[Any], returned: Sequence[Any], was_told: Any, told: Any
    ) -> None:
        """A batch step was ``given`` records and ``returned`` others, or the same objects.
        ``told``: those it was given and the run's params, after it; ``was_told``: before."""
        if self.origins is None:
            return
        known: Dict[int, int] = {
            id(record): origin for record, origin in zip(given, self.origins, strict=True)
        }
        followed = [known.get(id(record)) for record in returned]
        # Equal numbers or strings can be one object: whose it is cannot be told.
        if len(known) < len(given) or None in followed or not _unchanged(told, was_told):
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


def _unchanged(now: Any, was: Any) -> bool:
    try:
        return _same(now, was)
    except Exception:  # values that cannot be compared, or that hold themselves
        return False


def _same(now: Any, was: Any) -> bool:
    """Whether ``now`` is as its deep copy ``was``: also an object that has no ``==`` of its own."""
    if now is was:
        return True
    if type(now) is not type(was):
        return False
    if isinstance(now, dict):
        fields, others = cast(Dict[Any, Any], now), cast(Dict[Any, Any], was)
        return list(fields) == list(others) and all(_same(fields[k], others[k]) for k in fields)
    if isinstance(now, (list, tuple)):
        items, copies = cast(Sequence[Any], now), cast(Sequence[Any], was)
        return len(items) == len(copies) and all(map(_same, items, copies))
    kind, base = cast(Any, type(now)), cast(Any, object)
    if kind.__eq__ is base.__eq__ and hasattr(now, "__dict__"):
        return _same(vars(now), vars(was))
    try:
        if now == was:
            return True
    except Exception:  # an array, a table: it compares its items
        pass
    return pickle.dumps(now) == pickle.dumps(was)
