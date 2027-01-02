"""Several destinations for one job: ``fan_out``.

Return a list, or ``fan_out(...)`` to mark some optional, from ``define_destination``
and every record goes to each destination::

    def define_destination(self, records, runtime_params):
        archive = kafka_destination(bootstrap_servers=..., topic="orders-archive")
        audit = api_destination(url="https://audit.example.com/events", body=records)
        return fan_out(archive, audit, optional=[audit])

A ``@destination(per_record=True)`` may be one of them: each record goes where it
chooses, and to the others too. So a destination reused across pipelines stays as it
is, and the pipeline that needs more adds it beside it::

    def define_destination(self, records, runtime_params):
        return [by_region, pipeline_destination("enrich_orders")]

A record that one of them skips (``SkipRecord``, ``on_error="skip"``) is skipped by the
whole fan-out, with the reason ``"<its name>: <reason>"``: a skip drops the record. When
it has a ``concurrency``, the lowest one is the job's limit.

It is a :class:`~reflowfy.destinations.record.RecordDestination` that sends every
record to all of them, so everything a record destination does applies: each
destination is sent and retried on its own (one that fails does not re-send the
others), connections are shared, content dedup hashes each (record, destination) pair
— a record already written to one is still written to the other. A required
destination that fails fails the job; an ``optional`` one is logged and counted
(``destinations_failed_optional`` in the job's stats) and the job completes.

A ``@destination(per_record=True)`` function may return ``fan_out(...)`` (or a list) as well, for
a per-record multicast — of destinations, not of other ``@destination(per_record=True)``.
"""

from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Dict,
    Iterable,
    List,
    Optional,
    Sequence,
    Type,
    Union,
    cast,
)

from reflowfy.core.record_steps import Skipped
from reflowfy.destinations.base import BaseDestination
from reflowfy.destinations.record import (
    DestinationOrList,
    RecordDestination,
    RouteTargets,
    is_routable,
)

if TYPE_CHECKING:
    from reflowfy.core.push_pipeline import PushPipeline

FanOutItem = Union[DestinationOrList, Type[RecordDestination], Type["PushPipeline[Any]"]]
"""What ``fan_out`` takes: destinations, a list of them, a ``@destination(per_record=True)``
(bare or called), or a bare ``PushPipeline`` class."""


class FanOut(RecordDestination):
    """Every record to every one of ``destinations``; ``optional`` ones may fail.

    A :class:`RecordDestination` among them sends each record where it chooses.
    """

    name: ClassVar[str] = "fan_out"

    def __init__(
        self,
        destinations: Sequence[BaseDestination],
        optional: Iterable[BaseDestination] = (),
    ) -> None:
        if not destinations:
            raise ValueError("fan_out: give at least one destination")
        for destination in destinations:
            # An untyped caller can pass anything.
            if not (is_routable(destination) or _is_router(destination)):
                raise TypeError(
                    f"fan_out: {type(destination).__name__} is not a destination it can send "
                    "to; give destinations such as kafka_destination(...) or a "
                    "@destination(per_record=True), not another fan_out"
                )
        # Before super().__init__: it sizes the job's request budget from them.
        self._targets: List[BaseDestination] = list(destinations)
        self._routers = [cast(RecordDestination, d) for d in self._targets if _is_router(d)]
        super().__init__()
        target_ids = {id(d) for d in self._targets}
        self._optional = {id(d) for d in optional}
        if not self._optional <= target_ids:
            raise ValueError("fan_out: every optional= destination must also be passed to fan_out")

    def effective_concurrency(self) -> int:
        """The lowest of its ``@destination(per_record=True)``'s limits, if it has any."""
        if self._routers:
            return min(router.effective_concurrency() for router in self._routers)
        return super().effective_concurrency()

    def fixed_targets(self) -> Optional[List[tuple[BaseDestination, bool]]]:
        """(destination, optional) for each destination, in the order given; None when
        one of them chooses per record."""
        if self._routers:
            return None
        return [(d, id(d) in self._optional) for d in self._targets]

    def check_for_the_job(self) -> None:
        """Its destinations': each gets the whole job's records."""
        for target in self._targets:
            target.check_for_the_job()

    async def _targets_of(
        self,
        records: List[Any],
        runtime_params: Any,
        positions: Optional[Sequence[int]] = None,
        total: Optional[int] = None,
    ) -> List[Union[RouteTargets, Skipped]]:
        at = list(positions) if positions is not None else list(range(len(records)))
        of = total if total is not None else len(records)
        results: List[Union[RouteTargets, Skipped]] = [[] for _ in records]
        for item in self._targets:
            optional = id(item) in self._optional
            if not isinstance(item, RecordDestination):
                for targets in results:
                    if not isinstance(targets, Skipped):
                        targets.append((item, optional))
                continue
            # Only the records no earlier one skipped: a skip drops the record, so a
            # later destination's on_error must not fail the job over it.
            live = [i for i, targets in enumerate(results) if not isinstance(targets, Skipped)]
            # Its own function, timeout, concurrency and on_error; its failure names it.
            chosen = await item._targets_of(
                [records[i] for i in live],
                runtime_params,
                positions=[at[i] for i in live],
                total=of,
            )
            for index, theirs in zip(live, chosen):
                targets = cast(RouteTargets, results[index])  # live: not skipped
                if isinstance(theirs, Skipped):
                    results[index] = Skipped(f"{item.name}: {theirs.reason}")
                else:
                    # Optional in the fan-out makes all it chooses optional.
                    targets.extend((d, opt or optional) for d, opt in theirs)
        return results


def _is_router(destination: Any) -> bool:
    """A ``@destination(per_record=True)`` (not a fan-out) that may sit in a fan-out."""
    return isinstance(destination, RecordDestination) and not isinstance(destination, FanOut)


def fan_out(
    *destinations: FanOutItem,
    optional: Iterable[Union[BaseDestination, "type[RecordDestination]"]] = (),
) -> FanOut:
    """Send every record to each of ``destinations``.

    Args:
        *destinations: Destinations, or one list of them. A ``@destination(per_record=True)``
            sends each record where it chooses; given bare, it is built with no options.
        optional: Those of ``destinations`` whose failure is logged and counted
            (``destinations_failed_optional``) instead of failing the job. A bare
            ``@destination(per_record=True)`` here means the one built from it above.
    """
    flat: List[BaseDestination] = []
    built_from: Dict[int, BaseDestination] = {}  # id(bare class) -> what it was built into

    def add(item: Any) -> None:
        built = _built(item)
        if built is not item:
            built_from.setdefault(id(item), built)
        flat.append(built)

    for item in destinations:
        if isinstance(item, (list, tuple)):
            for each in cast(Sequence[Any], item):
                add(each)
        else:
            add(item)
    chosen = [built_from.get(id(d), cast(BaseDestination, d)) for d in optional]
    return FanOut(flat, chosen)


def as_destination(produced: Any) -> Any:
    """What ``define_destination`` returned, with a list or tuple made a :func:`fan_out`.

    A bare ``@destination(per_record=True)`` class (no options) is built here, and a bare
    :class:`~reflowfy.PushPipeline` class is ``pipeline_destination(cls.name)`` — on its
    own or in the list.
    """
    if isinstance(produced, (list, tuple)):
        built: Any = fan_out(*cast(Sequence[Any], produced))
    else:
        built = _built(produced)
    if isinstance(built, BaseDestination):
        built.check_for_the_job()
    return built


def _built(produced: Any) -> Any:
    """``produced``, or the destination a bare class stands for; anything else as it is."""
    if isinstance(produced, type):
        if issubclass(produced, RecordDestination):
            built: RecordDestination = produced()
            return built
        target = _push_pipeline_target(cast(type[Any], produced))
        if target is not None:
            return target
        raise TypeError(f"{produced!r} is a class, not a destination: call it with its arguments")
    return produced


def _push_pipeline_target(produced: type[Any]) -> Optional[BaseDestination]:
    """``pipeline_destination(cls.name)`` for a PushPipeline class; None for anything else."""
    from reflowfy.core.push_pipeline import PushPipeline
    from reflowfy.destinations.pipeline import pipeline_destination

    if not issubclass(produced, PushPipeline):
        return None
    target = cast(type[Any], produced)
    name: Any = getattr(target, "name", None)
    if not isinstance(name, str) or not name:
        raise TypeError(
            f"define_destination returned the PushPipeline {target.__name__}, which has "
            "no name: only a registered pipeline can be started"
        )
    return pipeline_destination(name)
