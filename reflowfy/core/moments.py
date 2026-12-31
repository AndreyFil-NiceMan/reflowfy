"""Dates and times in runtime params: ``day: date`` as an object in the hooks and as text
everywhere else, and a moment on a pipeline's own clock
(``Param(format="datetime", timezone=, text_format=)``)."""

import operator
import re
import sqlite3
from datetime import date, datetime
from typing import Any, Dict, List, Optional, cast
from zoneinfo import ZoneInfo

from reflowfy.core.literal import literal


class ParamDate(date):
    """The value of a ``day: date`` parameter, as the hooks get it. A ``date`` in every way;
    the class tells it from a date the author made, since only a parameter's is sent as text
    to databases and sources. What is computed from it (``day - timedelta(days=1)``) is one too.
    """

    # Without an own __dict__: to_json_safe would write that ({}), not the day.
    __slots__ = ()


# sqlite3 looks up how to bind a value by its exact type, so it refused this one.
sqlite3.register_adapter(ParamDate, ParamDate.isoformat)


#: Exact types that hold no date: skipped without a call, since every job's records pass here.
_NO_DATE = frozenset({str, int, float, bool, type(None)})


def as_text(value: Any) -> Any:
    """``value`` with each parameter's date in it, also inside dicts, lists and tuples, as the
    text a job message holds. The same object when it holds none."""
    if isinstance(value, ParamDate):
        return value.isoformat()
    if isinstance(value, dict):
        fields = cast(Dict[Any, Any], value)
        changed = {
            k: new
            for k, v in fields.items()
            if type(v) not in _NO_DATE and (new := as_text(v)) is not v
        }
        return {**fields, **changed} if changed else fields
    if type(value) in (list, tuple):
        items = cast(List[Any], value)
        written = [item if type(item) in _NO_DATE else as_text(item) for item in items]
        if all(map(operator.is_, written, items)):
            return items
        return type(items)(written)
    return value


def sent_params(params: Dict[str, Any]) -> Dict[str, Any]:
    """Params one pipeline gives another, with a date as text: they travel as JSON."""
    return {
        k: v.isoformat() if isinstance(v, date) and not isinstance(v, datetime) else v
        for k, v in params.items()
    }


def _object_params(pipeline: Any) -> List[Any]:
    """The parameters of ``pipeline`` that its hooks get as objects."""
    declare: Any = getattr(pipeline, "get_all_parameters", None)
    declared: Any = declare() if declare else ()
    return [param for param in declared if param.as_object]


def with_objects(pipeline: Any, params: Dict[str, Any]) -> Dict[str, Any]:
    """A job's params with the text of each declared date as the object its hooks get.

    Raises:
        ValueError: one is no date: the job was planned while the parameter was declared
            another way, or a hook wrote something else there.
    """
    read = dict(params)
    for param in _object_params(pipeline):
        if read.get(param.name) is not None:
            wrong = param.validate(read[param.name])
            if wrong:
                raise ValueError(wrong)
            read[param.name] = param.for_hooks(read[param.name])
    return read


def check_own_dates(pipeline: Any, params: Dict[str, Any]) -> None:
    """``ValueError`` when the pipeline's code put a wrong date object in a declared parameter
    (``job(rows, day=datetime.now())``): at planning, not in each of its jobs. Called for
    every job, so it looks at the declaration only when there is such an object."""
    if any(isinstance(v, date) and not isinstance(v, ParamDate) for v in params.values()):
        with_objects(pipeline, params)


def read_back(pipeline: Any, params: Dict[str, Any]) -> Dict[str, Any]:
    """What a frozen step wrote to the params, read from its fixture: :func:`with_objects`
    without the check, since the step may have written anything."""
    declared = {param.name: param for param in _object_params(pipeline)}
    return {k: declared[k].for_hooks(v) if k in declared else v for k, v in params.items()}


def without_objects(pipeline: Any, params: Dict[str, Any]) -> Dict[str, Any]:
    """The reverse of :func:`with_objects`, for params saved in a job's row. Only declared
    keys: a date under another one would not come back as a date.

    Raises:
        ValueError: a step put something else in a declared date (its text, a ``datetime``):
            it would not come back the same.
    """
    saved = dict(params)
    for param in _object_params(pipeline):
        value = saved.get(param.name)
        if value is None:
            continue
        if not isinstance(value, date) or isinstance(value, datetime):
            raise ValueError(f"'{param.name}' is declared a date and holds {type(value).__name__}")
        saved[param.name] = value.isoformat()
    return saved


def zone_named(name: Any) -> Optional[ZoneInfo]:
    """The time zone of that name; None for anything else. ``localtime`` is a file among the
    zones, and another zone on each machine."""
    if not isinstance(name, str) or name == "localtime":
        return None
    try:
        return ZoneInfo(name)
    except (KeyError, ValueError, OSError):  # unknown; no name at all; a folder of zones
        return None


#: A ``text_format=``'s codes, a wrong one too: "%%z" is a percent sign and a z.
_CODES = re.compile(r"%(.?)", re.DOTALL)
_KNOWN_CODES = frozenset("YmdHMSfz%")
#: A Z, or an offset: +02:00, -05:00, +0200, +02, and -0500 after a time or a space, since
#: "%d-%m-2026" ends in a year.
_FIXED_ZONE = re.compile(
    r"(Z|[+-][0-9]{2}:[0-9]{2}|\+[0-9]{1,2}([0-9]{2})?|((?<=%[HMSf])|(?<=[0-9 ]))-[0-9]{4})$"
)


def text_format_problem(text_format: Any, zone: ZoneInfo) -> Optional[str]:
    """What is wrong with a ``text_format=``, or None."""
    codes: List[str] = _CODES.findall(text_format) if isinstance(text_format, str) else []
    if not set(codes) - {"%"} or not _KNOWN_CODES.issuperset(codes):
        return (
            "text_format= is written with %Y %m %d %H %M %S %f %z, as "
            f'"%Y-%m-%d %H:%M:%S", got {text_format!r}'
        )
    fixed = _FIXED_ZONE.search(text_format)
    if fixed is None or (zone.key == "UTC" and set(fixed[0]) <= set("Z+0:")):
        return None
    return (
        f"text_format= ends in a fixed {fixed[0]!r}, which is wrong for {zone.key}; "
        'write %z, or timezone="UTC" for a Z'
    )


class WrittenMoment(str):
    """A moment written in its parameter's ``text_format=``, from the conversion until the
    run's check is over. Only this mark tells it from the same text sent by a caller, whose
    zone nobody knows."""

    sent: str


def plain_moments(params: Dict[str, Any]) -> Dict[str, Any]:
    """Checked params as the hooks get them. A hook may hand a value to another pipeline,
    which must check it as anybody's text: so no mark stays on it."""
    return {k: literal(str(v)) if isinstance(v, WrittenMoment) else v for k, v in params.items()}


def sent_moments(params: Dict[str, Any]) -> Dict[str, Any]:
    """Params as a caller would send them, to be checked and converted again."""
    return {k: v.sent if isinstance(v, WrittenMoment) else v for k, v in params.items()}


def moment_in(zone: ZoneInfo, moment: str, text_format: Optional[str]) -> Optional[str]:
    """A moment, as its format takes it, on that zone's clock. None when it cannot be written:
    past year 1 or 9999 there, or from before the zone had an offset in whole minutes."""
    sent_zone = "Z" if moment.endswith("Z") else moment[-6:]
    seconds, fraction = moment[:19], moment[19 : -len(sent_zone)]
    sent = datetime.fromisoformat(seconds + sent_zone.replace("Z", "+00:00"))
    try:
        there = sent.astimezone(zone).isoformat()
    except OverflowError:
        return None
    offset = there[19:]
    shows_offset = text_format is None or "z" in _CODES.findall(text_format)
    if shows_offset and len(offset) > len("+02:00"):
        return None
    if text_format is None:
        return there[:19] + fraction + ("Z" if zone.key == "UTC" else offset)
    # By hand: strftime writes the year 1 as "1" on some systems.
    written = {"Y": there[:4], "m": there[5:7], "d": there[8:10]}
    written.update({"H": there[11:13], "M": there[14:16], "S": there[17:19]})
    written.update({"f": f"{fraction[1:7]:0<6}", "z": offset.replace(":", ""), "%": "%"})
    text = WrittenMoment(_CODES.sub(lambda code: written[code[1]], text_format))
    text.sent = moment
    return text
