"""A moment on a pipeline's own clock: ``Param(format="datetime", timezone=, text_format=)``."""

import re
from datetime import datetime
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

from reflowfy.core.literal import literal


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
