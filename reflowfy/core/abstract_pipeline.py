"""Abstract base class for configurable pipelines.

This module provides the AbstractPipeline base class that allows users to create
pipelines with dynamic source/destination selection and conditional transformations
based on runtime parameters.

Example:
    >>> class MyPipeline(AbstractPipeline):
    ...     name = "my_pipeline"
    ...     rate_limit = 20
    ...
    ...     def define_parameters(self):
    ...         return [
    ...             PipelineParameter(name="env", required=True, choices=["dev", "prod"]),
    ...         ]
    ...
    ...     def define_source(self, params):
    ...         if params.get("env") == "prod":
    ...             return elastic_source(...)
    ...         return mock_source(...)
    ...
    ...     def define_destination(self, records, params):
    ...         return console_destination()
    ...
    ...     def define_transformations(self, records, params):
    ...         return [MyTransformation()]
"""

import json
import copy
import inspect
import logging
import re
import threading
import typing
import types
import unicodedata
from abc import ABCMeta, abstractmethod
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    Awaitable,
    Callable,
    Dict,
    Generic,
    Iterable,
    List,
    Literal,
    Mapping,
    Optional,
    Set,
    Tuple,
    Union,
    cast,
    get_args,
    get_origin,
    get_type_hints,
)

import typing_extensions
from datetime import date, datetime
from zoneinfo import ZoneInfo

from croniter import croniter

from reflowfy.core.async_utils import call_hook_sync
from reflowfy.core.authoring_checks import (
    check_signatures,
    missing_hooks_error,
    refuse_unplannable,
    takes,
)
from reflowfy.core.exceptions import pipeline_step
from reflowfy.core.execution_summary import ExecutionSummary
from reflowfy.core.job_retry import JobRetryConfig
from reflowfy.core.planning import PlannedJob, ResolvedPlan
from reflowfy.core.literal import literal_params
from reflowfy.core.moments import (
    DEFAULT_TIMEZONE,
    ParamDate,
    WrittenMoment,
    can_be_in,
    moment_in,
    param_moment,
    plain_moments,
    text_format_problem,
    zone_named,
)
from reflowfy.core.query_loader import QueryLoaderMixin
from reflowfy.core.record_steps import StepMode
from reflowfy.core.runtime_params import FRAMEWORK_KEYS, P, Param, RuntimeParams
from reflowfy.core.registry import pipeline_registry
from reflowfy.core.run_reason import RUN_REASON_PARAM
from reflowfy.core.secrets import REDACTED, is_sensitive_key, redact_config
from reflowfy.core.serialization import to_json_safe

#: mypy takes this name for True (its documented switch); everything else sees False.
MYPY = False

if TYPE_CHECKING:
    from reflowfy.destinations.base import Destinations
    from reflowfy.sources.base import BaseSource
    from reflowfy.transformations.base import BaseTransformation, Transformations

logger = logging.getLogger(__name__)


@dataclass
class ScheduledRun:
    """One named cron trigger for a pipeline, with its own runtime params.

    The cron is on the clock of the pipeline's ``timezone``, Israel time when it names none:
    ``0 9 * * *`` is 09:00 there all year. A date in ``params`` is written as text.

    Example:
        >>> schedules = [
        ...     ScheduledRun(name="morning", cron="0 9 * * *", params={"mode": "fast"}),
        ...     ScheduledRun(name="evening", cron="0 17 * * *", params={"mode": "full"}),
        ... ]
    """

    name: str
    cron: str
    params: Dict[str, Any] = field(default_factory=lambda: cast(Dict[str, Any], {}))


SYNC_ONLY_HOOKS: Tuple[str, ...] = (
    "define_source",
    "define_jobs",
    "define_parameters",
    "define_rate_limit",
    "define_record_rate_limit",
    "on_execution_complete",
    "on_execution_failed",
    "on_execution_cancelled",
)
"""Pipeline hooks that may not be ``async def`` (checked at class definition)."""

ASYNC_CAPABLE_HOOKS: Tuple[str, ...] = (
    "define_transformations",
    "define_destination",
    "should_apply_transformation",
    "on_record_sent",
)
"""Pipeline hooks that may be ``async def``: the job runner awaits them."""


#: What ``pipeline_schedules.schedule_name`` holds.
SCHEDULE_NAME_LENGTH = 255


def _validate_schedules(schedules: List["ScheduledRun"], pipeline_name: str) -> None:
    """Validate a pipeline's schedules: unique names, valid 5-field cron per entry."""
    if not schedules:
        return

    seen_names: Set[str] = set()
    for run in schedules:
        if run.name in seen_names:
            raise ValueError(
                f"Pipeline '{pipeline_name}' has duplicate schedule name '{run.name}' — "
                f"schedule names must be unique per pipeline."
            )
        seen_names.add(run.name)
        if len(run.name) > SCHEDULE_NAME_LENGTH:
            raise ValueError(
                f"Pipeline '{pipeline_name}' schedule '{run.name[:40]}…' has a name of "
                f"{len(run.name)} characters; at most {SCHEDULE_NAME_LENGTH} fit."
            )
        if any(unicodedata.category(character) in ("Cc", "Cs") for character in run.name):
            raise ValueError(
                f"Pipeline '{pipeline_name}' schedule {run.name!r} has a control character "
                f"in its name."
            )
        try:
            json.dumps(run.params, allow_nan=False)
        except (TypeError, ValueError) as exc:
            # The database holds them as JSON: this one failed every schedule at startup.
            raise ValueError(
                f"Pipeline '{pipeline_name}' schedule '{run.name}' has params that are not "
                f"JSON ({exc}): write a date as text."
            ) from None

        fields = run.cron.split()
        # croniter also takes 6 fields (seconds last): "0 0 1 * * *" ran every second.
        five_fields = len(fields) == 5 or (len(fields) == 1 and fields[0].startswith("@"))
        if not five_fields or not croniter.is_valid(run.cron):
            raise ValueError(
                f"Pipeline '{pipeline_name}' schedule '{run.name}' has invalid cron "
                f"expression: '{run.cron}'. "
                f"(reflowfy uses 5-field cron: minute hour day month weekday"
                + (f"; this one has {len(fields)} fields" if not five_fields else "")
                + ")"
            )
        try:
            croniter(run.cron, datetime(2000, 1, 1)).get_next(datetime)
        except ValueError:
            # "0 0 31 2 *" (February 31st) is valid syntax but never comes: it passed
            # here and failed the manager's whole scheduler at startup.
            raise ValueError(
                f"Pipeline '{pipeline_name}' schedule '{run.name}' cron '{run.cron}' "
                "never fires: no date matches it (a day the month does not have?)"
            ) from None


class PipelineMeta(ABCMeta):
    """
    Metaclass for automatic pipeline registration.

    When a class inherits from AbstractPipeline and defines a 'name' attribute,
    it is automatically instantiated and registered in the pipeline registry.

    It also records the pipeline's params TypedDict, taken from the generic
    argument (``AbstractPipeline[MyParams]``), so `define_parameters()` can be
    derived from the same declaration that types the hooks.

    Inherits from ABCMeta to be compatible with ABC.
    """

    def __new__(mcs, name: str, bases: Tuple[type, ...], namespace: Dict[str, Any]) -> type:
        cls = super().__new__(mcs, name, bases, namespace)

        # Only register concrete pipelines (not the base class)
        if name != "AbstractPipeline" and bases:
            # Read the params TypedDict off the subscripted base, before the
            # registration below instantiates the class. Only a subscripted base
            # puts __orig_bases__ in the namespace; an unsubscripted one leaves
            # it absent, and _params_type stays inherited (None on the base).
            for orig_base in namespace.get("__orig_bases__", ()):
                params_type = next(
                    (a for a in get_args(orig_base) if hasattr(a, "__required_keys__")),
                    None,
                )
                if params_type is not None:
                    cls._params_type = params_type  # type: ignore[attr-defined]
                    break

            # Validate schedules at class-definition time (before instantiation)
            _validate_schedules(namespace.get("schedules") or [], namespace.get("name", name))

            # Hooks the framework calls synchronously: an `async def` one would return a
            # coroutine that nothing awaits. Say so now rather than misbehave at run time.
            for hook in SYNC_ONLY_HOOKS:
                if inspect.iscoroutinefunction(namespace.get(hook)):
                    raise TypeError(
                        f"{name}.{hook} must be a regular def: it is called synchronously. "
                        f"Only {', '.join(ASYNC_CAPABLE_HOOKS)} may be async def."
                    )

            # Check if this is a concrete pipeline with a name
            if "name" in namespace and namespace["name"]:
                pipeline_name = namespace["name"]
                unfinished = None

                try:
                    unfinished = missing_hooks_error(cls)
                    if unfinished is not None:
                        raise unfinished
                    instance = cls()
                    pipeline_registry.register(instance)
                except Exception as exc:
                    # Don't raise: one misconfigured pipeline must not take down a
                    # whole service (e.g. a worker without ES creds). Log loudly and
                    # remember why, so the later "not found in registry" says the cause.
                    logger.error(
                        "Pipeline '%s' failed to register and will not be available: %s",
                        pipeline_name,
                        exc,
                        # A missing hook is said in full by the message; a traceback of
                        # this metaclass adds nothing.
                        exc_info=exc is not unfinished,
                        extra={"event": "pipeline_register_failed", "pipeline_name": pipeline_name},
                    )
                    pipeline_registry.record_failure(pipeline_name, exc)

        return cls


def reserved_parameter(name: str) -> str:
    """The refusal of a hand-declared parameter whose value would never reach a job."""
    return (
        f"Parameter '{name}' is a key reflowfy sets on every job, over the value a caller "
        "passes; give it another name"
    )


def rate_value(value: object, owner: str, unit: str = "jobs") -> Optional[float]:
    """A rate per minute as a float, None (or 0) for no limit; raises for anything else."""
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{owner} must be a number of {unit} per minute or None, got {value!r}")
    if value < 0:
        raise ValueError(f"{owner} must be positive or 0 ({unit} per minute), got {value}")
    return float(value) if value else None


def parse_object_list(value: str) -> Optional[List[Any]]:
    """Objects typed by hand without the JSON list around them, or with Python quotes.

    ``{"id": 1}`` and ``{"id": 1}, {"id": 2}`` are read as a list of objects, and so is
    a Python literal (``[{'id': 1}]``, ``{'id': 1}``), read with ``ast.literal_eval``
    (literals only, nothing is run). None when ``value`` does not look like objects
    or a bracketed list, so it is a plain list (:func:`split_plain_list`).

    Raises:
        ValueError: it starts with ``{`` but is not objects, or with ``[`` but is
            not a list (no closing ``]``, or a broken object inside). Splitting it
            at its commas would hand the pipeline fragments of it as records.
    """
    import ast

    text = value.strip()
    if not text.startswith(("{", "[")):
        return None
    candidate = text if text.startswith("[") else f"[{text}]"
    try:
        return cast(List[Any], json.loads(candidate))
    except (json.JSONDecodeError, ValueError):
        pass
    try:
        # A literal in brackets is always a list (anything else does not evaluate).
        return cast(List[Any], ast.literal_eval(candidate))
    except (ValueError, SyntaxError, TypeError, MemoryError, RecursionError):
        pass
    if text.startswith("{"):
        raise ValueError("not a JSON object or list of objects")
    if not text.endswith("]") or "{" in text:
        # `[1,2` or `[{"id": 1}, {"id": 2]`: broken JSON, not a plain list. Split at
        # its commas it became `["[1", "2"]` and the run went on with those strings.
        raise ValueError("not valid JSON (an unclosed bracket or a broken object?)")
    return None


def split_plain_list(value: str) -> List[str]:
    """A list typed by hand that is not JSON, as strings.

    Commas separate values (``7,8`` or ``7, 8``); without a comma, whitespace does
    (``7 8``). Surrounding brackets (``[a, b]``) and quotes around a value (``'a'``,
    ``"a"``) are dropped, so a Python-style list typed at a prompt works too. Values
    stay strings: ``1,2`` is ``["1", "2"]`` (write ``[1, 2]`` for numbers).
    """
    text = value.strip()
    if len(text) >= 2 and text[0] == "[" and text[-1] == "]":
        text = text[1:-1]
    parts = text.split(",") if "," in text else text.split()
    items: List[str] = []
    for part in parts:
        item = part.strip()
        if len(item) >= 2 and item[0] == item[-1] and item[0] in "'\"":
            item = item[1:-1]
        if item:
            items.append(item)
    return items


#: The words read as a flag, in a parameter's text and in a query string.
TRUE_TEXT = ("true", "1", "yes", "on")
FALSE_TEXT = ("false", "0", "no", "off")


def names_choice(text: str, choice: Any) -> bool:
    """Whether text (a query string, a form) names this choice, which is no text itself.
    A number by its value: JSON has one name for 1 and 1.0, and a form that read the
    choices ``[0.5, 1.0]`` as JSON sent ``1``, which was refused."""
    if isinstance(choice, (str, bool)):
        return False
    if isinstance(choice, float):
        try:
            return float(text) == choice
        except ValueError:
            return False
    return str(choice) == text


@dataclass(frozen=True)
class _DateFormat:
    """A ``format`` of a text parameter."""

    json_name: str  # what OpenAPI and JSON Schema call it
    hint: str  # beside the prompt of `reflowfy test`
    wanted: str  # "must be ..." of a refusal
    pattern: "re.Pattern[str]"


# [0-9], not \d, which takes the digits of every script. The day itself is checked by
# date.fromisoformat, which alone would take 20261227 and 2026-W52-7 from Python 3.11 on.
_DAY = "[0-9]{4}-[0-9]{2}-[0-9]{2}"
_TIME = "([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]"
_OFFSET = "[+-](0[0-9]|1[0-4]):[0-5][0-9]"  # no zone is further from UTC than +14:00
_DATE_FORMATS = {
    "date": _DateFormat("date", "date YYYY-MM-DD", "a date as YYYY-MM-DD", re.compile(_DAY)),
    "datetime": _DateFormat(
        "date-time",
        "date and time, as 2026-12-27T15:30:00Z",
        "a date and time with a zone, as 2026-12-27T15:30:00Z",
        re.compile(rf"{_DAY}T{_TIME}(\.[0-9]{{1,9}})?(Z|{_OFFSET})"),
    ),
}


def _is_day(text: str) -> bool:
    try:
        date.fromisoformat(text)
    except ValueError:
        return False
    return True


@dataclass
class PipelineParameter:
    """
    Describes a parameter that the pipeline accepts at runtime.

    Attributes:
        name: Parameter name (used in API requests)
        description: Human-readable description
        required: Whether this parameter is mandatory
        param_type: Expected Python type (str, int, bool, float, list, dict)
        default: Default value if not provided
        choices: Optional list of valid values
        format: "date" (2026-12-27) or "datetime" (2026-12-27T15:30:00Z), for a str
        timezone: The zone the hooks get a "datetime" in, as "Asia/Jerusalem"
        text_format: How it is written there, as "%Y-%m-%d %H:%M:%S"

    Example:
        >>> PipelineParameter(name="count", param_type=int, required=True)
        >>> PipelineParameter(name="env", param_type=str, choices=["dev", "prod"])
        >>> PipelineParameter(name="enabled", param_type=bool, default=False)
    """

    name: str
    description: str = ""
    required: bool = False
    param_type: type = str  # Actual Python type: str, int, bool, float, list, dict
    default: Any = None
    choices: Optional[List[Any]] = None
    also_accepts: Tuple[type, ...] = ()
    """Other types a value may have, beside text: ``int | str`` is a ``str`` that takes 5."""
    format: Optional[Literal["date", "datetime"]] = None
    timezone: Optional[str] = None
    text_format: Optional[str] = None
    as_object: bool = False
    """The hooks get a ``date`` or ``datetime``, not its text: ``day: date`` and
    ``since: datetime`` in the params type set it."""

    # Type name mapping for serialization
    _TYPE_NAMES = {
        str: "string",
        int: "integer",
        float: "number",
        bool: "boolean",
        list: "array",
        dict: "object",
    }

    @property
    def type_name(self) -> str:
        """Human-readable name of this parameter's type ("string", "integer", ...)."""
        return self._TYPE_NAMES.get(self.param_type, self.param_type.__name__)

    @property
    def date_format(self) -> Optional[_DateFormat]:
        """What ``format`` asks of a value; None without one, or with one that is wrong
        (:meth:`problem` says how), so that it breaks neither the pipeline list nor the API's
        document for every other pipeline."""
        if self.param_type is not str or self.choices or self.also_accepts:
            return None
        # Compared, not looked up: a wrong format may be anything, a list too.
        return next((f for name, f in _DATE_FORMATS.items() if name == self.format), None)

    def problem(self, where: str) -> Optional[str]:
        """What is wrong with this declaration's ``format``, or None. ``where`` names the
        parameter. It never raises: a hand-written ``define_parameters()`` is first read after
        registration, where raising would stop the other pipelines too."""
        if self.param_type in (date, datetime):
            kind = self.param_type.__name__
            return (
                f"{where}: a {kind} is declared in the params type, {self.name}: {kind}; "
                f'here use str with format="{kind}"'
            )
        if self.format is not None and self.date_format is None:
            if self.format not in list(_DATE_FORMATS):
                written = "; for the way it is written: text_format=" * ("%" in str(self.format))
                return (
                    f'{where}: format= is "datetime", "date" or left out, '
                    f"got {self.format!r}{written}"
                )
            return f'{where}: format="{self.format}" is for a str parameter'
        if self.timezone is not None or self.text_format is not None:
            if self.format != "datetime":
                return f'{where}: timezone= and text_format= are for format="datetime"'
            if self.timezone is None:
                return f"{where}: text_format= needs timezone=, the zone it is written in"
            zone = zone_named(self.timezone)
            if zone is None:
                return (
                    f'{where}: timezone= is a zone\'s name, as "Asia/Jerusalem" or "UTC", '
                    f"got {self.timezone!r}"
                )
            if self.text_format is not None:
                wrong = text_format_problem(self.text_format, zone)
                if wrong:
                    return f"{where}: {wrong}"
        if self.format is None or self.default is None:
            return None
        wrong = self.validate(self.default)
        return f"{where} has a default that fails: {wrong}" if wrong else None

    def validate(self, value: Any) -> Optional[str]:
        """
        Validate a value against this parameter's type and constraints.

        Args:
            value: The value to validate

        Returns:
            Error message string if invalid, None if valid
        """
        if value is None:
            if self.required:
                return f"Missing required parameter: {self.name}"
            return None

        # A listed choice is valid whatever the declared type (a mixed Literal["a", 1]
        # is typed str). Same type too: 1 == True, but True is not the choice 1.
        if self.choices and any(
            type(choice) is type(value) and choice == value for choice in self.choices
        ):
            return None

        if self.date_format is not None:
            if isinstance(value, WrittenMoment) and self.text_format is not None:
                return None  # converted, so it was right
            return self._date_problem(value, self.date_format)

        if not self._check_type(value):
            return f"Parameter '{self.name}' must be {self.type_name}, got {type(value).__name__}"

        if self.choices and value not in self.choices:
            return f"Invalid value for {self.name}: '{value}'. Must be one of: {self.choices}"

        return None

    def _date_problem(self, value: Any, expected: _DateFormat) -> Optional[str]:
        must = f"Parameter '{self.name}' must be {expected.wanted}"
        if isinstance(value, date):  # a datetime is one too
            if self.as_object:
                return self._object_problem(value, must)
            return f"{must}, got a {type(value).__name__} object: use .isoformat()"
        if not isinstance(value, str):
            return f"{must}, got {type(value).__name__}"
        shown = REDACTED if is_sensitive_key(self.name) else value
        if not (expected.pattern.fullmatch(value) and _is_day(value[:10])):
            return f"{must}, got {shown!r}"
        zone = self._zone_to_write_in
        if zone is not None and moment_in(zone, value, self.text_format) is None:
            return f"Parameter '{self.name}' cannot be written in {zone.key} time, got {shown!r}"
        return None

    def _object_problem(self, value: date, must: str) -> Optional[str]:
        """What is wrong with an object the pipeline's code gives a ``date`` or ``datetime``."""
        if self.format == "date":
            is_moment = isinstance(value, datetime)
            return f"{must}, got a datetime object: use .date()" if is_moment else None
        if not isinstance(value, datetime):
            return f"{must}, got a day"
        if value.utcoffset() is None:
            named = f'tzinfo=ZoneInfo("{self.timezone}")'
            return f"{must}, got a datetime without one: datetime(..., {named})"
        zone = self._zone_to_write_in
        if zone is not None and not can_be_in(zone, value):
            shown = REDACTED if is_sensitive_key(self.name) else str(value)
            return f"Parameter '{self.name}' cannot be written in {zone.key} time, got {shown}"
        return None

    @property
    def _zone_to_write_in(self) -> Optional[ZoneInfo]:
        """The zone to convert to; None without one, or with an option that is wrong
        (:meth:`problem` says how)."""
        zone = zone_named(self.timezone)
        if zone is None or self.text_format is None:
            return zone
        return None if text_format_problem(self.text_format, zone) else zone

    def for_hooks(self, value: Any) -> Any:
        """``value`` as the hooks get it: a day as a ``date``, a moment in the parameter's
        ``timezone``, written in its ``text_format``. Doing it again changes nothing. What
        :meth:`validate` refuses is left as it is."""
        if self.as_object:
            if value is None or self.validate(value) is not None:
                return value
            if self.format == "date":
                return ParamDate.fromisoformat(str(value))
            return param_moment(ZoneInfo(str(self.timezone)), value)
        zone = self._zone_to_write_in
        if zone is None or self.date_format is None or self.validate(value) is not None:
            return value
        if value is None or isinstance(value, WrittenMoment):
            return value
        return moment_in(zone, value, self.text_format)

    def _check_type(self, value: Any) -> bool:
        """Check if value matches the expected type."""
        if self.param_type is bool:
            return isinstance(value, bool)

        if self.param_type is int:
            return isinstance(value, int) and not isinstance(value, bool)

        if self.param_type is float:
            return isinstance(value, (int, float)) and not isinstance(value, bool)

        if isinstance(value, self.param_type):
            return True
        # bool is an int to isinstance: `int | str` does not take True.
        return isinstance(value, self.also_accepts) and (
            not isinstance(value, bool) or bool in self.also_accepts
        )

    def coerce(self, value: Any) -> Any:
        """
        Attempt to coerce a value to the expected type.

        Useful for converting string inputs from APIs to proper types.

        Args:
            value: The value to coerce

        Returns:
            Coerced value, or original if coercion fails
        """
        if value is None:
            return self.default

        if self.choices and isinstance(value, str) and value not in self.choices:
            # Text naming a non-str choice: a mixed Literal["a", 1] is typed str, so
            # "1" stayed "1" and was refused although 1 is a choice.
            for choice in self.choices:
                if names_choice(value, choice):
                    return choice

        if self._check_type(value):
            return value

        try:
            if self.param_type is bool:
                if isinstance(value, str):
                    if value.lower() in TRUE_TEXT:
                        return True
                    if value.lower() in FALSE_TEXT:
                        return False
                    # Not a boolean word: left as is, for validate() to refuse.
                    return value
                return bool(value)

            if self.param_type is int:
                return int(value)

            if self.param_type is float:
                return float(value)

            if self.param_type is str:
                return str(value)

            if self.param_type is list and isinstance(value, str):
                objects = parse_object_list(value)
                if objects is not None:
                    return objects
                # A bare scalar is valid JSON, so "3" parses as the int 3 rather
                # than a list — which would hand the pipeline a non-iterable for
                # a list parameter. Anything that isn't a JSON list is a plain list
                # (see split_plain_list): "3" becomes ["3"], "7,8" ["7", "8"].
                return split_plain_list(value)

            if self.param_type is dict and isinstance(value, str):
                return json.loads(value)

        except (ValueError, TypeError):
            pass

        return value  # Return original if coercion fails

    def shown_default(self) -> Any:
        """The default as ``GET /pipelines`` may hand it out: ``***`` for one that is or holds
        a credential, whole, since the console sends back what it does not know for a mask (the
        ``{"$secret": …}`` of a ``secret()``). Not for a flag, a number or a choice, which are no
        credential whatever their name: the mask of ``refresh_token: bool = False`` was read as
        a flag that is on."""
        if self.choices or isinstance(self.default, (bool, int, float)):
            return self.default
        redacted = redact_config({self.name: self.default})[self.name]
        same = to_json_safe(redacted) == to_json_safe(self.default)  # a tuple comes back a list
        return self.default if same else REDACTED

    def to_dict(self) -> Dict[str, Any]:
        """Serialize parameter info for API documentation."""
        result: Dict[str, Any] = {
            "name": self.name,
            "description": self.description,
            "required": self.required,
            "type": self.type_name,
        }
        if self.default is not None:
            result["default"] = self.shown_default()
        if self.choices:
            result["choices"] = self.choices
        if self.date_format is not None:
            result["format"] = self.date_format.json_name
            if self._zone_to_write_in is not None:
                result["timezone"] = self.timezone
                if self.text_format is not None:
                    result["text_format"] = self.text_format
        return result


# `X | Y` has origin types.UnionType before 3.14; Union[X, Y] has typing.Union.
_UNION_ORIGINS = (Union, types.UnionType)
# Required[...]/NotRequired[...] say nothing __required_keys__ doesn't already
# say, so they are stripped and ignored. Both spellings, since a TypedDict may
# use either module's and typing's only exist on 3.11+.
_REQUIREDNESS_MARKERS = frozenset(
    marker
    for marker in (
        typing_extensions.Required,
        typing_extensions.NotRequired,
        getattr(typing, "Required", None),
        getattr(typing, "NotRequired", None),
    )
    if marker is not None
)


# What a parameter can be: a JSON value of one of these kinds.
_PARAM_TYPES = frozenset({str, int, float, bool, list, dict})

# Names the generated run route takes for itself (``?mode=``, ``?rate_limit=``, the
# body): a parameter named like one leaves the pipeline with no route.
RESERVED_ROUTE_PARAMS = frozenset(
    {"mode", "rate_limit", "record_rate_limit", RUN_REASON_PARAM, "body"}
)


def params_from_typeddict(
    params_type: type, timezone: str = DEFAULT_TIMEZONE
) -> List[PipelineParameter]:
    """Derive the runtime parameter declarations from a params TypedDict.

    Turns a :class:`~reflowfy.RuntimeParams` subclass into the
    ``List[PipelineParameter]`` that validation, defaults, CLI prompting and the
    generated OpenAPI schema already consume — so a pipeline's parameters are
    declared once, as types, instead of twice.

    Keys inherited from ``RuntimeParams`` are skipped: those are the framework's
    own execution-context keys, not user parameters. So are keys marked
    ``Param(internal=True)`` — enrichment keys the pipeline writes at runtime.

    Args:
        params_type: A TypedDict subclassing ``RuntimeParams``.
        timezone: The pipeline's, for its ``datetime`` parameters.

    Returns:
        One PipelineParameter per user-declared key.

    Example:
        >>> class MyParams(RuntimeParams, total=False):
        ...     env: Required[Literal["dev", "prod"]]
        ...     limit: Annotated[NotRequired[int], Param("max rows", default=10)]
        >>> [(p.name, p.param_type, p.choices, p.default)
        ...  for p in params_from_typeddict(MyParams)]
        [('env', <class 'str'>, ['dev', 'prod'], None), ('limit', <class 'int'>, None, 10)]
    """
    hints = get_type_hints(params_type, include_extras=True)
    required: frozenset[str] = getattr(params_type, "__required_keys__", frozenset())
    reserved = set(RuntimeParams.__annotations__)

    params: List[PipelineParameter] = []
    for key, hint in hints.items():
        if key in FRAMEWORK_KEYS:
            _check_framework_key(params_type, key, hint)
        if key in reserved:
            continue

        hint, found = _unwrap(hint)
        marker = found or Param()

        # Enrichment keys type the dict but are not caller-supplied parameters.
        if marker.internal:
            for_callers = ("format", "timezone", "text_format")
            given = [option for option in for_callers if getattr(marker, option) is not None]
            if given:
                raise ValueError(
                    f"{params_type.__name__}.{key}: {given[0]}= is for a parameter a caller gives, "
                    "not for an internal key"
                )
            continue

        # Optional[X] / X | None means "not required", and the parameter is an X.
        if get_origin(hint) in _UNION_ORIGINS:
            non_none = [a for a in get_args(hint) if a is not type(None)]
            if len(non_none) == 1:
                hint = non_none[0]

        choices: Optional[List[Any]] = None
        also_accepts: Tuple[type, ...] = ()
        as_object: Any = None  # date or datetime
        param_type: Any
        if get_origin(hint) is Literal:
            choices = list(get_args(hint))
            param_type = type(cast(object, choices[0])) if choices else str
        else:
            # isinstance() and the `param_type in (list, dict)` body/query split
            # both need a bare runtime type, so list[int] must collapse to list.
            param_type = get_origin(hint) or hint
            if param_type in (list, dict) and any(
                isinstance(arg, type) and issubclass(arg, date) for arg in get_args(hint)
            ):
                raise TypeError(
                    f"{params_type.__name__}.{key} is annotated {_hint_name(hint)}: its dates "
                    "reach the hooks as text. Take a list of str and read them in the pipeline."
                )
            if param_type in (date, datetime):
                _check_date_marker(f"{params_type.__name__}.{key}", marker, param_type)
                param_type, as_object = str, param_type
            # On 3.14 `Union` is itself a class.
            if param_type in _UNION_ORIGINS:
                param_type, also_accepts = _union_types(hint)
            # tuple, set, Any...: no JSON or CLI value would ever
            # pass the check, so the pipeline could never run. Say so where it is declared.
            if param_type not in _PARAM_TYPES:
                raise TypeError(
                    f"{params_type.__name__}.{key} is annotated {_hint_name(hint)}: a "
                    "parameter's type must be str, int, float, bool, list, dict, date or datetime "
                    "(or a Literal of values, for choices). Take a str and parse it in the pipeline."
                )

        param = PipelineParameter(
            name=key,
            description=marker.description,
            # A default is applied to a missing one, so nothing is left to require (the
            # run route answered 422 where `reflowfy test` used the default).
            required=key in required and marker.default is None,
            param_type=param_type,
            default=marker.default,
            choices=choices,
            also_accepts=also_accepts,
            format=as_object.__name__ if as_object else marker.format,
            timezone=timezone if as_object is datetime else marker.timezone,
            text_format=marker.text_format,
            as_object=as_object is not None,
        )
        wrong_format = param.problem(f"{params_type.__name__}.{key}")
        if wrong_format:
            raise ValueError(wrong_format)
        # The manager checks the defaults it applies, so a wrong one refused every run
        # that did not override it, while `reflowfy test` ran with it.
        problem = None if marker.default is None else param.validate(marker.default)
        if marker.default is not None and also_accepts and not isinstance(marker.default, str):
            # The console, the CLI's prompt and a query string show a default as text and
            # read it back as text: 5 left untouched there would reach the hooks as "5".
            problem = (
                "a type that takes text needs a text default, "
                f"got {type(marker.default).__name__}"
            )
        if problem:
            raise ValueError(f"{params_type.__name__}.{key} has a default that fails: {problem}")
        params.append(param)
    return params


def _check_date_marker(where: str, marker: Param, kind: Any) -> None:
    """``ValueError`` for a ``Param()`` that does not fit a ``day: date`` or ``since: datetime``."""
    is_day = kind is date
    if marker.format is not None or (marker.text_format is not None and not is_day):
        name = where.rpartition(".")[2]
        other = "" if is_day else f'; to write it another way: f"{{{name}:%d/%m/%Y}}"'
        raise ValueError(f"{where} is a {kind.__name__} already: leave out format={other}")
    if is_day and (marker.timezone is not None or marker.text_format is not None):
        raise ValueError(f"{where} is a day: leave out timezone= and text_format=")
    if marker.timezone is not None:
        raise ValueError(
            f"{where}: the zone of a datetime is set once, on the pipeline: "
            f'timezone = "{marker.timezone}"'
        )
    if isinstance(marker.default, date):
        example = "2026-12-27" if is_day else "2026-01-01T00:00:00Z"
        raise ValueError(f'{where}: write the default as text, as "{example}"')


def _unwrap(hint: Any) -> Tuple[Any, Optional[Param]]:
    """A key's own type and its ``Param()`` marker, out of any nesting of ``Annotated``
    and ``Required``/``NotRequired`` (which only restate ``__required_keys__``)."""
    marker: Optional[Param] = None
    while True:
        origin = get_origin(hint)
        if origin is Annotated:
            args = get_args(hint)
            hint = args[0]
            marker = next((a for a in args[1:] if isinstance(a, Param)), marker)
        elif origin in _REQUIREDNESS_MARKERS:
            hint = get_args(hint)[0]
        else:
            return hint, marker


def _check_framework_key(params_type: type, key: str, hint: Any) -> None:
    """``ValueError`` for a key the framework writes, declared with another type: the
    author means a parameter of their own, and the framework's value replaced the one
    passed. The same type restated is allowed.
    """
    if _unwrap(hint)[0] == RuntimeParams.__annotations__[key]:
        return
    raise ValueError(
        f"{params_type.__name__}.{key}: {key!r} is a key reflowfy sets on every job, over "
        "the value a caller passes; give the parameter another name"
    )


def _union_types(hint: Any) -> Tuple[Any, Tuple[type, ...]]:
    """What ``X | Y`` is as a parameter: the type to show and to read text as, and the other
    types a value may have. ``int | float`` is a number; one with ``str`` is text (what a CLI
    or query value is) that also takes the others. Any other union is returned as it is, for
    the caller to refuse: nothing says how to read text for it."""
    members = {
        type(cast(object, get_args(a)[0])) if get_origin(a) is Literal else get_origin(a) or a
        for a in get_args(hint)
        if a is not type(None)
    }
    if members == {int, float}:
        return float, ()
    if str in members and members <= _PARAM_TYPES:
        return str, tuple(members - {str})
    return hint, ()


def _hint_name(hint: Any) -> str:
    """``date``, ``Tuple[int, int]``, ``Any``: how the annotation reads in source."""
    if isinstance(hint, type) and get_origin(hint) is None:
        return hint.__name__
    return str(hint).replace("typing.", "")


if TYPE_CHECKING:
    _Hook = typing_extensions.TypeVar("_Hook", bound=Callable[..., Any])

    class _Typing:
        """mypy checks a hook against every class above it, so in a user's PushPipeline it
        refused ``define_source(records, runtime_params)`` for AbstractPipeline's, which
        this decorator therefore hides from mypy. pyright checks against the nearest class
        only, and reads the hook as it is written."""

        if MYPY:
            hidden_from_mypy = cast(Callable[..., Any], None)
        else:

            @staticmethod
            def hidden_from_mypy(hook: _Hook) -> _Hook: ...

else:

    class _Typing:
        hidden_from_mypy = staticmethod(lambda hook: hook)


class AbstractPipeline(QueryLoaderMixin, Generic[P], metaclass=PipelineMeta):
    """
    Abstract base class for configurable pipelines.

    Extend this class to create pipelines with dynamic source/destination
    selection and conditional transformations based on runtime parameters.

    Subclasses MUST:
    - Set the `name` class attribute
    - Implement `define_source()` OR `define_jobs()` (see below)
    - Implement `define_destination()`
    - Implement `define_transformations()`

    Subclasses MAY:
    - Override `define_jobs()` instead of `define_source()` to own how the work
      is split into jobs (e.g. call an API and chunk the response yourself)
    - Override `define_parameters()` to expose required runtime parameters
    - Override `define_rate_limit()` for dynamic rate limiting
    - Set `record_rate_limit` (or override `define_record_rate_limit()`) to cap the
      records sent per minute, across every worker
    - Override `should_apply_transformation()` for runtime condition checks
    - Set `job_retry` (a :class:`JobRetryConfig`) to retry jobs that fail transiently
    - Override `on_execution_complete()` / `on_execution_failed()` /
      `on_execution_cancelled()` to act once the whole execution has ended
    - Declare their parameters as a type: subclass :class:`RuntimeParams` and
      pass it as the type argument (``AbstractPipeline[MyParams]``). Every hook
      then receives that type instead of an opaque dict, and
      `define_parameters()` is derived from it. Omit it and nothing changes.

    Attributes:
        name: Unique pipeline identifier (must be set by subclass)
        description: Optional description shown in the Swagger UI
        rate_limit: Optional rate limit in jobs per minute (e.g., 50)
        record_rate_limit: Optional limit in records sent per minute, all workers together
        config: Additional pipeline-specific configuration
    """

    # Must be set by concrete subclass
    name: str = ""

    # Optional human-readable description, shown in the Swagger UI
    description: str = ""

    # The zone whose clock the pipeline's ``datetime`` parameters and its cron schedules are
    # on, by its name.
    timezone: str = DEFAULT_TIMEZONE

    # Optional rate limit in jobs per minute (overridable per-request via define_rate_limit)
    rate_limit: Optional[float] = None

    # Optional limit in records sent per minute, every worker of a run together
    # (overridable per-request via define_record_rate_limit and /run's record_rate_limit).
    # Applied by the workers as they send: each record costs a token its first time.
    record_rate_limit: Optional[float] = None
    # Opt in only when routing can work independently on each delivery window.
    record_rate_windowed_routing: bool = False
    # A job its record rate limit holds back for long is sent in slices. Whether each slice's
    # records are transformed only when that slice is sent, so the job saves its records as
    # they were fetched, never as transformed:
    #   None  = when every transformation is per record (default)
    #   True  = always: a batch transformation then sees one slice's records per call
    #   False = never: the whole job is transformed first and its output saved
    transform_per_slice: Optional[bool] = None

    # Additional configuration
    config: Dict[str, Any] = {}

    # Duplicate control:
    #   True  = jobs may run multiple times and resend what they sent (default)
    #   False = each record is sent at most once per destination: the worker
    #           claims a hash of every record it is about to send and drops the
    #           ones another job already sent (within CONTENT_DEDUP_RETENTION_HOURS)
    enable_duplicate_records: bool = True

    # What identifies one record for enable_duplicate_records=False, read from the
    # record as sent (after transformations):
    #   None     = the whole record (default)
    #   "field"  = that field of the record, e.g. dedup_key = "order_id" (a dotted path
    #              works, and "data" need not be written)
    #   callable = fn(record, runtime_params) -> anything JSON-serializable, e.g.
    #              dedup_key = staticmethod(lambda r, p: (p.get("tenant"), r["id"]))
    # Wrap a function set in the class body in staticmethod, or it binds as a method.
    # A key that ignores a field means a change to that field is not resent.
    dedup_key: Optional[Union[str, Callable[[Any, Any], Any]]] = None

    # The field that names a record to a person, e.g. record_key = "order_id" (a dotted path
    # works, and "data" need not be written). The error of a record that a transformation
    # failed on then says `record 2 (order_id 123): ...`, in logs, job rows and the console.
    record_key: Optional[str] = None

    # Automatic job retries (opt-in): a job that fails with a transient error (source or
    # destination down, timeout, refused connection) goes back to the queue after a
    # backoff instead of failing. None = a failed job stays failed (as before).
    job_retry: Optional[JobRetryConfig] = None

    # Runtime record checks (see core/record_validation.py):
    #   record_type       = the TypedDict every fetched record must match, e.g.
    #                       TypedRecord[Order]; checked right after source.fetch
    #   on_invalid_record = "fail" (default) fails the job on a record that does
    #                       not match; "skip" drops it, with the reason, as SkipRecord does
    #   validate_steps    = check each transformation's output against its return
    #                       annotation; a mismatch always fails the job (StepOutputError)
    record_type: Any = None
    on_invalid_record: Literal["fail", "skip"] = "fail"
    validate_steps: bool = False

    # The params TypedDict, set by PipelineMeta from AbstractPipeline[MyParams].
    # None means the pipeline didn't declare one.
    _params_type: Optional[type] = None

    # Named cron schedules for automatic execution, each with its own params
    # (e.g. [ScheduledRun(name="morning", cron="0 9 * * *", params={"mode": "fast"})]).
    # Empty means the pipeline is never auto-scheduled.
    # Not ClassVar: like rate_limit/config, a subclass may set this on self in
    # __init__ instead of the class namespace (see the belt-and-suspenders
    # _validate_schedules call below) — ClassVar would make that a type error.
    schedules: List[ScheduledRun] = []

    def __init__(
        self,
        rate_limit: Optional[float] = None,
        config: Optional[Dict[str, Any]] = None,
        enable_duplicate_records: Optional[bool] = None,
        dedup_key: Optional[Union[str, Callable[[Any, Any], Any]]] = None,
        job_retry: Optional[JobRetryConfig] = None,
        record_rate_limit: Optional[float] = None,
    ):
        """
        Initialize the abstract pipeline.

        Args:
            rate_limit: Rate limit in jobs per minute
            config: Additional configuration options
            enable_duplicate_records: True = every record is sent (default);
                False = each record is sent at most once per destination
            dedup_key: What identifies a record for dedup — a field name or
                ``fn(record, runtime_params)``; None hashes the whole record
            job_retry: Retry jobs that fail transiently (see :class:`JobRetryConfig`)
            record_rate_limit: Records sent per minute, every worker together
        """
        if rate_limit is not None:
            self.rate_limit = rate_limit
        if record_rate_limit is not None:
            self.record_rate_limit = record_rate_limit
        if config is not None:
            self.config = config
        if enable_duplicate_records is not None:
            self.enable_duplicate_records = enable_duplicate_records
        if dedup_key is not None:
            self.dedup_key = dedup_key
        if job_retry is not None:
            self.job_retry = job_retry
        job_retry_value = cast(object, self.job_retry)
        if job_retry_value is not None and not isinstance(job_retry_value, JobRetryConfig):
            raise TypeError(
                f"{self.__class__.__name__}.job_retry must be a JobRetryConfig or None, "
                f"got {self.job_retry!r}"
            )
        if self.dedup_key is not None:
            if not (isinstance(self.dedup_key, str) or callable(self.dedup_key)):
                raise ValueError(
                    f"{self.__class__.__name__}.dedup_key must be a field name or a "
                    f"function of (record, runtime_params), got {self.dedup_key!r}"
                )
            if callable(self.dedup_key) and not takes(self.dedup_key, 2):
                raise TypeError(
                    f"{self.__class__.__name__}.dedup_key must take (record, runtime_params); "
                    "a function set in the class body must be wrapped: "
                    "dedup_key = staticmethod(...)"
                )
            if self.enable_duplicate_records:
                raise ValueError(
                    f"{self.__class__.__name__} sets dedup_key but enable_duplicate_records "
                    "is True, so nothing is deduplicated: set enable_duplicate_records = False"
                )

        record_key = cast(object, self.record_key)
        if record_key is not None and not (isinstance(record_key, str) and record_key):
            raise ValueError(
                f"{self.__class__.__name__}.record_key must be the name of a field, "
                f"got {record_key!r}"
            )

        if self.on_invalid_record not in ("fail", "skip"):
            raise ValueError(
                f'{self.__class__.__name__}.on_invalid_record must be "fail" or '
                f'"skip", got {self.on_invalid_record!r}'
            )

        if not self.name:
            raise ValueError(f"{self.__class__.__name__} must define a 'name' attribute")

        if not re.match(r"^[a-zA-Z0-9_-]+$", self.name):
            raise ValueError(
                f"Pipeline name '{self.name}' must contain only alphanumeric "
                "characters, underscores, or hyphens"
            )

        check_signatures(self)
        # As planning does: `rate_limit = "100"` failed each run while it was planned.
        owner = type(self).__name__
        rate_value(self.rate_limit, f"{owner}.rate_limit")
        rate_value(self.record_rate_limit, f"{owner}.record_rate_limit", "records")

        # A parameter no value can satisfy, or a default its own type refuses, is a
        # declaration error: raised here, the pipeline is reported as failing to
        # construct (`reflowfy validate`, GET /pipelines problems) instead of every run.
        in_its_zone = bool(self.schedules) or self.counts_in_its_zone()
        if in_its_zone and zone_named(self.timezone) is None:
            raise ValueError(
                f'{self.name}: timezone is a zone\'s name, as "Asia/Jerusalem" or "UTC", '
                f"got {self.timezone!r}"
            )
        if self._params_type is not None:
            params_from_typeddict(self._params_type, self.timezone)

        # Validate schedules (belt-and-suspenders: covers a subclass that sets
        # `schedules` dynamically rather than in the class namespace).
        _validate_schedules(self.schedules, self.name)

    @_Typing.hidden_from_mypy
    def define_source(self, runtime_params: P) -> "BaseSource | List[Any]":
        """
        Define the source to use based on runtime parameters.

        The source's ``split()`` decides how the work is divided into jobs.
        To own that splitting yourself, override :meth:`define_jobs` instead —
        implement one or the other, not both.

        Args:
            runtime_params: Parameters provided by the user at runtime

        Returns:
            A configured BaseSource instance

        Example:
            >>> def define_source(self, params):
            ...     if params.get("env") == "production":
            ...         return elastic_source(url="http://prod:9200", ...)
            ...     return mock_source(data=[...])
        """
        raise NotImplementedError(
            f"Pipeline '{self.name}' must implement define_source() or define_jobs()"
        )

    def _build_source(self, runtime_params: P) -> "BaseSource | List[Any]":
        """Call ``define_source`` (a PushPipeline's also takes the pushed records)."""
        source: "BaseSource | List[Any]" = self.define_source(runtime_params)
        return source

    def define_jobs(self, runtime_params: P) -> "BaseSource | Iterable[Any]":
        """
        Define how this pipeline's work is split into jobs.

        By default this delegates to :meth:`define_source` and lets the source's
        ``split()`` decide. Override it to own the splitting: return an iterable
        where each element is exactly one job — either a list of records (use
        :func:`reflowfy.chunk` to size them) or a ``BaseSource`` that splits
        itself. The two shapes can be mixed in one iterable.

        Runs on the manager, so keep it cheap. Records returned here travel
        inside the job message; for payloads near Kafka's 1MB limit, return
        sources that re-fetch worker-side instead.

        Jobs are consumed lazily, so ``yield`` instead of building a list when
        the plan is large: the manager writes each job to the database as it
        arrives and never holds the whole plan in memory.

        Every job runs with the execution's runtime_params. To give one job
        params of its own — which ID it covers, which shard, which tenant —
        wrap its records with :func:`reflowfy.job`; those keys are merged into
        that job's runtime_params and nothing else's.

        Args:
            runtime_params: Parameters provided by the user at runtime

        Returns:
            A BaseSource, or an iterable of jobs.

        Example:
            >>> def define_jobs(self, params):
            ...     rows = httpx.get(params["url"]).json()["items"]
            ...     return chunk(rows, size=params["job_size"])

        Example (streaming — millions of jobs, constant memory):
            >>> def define_jobs(self, params):
            ...     for row in stream_ids(params["query"]):
            ...         yield user_source(id=row.id)

        Example (per-job params):
            >>> def define_jobs(self, params):
            ...     for tenant in params["tenants"]:
            ...         yield job(rows_for(tenant), tenant=tenant)
        """
        source = self._build_source(runtime_params)
        refuse_unplannable(self.define_source, source)
        if isinstance(source, list):
            # Read as a plan, each element one job: a list of record dicts used to fail
            # with an error naming define_jobs, which the author never wrote.
            for item in source:
                if not (isinstance(item, (list, PlannedJob)) or hasattr(item, "split")):
                    raise TypeError(
                        f"{type(self).__name__}.define_source returned a list holding "
                        f"{type(item).__name__}; return a source. For records you already "
                        "have, return mock_source(data=records), or override define_jobs "
                        "and return chunk(records, size=N)."
                    )
        return source

    @abstractmethod
    def define_destination(
        self, records: List[Any], runtime_params: P
    ) -> "Destinations | Awaitable[Destinations]":
        """
        Define the destination to use based on post-transformation records and runtime params.

        This hook plans routing before record_rate_limit applies. It may see the entire
        job and run again on resume or after deduplication. Keep side effects out of
        it. Watch record_rate_sent for successful destination calls during paced sends.

        May be ``async def`` (awaited on the worker's loop); a regular def runs in a thread.
        A ``@destination(per_record=True)`` without options may be returned bare
        (``return route_by_region``) or called (``route_by_region()``). A list sends
        every record to each (``fan_out``), and may hold a ``@destination(per_record=True)``:
        ``return [route_by_region, pipeline_destination("enrich")]``.

        Args:
            records: Post-transformation records for the current job/batch
            runtime_params: Parameters provided by the user at runtime

        Returns:
            A configured destination, or a list of them (``Destinations``)

        Example:
            >>> def define_destination(self, records, params):
            ...     if len(records) > 1000:
            ...         return kafka_destination(topic="bulk-output")
            ...     return console_destination()
        """
        pass

    @abstractmethod
    def define_transformations(
        self, records: List[Any], runtime_params: P
    ) -> "Transformations | Awaitable[Transformations]":
        """
        Define list of transformations to apply based on records and runtime parameters.

        May be ``async def`` (awaited on the worker's loop); a regular def runs in a thread.

        Args:
            records: Current records for this job/batch (before transformations)
            runtime_params: Parameters provided by the user at runtime

        Returns:
            The steps to apply, in order: instances (``multiply(factor=2)``) or, for a
            decorated step without options, the decorated name itself (``add_tax``).

        Example:
            >>> def define_transformations(self, records, params):
            ...     transforms = [FilterActive()]
            ...     if len(records) > 1000:
            ...         transforms.append(ChunkLargePayloads())
            ...     if params.get("uppercase"):
            ...         transforms.append(UppercaseNames())
            ...     return transforms

        Note:
            This method is re-evaluated after each transformation is applied, so a
            transformation that adds a key to ``runtime_params`` can cause a later
            transformation to be appended to the returned list on the next pass.
            The list must be **append-only** with respect to growing
            ``runtime_params``: re-resolution may only grow the list. The ``records``
            argument is always the original pre-transformation records (it does not
            change between passes); only ``runtime_params`` changes. Already-applied
            transformations are never re-applied, and changes to earlier
            (already-applied) positions on a later pass are ignored.
        """
        pass

    def define_parameters(self) -> List[PipelineParameter]:
        """
        Define the parameters this pipeline accepts.

        Derived from the pipeline's params TypedDict when it declares one
        (``AbstractPipeline[MyParams]``) — that is the whole point of declaring
        it: the parameters are written down once, as types, and the validation,
        defaults and API schema follow from them.

        Override this method to declare them by hand instead; an override always
        wins over the derived list.

        Returns:
            List of PipelineParameter instances

        Example:
            >>> def define_parameters(self):
            ...     return [
            ...         PipelineParameter(
            ...             name="env",
            ...             description="Environment to use",
            ...             required=True,
            ...             choices=["dev", "staging", "production"]
            ...         ),
            ...         PipelineParameter(
            ...             name="uppercase",
            ...             description="Apply uppercase transformation",
            ...             param_type=bool,
            ...             default=False
            ...         ),
            ...     ]
        """
        if self._params_type is not None:
            return params_from_typeddict(self._params_type, self.timezone)
        return []

    @classmethod
    def counts_in_its_zone(cls) -> bool:
        """Whether ``timezone`` says anything here: a schedule or a ``datetime`` parameter is in
        it. Without one, an attribute of that name is the author's own."""
        if cls.schedules:
            return True
        # In UTC every default is right: only the types matter here.
        declared = params_from_typeddict(cls._params_type, "UTC") if cls._params_type else []
        return any(param.as_object and param.format == "datetime" for param in declared)

    def define_rate_limit(self, runtime_params: P) -> Optional[float]:
        """
        Define rate limit configuration based on runtime parameters.

        Override to provide dynamic rate limiting based on parameters.
        Default implementation returns the static rate_limit attribute.

        Args:
            runtime_params: Parameters provided by the user at runtime

        Returns:
            Jobs per minute (float) or None

        Example:
            >>> def define_rate_limit(self, params):
            ...     if params.get("env") == "production":
            ...         return 600  # 10 jobs/s for prod
            ...     return 6000  # 100 jobs/s for dev
        """
        return self.rate_limit

    def on_record_sent(
        self, record: Any, destination: str, runtime_params: P
    ) -> "None | Awaitable[None]":
        """Observe a successful write in a worker or a live CLI test (sync or async).

        Called per destination with its class name and the transformed record. Treat
        inputs as read-only. Requests may complete concurrently. Batches report after
        success. A job replay can report a write again. Keep this hook short and use
        it for observation only. A bounded queue drains before job completion.
        Errors never retry a write. A five-second timeout skips the remaining
        callbacks in this delivery. A timed-out synchronous thread may finish later.
        """

    def define_record_rate_limit(self, runtime_params: P) -> Optional[float]:
        """Records sent per minute for this run, every worker together (None: no limit).

        Override to choose it from the parameters; the default is the
        ``record_rate_limit`` attribute. Synchronous, like :meth:`define_rate_limit`.

        Example:
            >>> def define_record_rate_limit(self, params):
            ...     return 120 if params.get("env") == "production" else None
        """
        return self.record_rate_limit

    # Lifecycle hooks. Called once by the manager when the execution ends — not per job,
    # and never by `reflowfy test` (there is no execution). Each runs in a thread with
    # HOOK_TIMEOUT_SECONDS (60) to finish; an error or a timeout is logged and stored on
    # the execution (`hook_error`) and never changes its state. To start another
    # pipeline from one, call `reflowfy.reflow_manager.lifecycle.run_pipeline`.

    def on_execution_complete(self, summary: ExecutionSummary, runtime_params: P) -> None:
        """Called once when an execution of this pipeline has completed.

        Args:
            summary: Job and record counts, duration and the first errors.
            runtime_params: The execution's parameters (with defaults applied).
        """

    def on_execution_failed(self, summary: ExecutionSummary, runtime_params: P) -> None:
        """Called once when an execution of this pipeline has failed (a job failed, or
        the run was force-failed or abandoned while planning)."""

    def on_execution_cancelled(self, summary: ExecutionSummary, runtime_params: P) -> None:
        """Called once when an execution of this pipeline was cancelled."""

    def should_apply_transformation(
        self, transformation: "BaseTransformation", runtime_params: P, records: List[Any]
    ) -> "bool | Awaitable[bool]":
        """
        Determine if a transformation should be applied at runtime.

        Override to conditionally skip transformations based on runtime state. May be
        ``async def`` (awaited on the worker's loop); a regular def runs in a thread.
        Default implementation returns True (apply all transformations).

        Args:
            transformation: The transformation instance
            runtime_params: Runtime parameters
            records: Current batch of records

        Returns:
            True if transformation should be applied, False to skip
        """
        return True

    # =========================================================================
    # Utility Methods (not meant to be overridden)
    # =========================================================================

    def get_all_parameters(self) -> List[PipelineParameter]:
        """
        Every parameter this pipeline accepts.

        Defaults to :meth:`define_parameters`. Subclasses override this to add
        parameters the framework injects rather than the user declaring them —
        see :class:`~reflowfy.core.push_pipeline.PushPipeline`, which
        prepends the built-in ``records``. Validation, defaults and API metadata all
        read this, so an injected parameter behaves like a declared one.
        """
        return self.define_parameters()

    def undeclared_names(
        self, params: Mapping[str, Any], *, reserved_too: bool = False, exact: bool = False
    ) -> List[str]:
        """The keys of ``params`` this pipeline does not declare, in their order.

        A pipeline that declares parameters never reads another, so such a key is a typo
        that would run on the default. One that declares none takes any (it reads what it
        likes); reserved execution-context keys and ``_``-prefixed internal ones pass.

        Args:
            reserved_too: Name the reserved keys as well: ``/run`` tells its caller that
                theirs are ignored.
            exact: Only a parameter passes, also where the built-in ``records`` is the
                only one: a ``--param`` or a schedule's params, written by hand.
        """
        declared = {p.name for p in self.get_all_parameters()}  # a push's records too
        if not (declared if exact else self.define_parameters()):
            return []
        if exact:
            return [k for k in params if k not in declared]
        allowed = declared if reserved_too else declared | set(RuntimeParams.__annotations__)
        return [k for k in params if k not in allowed and not k.startswith("_")]

    def undeclared_params(self, params: Mapping[str, Any]) -> Optional[str]:
        """What to say about :meth:`undeclared_names`, or None when there are none:
        ``'regoin' (did you mean 'region'?)``."""
        unknown = sorted(self.undeclared_names(params))
        if not unknown:
            return None
        import difflib

        declared = {p.name for p in self.get_all_parameters()}
        hints = [
            f"{k!r} (did you mean {close[0]!r}?)" if close else repr(k)
            for k in unknown
            for close in [difflib.get_close_matches(k, sorted(declared), n=1)]
        ]
        return (
            f"not declared by {self.name}: {', '.join(hints)}; "
            f"it declares {', '.join(sorted(declared))}"
        )

    def validate_parameters(self, runtime_params: P) -> List[str]:
        """
        Validate runtime parameters against defined parameters.

        Args:
            runtime_params: Parameters to validate

        Returns:
            List of validation error messages (empty if valid)
        """
        errors: List[str] = []

        for param in self.get_all_parameters():
            if param.name in FRAMEWORK_KEYS:
                errors.append(reserved_parameter(param.name))
                continue
            value = runtime_params.get(param.name)
            error = param.problem(f"Parameter '{param.name}'") or param.validate(value)
            if error:
                errors.append(error)

        return errors

    def apply_defaults(self, runtime_params: P) -> P:
        """
        Apply default values to runtime parameters, and give each day as a ``date`` where it
        is declared so, and each moment in its parameter's ``timezone`` and ``text_format``.
        Every way to run a pipeline comes through here before it validates, some twice, and
        then through ``plain_moments``.

        Args:
            runtime_params: User-provided parameters

        Returns:
            The parameters as the hooks get them
        """
        result: Dict[str, Any] = dict(runtime_params)

        for param in self.get_all_parameters():
            if param.name not in result and param.default is not None:
                # A copy: a hook that changed its list in place changed the declared
                # default, and with it every later run of the process.
                result[param.name] = copy.deepcopy(param.default)
            if (param.as_object or param.timezone is not None) and param.name in result:
                result[param.name] = param.for_hooks(result[param.name])

        return cast(P, result)

    def get_transformation_names(self) -> List[str]:
        """
        Return list of all possible transformation names.

        Metadata only: the hook is called with no records and :meth:`describe_params`,
        which a real ``define_transformations`` may not handle, so a failure here means
        "not listable", not a broken pipeline. Read from the description worked out once
        per process (``_code_description``), so the hook runs, and a failure is logged,
        once.
        """
        return list(self._code_description["transformations"])

    def describe_params(self) -> P:
        """The params a description without a run hands the hooks: the parameters'
        defaults. The one place they are made, so the steps, the source and the destination
        are described from the same params (a PushPipeline adds an empty ``pushed_records``)."""
        return cast(P, plain_moments(cast(Any, self.apply_defaults(cast(P, {})))))

    def describe_steps(self) -> List[Dict[str, str]]:
        """Each step ``define_transformations`` lists with no records and
        :meth:`describe_params`: its name and how it runs (``sync``, ``async`` or
        ``per_record``, the modes the job's steps report). Metadata only, as
        :meth:`get_transformation_names`."""
        try:
            steps: List[Any] = call_hook_sync(
                self.define_transformations, [], self.describe_params()
            )
            return [{"name": str(step.name), "mode": _step_mode(step)} for step in steps]
        except Exception as exc:
            self._not_describable("steps", exc)
            return []

    def _own_end_hooks(self) -> List[str]:
        """The end-of-run hooks the pipeline defines (of ``on_execution_complete`` /
        ``_failed`` / ``_cancelled``): the manager marks every ended run's hook as fired,
        also where there was none to call."""
        return [hook for hook in END_HOOKS if overrides(self, hook)]

    def has_end_hook(self) -> bool:
        """Whether the pipeline defines any end-of-run hook of its own."""
        return bool(self._own_end_hooks())

    def describe_source(self) -> Optional[Dict[str, Any]]:
        """The source ``define_source`` builds from the parameters' defaults, as
        ``BaseSource.describe`` shows it; None when that cannot be built without a run
        (a required parameter, ``define_jobs`` instead). Metadata only: nothing is
        fetched, and a failure means "not describable", not a broken pipeline. It runs once
        per process (see ``_code_description``), so a ``define_source`` that connects or
        reads a secret at build time does so there too."""
        try:
            source: Any = self._build_source(self.describe_params())
        except Exception as exc:
            self._not_describable("source", exc)
            return None
        if isinstance(source, list):
            return {"type": "list", "config": {"records": f"{len(cast(List[Any], source))} items"}}
        describe = getattr(source, "describe", None)
        if not callable(describe):
            return None
        try:
            # A custom source's own describe (or a config that is not a dict) can raise
            # too: that is "not describable" as well, not a 500 for the whole list.
            described: Any = describe()
        except Exception as exc:
            self._not_describable("source", exc)
            return None
        # What /pipelines promises (contracts.SourceInfo): a type, and settings as a dict.
        returned = type(cast(object, described)).__name__
        shape: Dict[str, Any] = (
            cast(Dict[str, Any], described) if isinstance(described, dict) else {}
        )
        if not isinstance(shape.get("type"), str) or not isinstance(
            shape.get("config"), (dict, type(None))
        ):
            self._not_describable(
                "source",
                TypeError(f"describe() returned {returned}, not a type and config"),
            )
            return None
        return shape

    def describe_destination(self) -> Optional[Dict[str, Any]]:
        """The classes ``define_destination`` returns with no records and the defaults
        (one, a list, or a bare per-record class); None when it needs a run. Metadata
        only, as :meth:`describe_source`: nothing is sent."""
        try:
            returned: Any = call_hook_sync(self.define_destination, [], self.describe_params())
        except Exception as exc:
            self._not_describable("destination", exc)
            return None
        items: List[Any] = (
            list(cast(List[Any], returned)) if isinstance(returned, (list, tuple)) else [returned]
        )
        names = [
            item.__name__ if isinstance(item, type) else type(item).__name__
            for item in items
            if item is not None
        ]
        return {"type": ", ".join(names)} if names else None

    def get_runtime_parameters(self) -> List[str]:
        """The names of the pipeline's parameters."""
        return [p.name for p in self.get_all_parameters()]

    # Params the execution receives but no single job does (see ResolvedPlan).
    execution_only_params: Tuple[str, ...] = ()

    def resolve(self, runtime_params: P) -> ResolvedPlan:
        """Validate ``runtime_params``, apply defaults and call ``define_jobs``.

        Returns the plan as a value and stores nothing on the pipeline, so the one
        registered instance can plan any number of executions at once.

        Raises:
            ValueError: the params are invalid.
        """
        # The caller's values are data: one a hook puts into a query is not a template.
        params = cast(P, literal_params(self, cast(Any, self.apply_defaults(runtime_params))))
        errors = self.validate_parameters(params)
        if errors:
            raise ValueError(f"Invalid parameters: {'; '.join(errors)}")
        params = cast(P, plain_moments(cast(Any, params)))

        with pipeline_step("define_jobs", self.name):
            jobs = refuse_unplannable(self.define_jobs, self.define_jobs(params))
        return ResolvedPlan(
            params=cast(Dict[str, Any], params),
            jobs=jobs,
            execution_only=self.execution_only_params,
        )

    @property
    def is_scheduled(self) -> bool:
        """Return True if this pipeline has any cron schedules configured."""
        return bool(self.schedules)

    def _not_describable(self, part: str, exc: Exception) -> None:
        """Log why the console shows ``part`` as "needs a run": it is worked out once per
        process, so this is the one place the reason is said. The type, not the message
        (it can hold a parameter's value)."""
        logger.info(
            "%s: %s not described without a run (%s)",
            self.name,
            part,
            type(exc).__name__,
            extra={
                "event": "pipeline_not_describable",
                "pipeline_name": self.name,
                "part": part,
                "error_type": type(exc).__name__,
            },
        )

    def _describe_lock(self) -> "threading.RLock":
        """This pipeline's describe lock, one per instance: a pipeline whose hook hangs
        holds up its own description only, not every other pipeline's."""
        with _DESCRIBE_LOCKS_LOCK:
            lock: "threading.RLock" = vars(self).setdefault("_describe_lock_", threading.RLock())
            return lock

    @property
    def _code_description(self) -> Dict[str, Any]:
        """The steps, source and destination the pipeline's code builds from its defaults,
        worked out once per process.

        They are read by calling the pipeline's own hooks, which may connect or read a
        secret, and depend only on the code and the defaults. Every ``GET /pipelines`` used
        to call them again, for every pipeline, each time the console polled. Not
        per-execution state: nothing a run does changes it (see ``resolve``). A hook that
        fails here (one that connects while it builds) is not asked again either: the part
        it describes stays None ("needs a run") until the next start, and
        ``pipeline_not_describable`` says why. Under the pipeline's lock: the pipeline routes
        run in a threadpool, and the console's first requests to a new process arrive
        together.
        """
        instance: Dict[str, Any] = vars(self)
        with self._describe_lock():
            described: Optional[Dict[str, Any]] = instance.get("_described")
            if described is None:
                steps = self.describe_steps()  # define_transformations once, not per field
                described = instance["_described"] = {
                    "transformations": [step["name"] for step in steps],
                    # The same steps with how each runs, and what the run reads and writes
                    # (None when it cannot be told without a run).
                    "steps": steps,
                    "source": self.describe_source(),
                    "destination": self.describe_destination(),
                }
            return described

    def to_dict(self) -> Dict[str, Any]:
        """Serialize pipeline metadata for API responses.

        ``config`` and each schedule's ``params`` are redacted: they can hold credentials, and
        this is what ``GET /pipelines`` hands out. ``description`` is the class attribute
        Swagger shows, None when unset.
        """
        return {
            "name": self.name,
            "description": self.description or None,
            "parameters": [p.to_dict() for p in self.get_all_parameters()],
            "rate_limit": self.rate_limit,
            "record_rate_limit": self.record_rate_limit,
            # The attributes above are then not what a run gets: that depends on its params.
            "computes_rate_limit": overrides(self, "define_rate_limit"),
            "computes_record_rate_limit": overrides(self, "define_record_rate_limit"),
            "config": redact_config(self.config),
            **copy.deepcopy(self._code_description),
            "has_end_hook": self.has_end_hook(),
            "end_hooks": self._own_end_hooks(),
            "enable_duplicate_records": self.enable_duplicate_records,
            "job_retry": self.job_retry.to_dict() if self.job_retry is not None else None,
            "dedup_key": (
                self.dedup_key
                if self.dedup_key is None or isinstance(self.dedup_key, str)
                else "<callable>"
            ),
            # Served by GET /pipelines/{name}: /schedules masked these params, this did not.
            "schedules": [
                {
                    "name": r.name,
                    "cron": r.cron,
                    "timezone": self.timezone,
                    "params": redact_config(r.params),
                }
                for r in self.schedules
            ],
            "is_scheduled": self.is_scheduled,
        }

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}(name='{self.name}')"


# Held only while a pipeline's own describe lock is made (AbstractPipeline._describe_lock).
_DESCRIBE_LOCKS_LOCK = threading.Lock()

#: The end-of-run hooks, of a run that completed, failed and was cancelled.
END_HOOKS = ("on_execution_complete", "on_execution_failed", "on_execution_cancelled")


def overrides(pipeline: Any, hook: str) -> bool:
    """Whether the class of ``pipeline`` has a ``hook`` of its own in place of
    AbstractPipeline's default. Any object will do: one without the hook has none."""
    own = getattr(cast(object, type(pipeline)), hook, None)
    return own is not None and own is not getattr(AbstractPipeline, hook)


def _step_mode(step: Any) -> str:
    """How a listed step runs, by what it implements (``core`` imports no
    transformation class): the job's ``AppliedStep.mode`` values."""
    if callable(getattr(step, "apply_records", None)):
        return StepMode.PER_RECORD
    if callable(getattr(step, "apply_async", None)):
        return StepMode.ASYNC
    return StepMode.SYNC
