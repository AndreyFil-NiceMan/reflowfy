"""What a pipeline class and its hooks must look like, checked where each is read.

Three checks, so a mistake is reported by its hook and pipeline rather than by whatever
broke on it later: what a hook returned (:func:`check_returned`), the parameters a hook
takes (:func:`check_signatures`) and a class attribute reflowfy never reads
(:func:`misspelt_attributes`).
"""

import difflib
import inspect
from typing import Any, Callable, Dict, List, Tuple, cast

from reflowfy.core.exceptions import HookReturnError
from reflowfy.core.planning import PlannedJob

#: How many arguments the framework calls each hook with (``self`` not counted).
HOOK_ARGUMENTS: Dict[str, int] = {
    "define_source": 1,
    "define_jobs": 1,
    "define_transformations": 2,
    "define_destination": 2,
    "define_parameters": 0,
    "define_rate_limit": 1,
    "define_record_rate_limit": 1,
    "should_apply_transformation": 3,
    "on_record_sent": 3,
    "on_execution_complete": 2,
    "on_execution_failed": 2,
    "on_execution_cancelled": 2,
}


# Iterable (a str even has a `split`), but never a plan.
_NOT_A_PLAN: Tuple[type, ...] = (str, bytes, dict)


# ----- what a hook returned ----------------------------------------------------------


def describe_returned(value: object) -> str:
    """``returned None (did it forget `return`?)``, or ``returned str``."""
    if value is None:
        return "returned None (did it forget `return`?)"
    return f"returned {type(value).__name__}"


def check_returned(pipeline: Any, hook: str, value: object, ok: bool, expected: str) -> None:
    """Raise :class:`HookReturnError`, naming the hook and the pipeline, unless ``ok``.

    ``pipeline`` is a pipeline or its name. ``ok`` is duck-typed by every caller: what the
    framework goes on to call, never a base class.
    """
    if ok:
        return
    name = pipeline if isinstance(pipeline, str) else getattr(pipeline, "name", "<unknown>")
    raise HookReturnError(
        f"{hook} of pipeline '{name}' {describe_returned(value)}; it returns {expected}"
    )


def check_plan(pipeline: Any, hook: str, value: object) -> None:
    """``define_source`` / ``define_jobs`` returned something the planner can read.

    A source (``fetch`` or ``split``), a ``job(...)``, or an iterable of jobs.
    """
    ok = not isinstance(value, _NOT_A_PLAN) and (
        isinstance(value, PlannedJob)
        or hasattr(value, "__iter__")
        or any(callable(getattr(value, name, None)) for name in ("fetch", "split"))
    )
    expected = "a source" if hook == "define_source" else "a source or an iterable of jobs"
    check_returned(pipeline, hook, value, ok, expected)


# ----- the parameters a hook takes ---------------------------------------------------


def takes(function: Callable[..., Any], count: int) -> bool:
    """Whether ``function`` can be called with ``count`` positional arguments."""
    try:
        signature = inspect.signature(function)
    except ValueError:  # a builtin without a readable signature (``max``)
        return True
    try:
        signature.bind(*[None] * count)
    except TypeError:
        return False
    return True


def check_signatures(pipeline: Any, base: type) -> None:
    """Raise ``TypeError`` for a hook the framework could not call.

    It used to surface at the first call: every job failed, and an end-of-run hook's
    error was only stored on the finished execution (``hook_error``).
    """
    cls = type(cast(object, pipeline))
    for hook, count in HOOK_ARGUMENTS.items():
        if getattr(cls, hook) is getattr(base, hook) or takes(getattr(pipeline, hook), count):
            continue
        names = list(inspect.signature(getattr(base, hook)).parameters)
        raise TypeError(
            f"{cls.__name__}.{hook} cannot be called with {count} argument(s): it must be "
            f"def {hook}({', '.join(names)})"
        )


# ----- class attributes nothing reads ------------------------------------------------

# "job_retries" / "job_retry" is 0.8; no pipeline of this repository has a name this
# close to a setting it does not mean.
_CLOSE = 0.8


def misspelt_attributes(cls: type) -> List[str]:
    """One line per attribute of a pipeline class that looks like a misspelt setting or hook.

    ``rate_limits = 5`` or ``enable_duplicate_record = False`` was ignored in silence. Only
    a guess: the attribute may be the author's own, so it is a warning, never an error. A
    class that also sets the real name is taken to mean both.
    """
    framework = [c for c in cls.__mro__ if c.__module__.partition(".")[0] == "reflowfy"]
    own = [c for c in cls.__mro__ if c not in framework and c.__module__ != "typing"]
    known = {name for c in framework for name in vars(c) if not name.startswith("_")}
    set_by_author = {name for c in own for name in vars(c)}
    lines: List[str] = []
    for owner in own:
        for name in vars(owner):
            if name.startswith("_") or name in known:
                continue
            close = difflib.get_close_matches(name, sorted(known - set_by_author), 1, _CLOSE)
            if close:
                lines.append(
                    f"{owner.__name__}.{name} is not read by reflowfy; "
                    f"did you mean {close[0]!r}?"
                )
    return lines
