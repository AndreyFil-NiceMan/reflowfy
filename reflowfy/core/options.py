"""Options of a decorated per-job or per-record function, checked when the step is built.

``@transformation`` and ``@destination(per_record=True)`` turn a
function ``(records_or_record, runtime_params, **options)`` into a class whose
constructor takes the options. They are bound against the function's signature right
there, so a typo or a missing option fails where the step is built
(``define_transformations`` / ``define_destination``), not mid-job.
"""

import difflib
import inspect
from typing import Any, Callable, Dict, List


def option_binder(func: Callable[..., Any], owner: str) -> Callable[[Dict[str, Any]], None]:
    """A checker raising ``TypeError`` (naming ``owner``) for options ``func`` does not take.

    The signature is read once, here; two placeholders stand for the two leading
    positional parameters.
    """
    signature = inspect.signature(func)
    # "transformation 'x' (x)" printed the name twice when the function names the step.
    who = owner if repr(func.__name__) in owner else f"{owner} ({func.__name__})"
    params = list(signature.parameters.values())
    positional = [p for p in params if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)]
    if len(positional) < 2 and not any(p.kind is p.VAR_POSITIONAL for p in params):
        # Called with (records, runtime_params): the failure used to come at the first
        # call, as "too many positional arguments; it takes no options".
        raise TypeError(
            f"{who} must take the record(s) and runtime_params as its "
            f"first two parameters; it takes {len(positional)} positional parameter(s)"
        )
    names = [
        p.name
        for p in list(signature.parameters.values())[2:]
        if p.kind in (p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY)
    ]

    def bind(options: Dict[str, Any]) -> None:
        try:
            signature.bind(None, None, **options)
        except TypeError as exc:
            hint = _suggestions(options, names)
            raise TypeError(f"{who}: {exc}{hint}") from None

    return bind


def _suggestions(options: Dict[str, Any], names: List[str]) -> str:
    """``"; did you mean 'factor'?"`` for each option given that is close to a real one."""
    hints = [
        f"{given!r} → {close[0]!r}"
        for given in options
        if given not in names
        for close in [difflib.get_close_matches(given, names, n=1)]
        if close
    ]
    if not hints:
        return f"; it takes {', '.join(names)}" if names else "; it takes no options"
    return f"; did you mean {', '.join(hints)}?"
