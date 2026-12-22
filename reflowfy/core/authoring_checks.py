"""Mistakes in a pipeline's code that Python accepts, said in the author's own terms.

A hook that forgot its ``return``, a setting or hook name with a typo, a pipeline class
with no ``name``: each used to be silent, or to fail later inside the framework with an
error naming code the author never wrote. A type checker finds most of them first
(``reflowfy init`` turns one on); these checks are for the rest.
"""

import inspect
import os
import sys
import types
from difflib import SequenceMatcher
from traceback import FrameSummary, extract_tb
from typing import Any, Dict, Iterator, List, Mapping, Optional

#: How alike a name must be to a framework one to be its misspelling: ``ratelimit`` and
#: ``rate_limt`` are, ``max_rate_limit`` and ``my_rate_limit`` are names of their own.
_ALIKE = 0.9
#: Short, everyday words: ``configs`` or ``names`` is far more likely the author's own.
_NOT_COMPARED = frozenset({"name", "description", "config"})


class HookResultError(TypeError):
    """A pipeline hook returned something the framework cannot use.

    A ``TypeError``, so ``job_retry`` never retries it. ``frame`` is the hook's own
    definition: the traceback holds only framework frames, since the hook had returned.
    """

    def __init__(self, message: str, hook: Any = None) -> None:
        super().__init__(message)
        code = getattr(hook, "__code__", None)
        self.frame: Optional[FrameSummary] = (
            FrameSummary(code.co_filename, code.co_firstlineno, code.co_name) if code else None
        )


def refuse_none(hook: Any, returned: Any, hint: str = "") -> Any:
    """What ``hook`` returned, or :class:`HookResultError` for the None of a forgotten ``return``."""
    if returned is None:
        name = getattr(hook, "__qualname__", None) or "define_transformations"
        raise HookResultError(f"{name} returned None (did it forget `return`?{hint})", hook)
    return returned


def _framework_names(cls: type) -> Dict[str, bool]:
    """The public settings and hooks reflowfy itself defines for ``cls``: name -> is a hook."""
    found: Dict[str, bool] = {}
    for base in cls.__mro__:
        if base.__module__.startswith("reflowfy."):
            for name in {**vars(base), **base.__dict__.get("__annotations__", {})}:
                if not name.startswith("_") and name not in _NOT_COMPARED:
                    found[name] = isinstance(vars(base).get(name), types.FunctionType)
    return found


def _closest(name: str, names: List[str]) -> Optional[str]:
    scored = [(SequenceMatcher(None, name, known).ratio(), known) for known in names]
    ratio, known = max(scored, default=(0.0, ""))
    return known if ratio >= _ALIKE else None


def misspelled_names(cls: type, own: Optional[Mapping[str, Any]] = None) -> Dict[str, str]:
    """Names the author gave ``cls`` that look like a framework one: written -> meant.

    ``own`` holds what the instance set in ``__init__``. A name is left alone when the
    class also sets the framework's (``rate_limit`` beside ``rate_limits``), starts with
    ``_``, or is of the other kind (a method named like a setting).
    """
    known = _framework_names(cls)
    written: Dict[str, Any] = dict(own or {})
    for base in cls.__mro__:
        if base is not object and not base.__module__.startswith("reflowfy."):
            written = {**vars(base), **written}
    found: Dict[str, str] = {}
    for name, value in written.items():
        if name.startswith("_") or name in known or name in _NOT_COMPARED:
            continue
        is_hook = isinstance(value, types.FunctionType)
        candidates = [k for k, hook in known.items() if hook == is_hook and k not in written]
        meant = _closest(name, candidates)
        if meant is not None:
            found[name] = meant
    return found


def misspellings(pipeline: Any) -> List[str]:
    """Each setting or hook of ``pipeline`` that is a typo of reflowfy's, as a line to show."""
    return [
        f"{type(pipeline).__name__}.{written} has no effect; did you mean {meant}? "
        "(if it is a name of your own, start it with _)"
        for written, meant in sorted(misspelled_names(type(pipeline), vars(pipeline)).items())
    ]


def misspelling_problems() -> List[str]:
    """Every registered pipeline's :func:`misspellings`, each naming its pipeline."""
    from reflowfy.core.registry import pipeline_registry

    return [
        f"pipeline '{pipeline.name}': {line}"
        for pipeline in sorted(pipeline_registry.list_all(), key=lambda p: p.name)
        for line in misspellings(pipeline)
    ]


def missing_hooks_error(cls: type) -> Optional[TypeError]:
    """Why an abstract ``cls`` cannot be a pipeline; None when it implements every hook.

    Python's own "Can't instantiate abstract class P without an implementation for
    abstract method …" says neither the file nor that a misspelled one is there.
    """
    missing: List[str] = sorted(getattr(cls, "__abstractmethods__", frozenset()))
    if not missing:
        return None
    text = f"{cls.__name__} ({source_file(cls)}) does not implement {' or '.join(missing)}"
    if missing == ["define_transformations"]:
        text += " (return [] for no steps)"
    for name, meant in sorted(misspelled_names(cls).items()):
        if meant in missing:
            text += f"; {name} looks like a misspelling of {meant}"
    return TypeError(text)


def source_file(cls: type) -> str:
    """The file a class is written in, relative to the project when it is inside it."""
    path: Optional[str] = getattr(sys.modules.get(cls.__module__), "__file__", None)
    if not path:
        return cls.__module__
    relative = os.path.relpath(path)
    return path if relative.startswith("..") else relative


def import_failure(exc: BaseException, path: str) -> str:
    """``"Type: message (line N)"`` for a component file that raised on import.

    The line is the last one of the project's own code: the traceback around it is
    importlib's. A ``SyntaxError`` already names its line.
    """
    text = f"{type(exc).__name__}: {exc}"
    if isinstance(exc, SyntaxError):
        return text
    own = [
        frame
        for frame in extract_tb(exc.__traceback__)
        if frame.filename == path or _in_project(frame.filename)
    ]
    if not own:
        return text
    last = own[-1]
    where = "" if last.filename == path else f"{os.path.relpath(last.filename)}, "
    return f"{text} ({where}line {last.lineno})"


def _in_project(filename: str) -> bool:
    inside = os.path.abspath(filename).startswith(os.getcwd() + os.sep)
    return inside and "site-packages" not in filename and not filename.startswith("<")


def _subclasses(cls: type) -> Iterator[type]:
    for sub in cls.__subclasses__():
        yield sub
        yield from _subclasses(sub)


def unnamed_pipelines(packages: List[str]) -> List[str]:
    """Pipeline classes in ``packages`` that are not registered for want of a ``name``.

    A class another one extends is a shared base, and one missing a hook is unfinished
    or a base: neither is reported.
    """
    from reflowfy.core.abstract_pipeline import AbstractPipeline

    found: List[str] = []
    for cls in _subclasses(AbstractPipeline):
        module = sys.modules.get(cls.__module__)
        if (
            any(cls.__module__.startswith(f"{p}.") for p in packages)
            and getattr(module, cls.__name__, None) is cls  # not one an earlier import left
            and not vars(cls).get("name")
            and not cls.__subclasses__()
            and not inspect.isabstract(cls)
        ):
            found.append(
                f"{source_file(cls)}: pipeline class {cls.__name__} has no name of its own, "
                f'so it is not registered; add name = "..." to it'
            )
    return sorted(found)
