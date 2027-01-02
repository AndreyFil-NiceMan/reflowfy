"""Mistakes in a pipeline's code that Python accepts, said in the author's own terms.

A hook that forgot its ``return``, a setting or hook name with a typo, a pipeline class
with no ``name``: each used to be silent, or to fail later inside the framework with an
error naming code the author never wrote. A type checker finds most of them first
(``reflowfy init`` turns one on); these checks are for the rest.
"""

import ast
import inspect
import linecache
import os
import sys
import types
from difflib import SequenceMatcher
from functools import lru_cache
from pathlib import Path
from traceback import FrameSummary, extract_tb
from typing import Any, Callable, Dict, Iterator, List, Mapping, Optional, Set

from reflowfy.core.secrets import mask_url_passwords_in_text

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
        code = getattr(inspect.unwrap(hook) if callable(hook) else None, "__code__", None)
        self.frame: Optional[FrameSummary] = (
            FrameSummary(code.co_filename, _def_line(code), code.co_name) if code else None
        )


def _def_line(code: types.CodeType) -> int:
    """The ``def`` line of a function: ``co_firstlineno`` is its first decorator's."""
    first = code.co_firstlineno
    if linecache.getline(code.co_filename, first).lstrip().startswith("@"):
        below = enumerate(linecache.getlines(code.co_filename)[first:], first + 1)
        defs = (n for n, line in below if line.lstrip().startswith(("def ", "async def ")))
        return next(defs, first)
    return first


def refuse_none(hook: Any, returned: Any, hint: str = "") -> Any:
    """What ``hook`` returned, or :class:`HookResultError` for the None of a forgotten ``return``."""
    if returned is None:
        raise HookResultError(
            f"{_hook_name(hook)} returned None (did it forget `return`?{hint})", hook
        )
    return returned


def _hook_name(hook: Any) -> str:
    if isinstance(hook, str):
        return hook
    return getattr(hook, "__qualname__", None) or "define_transformations"


def refuse_unusable(hook: Any, returned: object, usable: bool, expected: str) -> None:
    """:class:`HookResultError` unless ``usable``: what the framework goes on to call is
    there, whatever its class."""
    if not usable:
        kind = type(returned).__name__
        raise HookResultError(f"{_hook_name(hook)} returned {kind}; it returns {expected}", hook)


# Iterable (a str even has a `split`), but never a plan.
_NOT_A_PLAN = (str, bytes, dict)


def refuse_unplannable(hook: Any, returned: Any) -> Any:
    """What ``define_source`` / ``define_jobs`` returned, or :class:`HookResultError` when
    it is no source, ``job(...)`` or iterable of jobs."""
    value: object = refuse_none(hook, returned)
    readable = any(hasattr(value, name) for name in ("fetch", "split", "source", "__iter__"))
    refuse_unusable(
        hook,
        value,
        readable and not isinstance(value, _NOT_A_PLAN),
        "a source, or (define_jobs) an iterable of jobs",
    )
    return returned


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


def takes_pushed_records(define_source: Callable[..., Any]) -> bool:
    """Whether a PushPipeline's ``define_source`` is ``(records, runtime_params)``, not the
    form up to 1.2.0, ``(runtime_params)``. One that can be called with a single argument
    (its second has a default) is told by the name of the first."""
    if not takes(define_source, 1):
        return True
    return next(iter(inspect.signature(define_source).parameters)) == "records"


def check_signatures(pipeline: object) -> None:
    """Raise ``TypeError`` for a hook the framework could not call.

    It used to surface at the first call: every job failed, and an end-of-run hook's
    error was only stored on the finished execution (``hook_error``).
    """
    cls = type(pipeline)
    for hook, count in HOOK_ARGUMENTS.items():
        base = next(
            c for c in cls.__mro__ if c.__module__.startswith("reflowfy.") and hook in vars(c)
        )
        names = list(inspect.signature(getattr(base, hook)).parameters)
        own = len(names) - 1  # a PushPipeline's define_source takes the pushed records too
        given = getattr(pipeline, hook)
        if takes(given, own) or (own != count and not takes_pushed_records(given)):
            continue
        raise TypeError(
            f"{cls.__name__}.{hook} cannot be called with {own} argument(s): it must be "
            f"def {hook}({', '.join(names)})"
        )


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


def _shortened(name: str, settings: List[str]) -> Optional[str]:
    """The setting that starts with the words of ``name``: ``enable_duplicates`` leaves the last
    one out of ``enable_duplicate_records``. One word alone (``record``) is the author's own."""
    words = _words(name)
    longer = [known for known in settings if _words(known)[: len(words)] == words]
    return min(longer, key=len, default=None) if len(words) > 1 else None


def _words(name: str) -> List[str]:
    return [word.rstrip("s") for word in name.split("_")]


def misspelled_names(cls: type, own: Optional[Mapping[str, Any]] = None) -> Dict[str, str]:
    """Names the author gave ``cls`` that look like a framework one: written -> meant.

    ``own`` holds what the instance set in ``__init__``. A name is left alone when the
    class also sets the framework's (``rate_limit`` beside ``rate_limits``), when the
    project's code reads it (``self.rate_limits["eu"]``: it has an effect),
    when it starts with ``_``, or is of the other kind (a method named like a setting).
    """
    known = _framework_names(cls)
    in_its_zone = getattr(cls, "counts_in_its_zone", None)
    if in_its_zone is not None and not in_its_zone():
        known.pop("timezone", None)  # nothing reads it: `time_zone` is the author's own
    written: Dict[str, Any] = dict(own or {})
    for base in cls.__mro__:
        if base is not object and not base.__module__.startswith("reflowfy."):
            written = {**vars(base), **written}
    found: Dict[str, str] = {}
    for name, value in written.items():
        if name.startswith("_") or name in known or name in _NOT_COMPARED:
            continue
        is_hook = isinstance(value, types.FunctionType)
        same_kind = [k for k, hook in known.items() if hook == is_hook]
        meant = _closest(name, [k for k in same_kind if k not in written])
        if meant is None and not is_hook:  # an author's helper method may well be `get_all`
            # Among all of them: with `record_rate_limit` set, `record_rate` means no other.
            meant = _shortened(name, same_kind)
        if meant is not None and meant not in written and not _reads(cls, name):
            found[name] = meant
    return found


def _reads(cls: type, name: str) -> bool:
    """Whether the project's code uses ``name`` somewhere: then it is the author's own.

    Read from the source, not the objects: a step that reads ``Orders.rate_limits``, a
    class body or a cached property leave no plain function to look into.
    """
    files = {f for f in loaded_files() if _in_project(f)}
    for base in _authors_classes(cls):
        files |= _source_files(base)
    return any(name in _names_read(path) for path in files)


def loaded_files() -> Set[str]:
    """The files of the modules imported so far."""
    modules: List[object] = list(sys.modules.values())  # a program may put anything there
    return {str(m.__dict__.get("__file__")) for m in modules if type(m) is types.ModuleType}


def _authors_classes(cls: type) -> List[type]:
    return [
        base
        for base in cls.__mro__
        if type(sys.modules.get(base.__module__)) is types.ModuleType
        and base is not object
        and not base.__module__.startswith("reflowfy.")
    ]


def _source_files(cls: type) -> Set[str]:
    """The class's file and those it may import beside it, loaded yet or not: a hook can
    import its helper when it runs. For a package from
    elsewhere (installed, shared), that package alone."""
    file = str(vars(sys.modules[cls.__module__]).get("__file__"))
    package = cls.__module__.split(".")
    parts = Path(file).parent.parts if file.endswith("__init__.py") else Path(file[:-3]).parts
    # A file loaded by its path, or a module that is not where its name says (collections.abc).
    if len(package) == 1 or list(parts[-len(package) :]) != package:
        return {file}
    root = Path(*parts[: len(parts) - len(package) + 1])  # the top-level package
    if _in_project(str(root)):
        root = root.parent  # src/, which holds pipelines/
    found = {file}
    for folder, inner, names in os.walk(root):
        inner[:] = [d for d in inner if not d.startswith(".") and d not in _NOT_SOURCE]
        found |= {os.path.join(folder, name) for name in names if name.endswith(".py")}
    return found


#: Folders of a project that hold other people's code.
_NOT_SOURCE = frozenset({"venv", "node_modules", "site-packages", "__pycache__"})


@lru_cache(maxsize=None)  # several pipelines, or names, ask about the same files
def _names_read(path: str) -> Set[str]:
    """Every name, attribute and string a file loads (``getattr(self, "x")``); not the ones
    it only sets (``self.ratelimit = 5``)."""
    try:
        with open(path, "rb") as source:
            tree = ast.parse(source.read())
    except (OSError, SyntaxError, ValueError):  # a .so, or a file gone since the import
        return set()
    found: Set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
            found.add(node.id)
        elif isinstance(node, ast.Attribute) and isinstance(node.ctx, ast.Load):
            found.add(node.attr)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            found.add(node.value)
    return found


def misspellings(pipeline: object) -> List[str]:
    """Each setting or hook of ``pipeline`` that is a typo of reflowfy's, as a line to show."""
    cls = type(pipeline)
    return [
        f"{cls.__name__}.{written} has no effect; did you mean {meant}? "
        "(if it is a name of your own, start it with _)"
        for written, meant in sorted(misspelled_names(cls, vars(pipeline)).items())
    ]


def misspelling_problems() -> List[str]:
    """Every registered pipeline's :func:`misspellings`, each naming its pipeline."""
    from reflowfy.core.registry import pipeline_registry

    return [
        f"pipeline '{pipeline.name}': {line}"
        for pipeline in sorted(pipeline_registry.list_all(), key=lambda p: str(p.name))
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


def declared_at(declaration: Any) -> str:
    """Where a class or function is written: ``module.QualName``. Two with one place are the
    same code run again: a module imported twice, a declaration inside a hook."""
    return f"{declaration.__module__}.{declaration.__qualname__}"


def source_file(cls: type) -> str:
    """The file a class is written in, relative to the project when it is inside it."""
    path: Optional[str] = getattr(sys.modules.get(cls.__module__), "__file__", None)
    if not path:
        return cls.__module__
    return _shown(path)


def _shown(path: str) -> str:
    here = os.getcwd() + os.sep
    return path[len(here) :] if path.startswith(here) else path


def failure_reason(exc: BaseException, path: str = "") -> str:
    """``"Type: message (line N)"`` for a file or pipeline of the project that raised.

    The line is the last one of the project's own code, named with its file unless that is
    ``path``: the traceback around it is importlib's or reflowfy's. A ``SyntaxError``
    already names its line. The password of a URL the message quotes is masked.
    """
    text = mask_url_passwords_in_text(f"{type(exc).__name__}: {exc}") or ""
    if isinstance(exc, SyntaxError):
        return text
    own = [
        f for f in extract_tb(exc.__traceback__) if f.filename == path or _in_project(f.filename)
    ]
    if not own:
        return text
    last = own[-1]
    where = "" if last.filename == path else f"{_shown(last.filename)}, "
    return f"{text} ({where}line {last.lineno})"


#: reflowfy's own folder: inside the project when it runs from a checkout.
_FRAMEWORK = os.path.dirname(os.path.dirname(os.path.abspath(__file__))) + os.sep


def _in_project(filename: str) -> bool:
    inside = filename.startswith(os.getcwd() + os.sep)
    return inside and "site-packages" not in filename and not filename.startswith(_FRAMEWORK)


def _subclasses(cls: type) -> Iterator[type]:
    for sub in cls.__subclasses__():
        yield sub
        yield from _subclasses(sub)


def unnamed_pipelines(packages: List[str]) -> List[str]:
    """Pipeline classes in ``packages`` that are not registered for want of a ``name``.

    A class another one extends is a shared base, one named ``_Like`` this is marked as
    one, and one missing a hook is unfinished or a base: none is reported.
    """
    from reflowfy.core.abstract_pipeline import AbstractPipeline
    from reflowfy.core.registry import pipeline_registry

    registered = {type(pipeline) for pipeline in pipeline_registry.list_all()}
    found: List[str] = []
    for cls in _subclasses(AbstractPipeline):
        module = sys.modules.get(cls.__module__)
        if (
            any(f"{cls.__module__}.".startswith(f"{p}.") for p in packages)
            and getattr(module, cls.__name__, None) is cls  # not one an earlier import left
            and not vars(cls).get("name")
            and not cls.__name__.startswith("_")
            and cls not in registered  # by hand, with a name of the instance
            and not cls.__subclasses__()
            and not inspect.isabstract(cls)
        ):
            found.append(
                f"{source_file(cls)}: pipeline class {cls.__name__} has no name of its own, "
                f'so it is not registered; add name = "..." to it '
                "(or start the class's name with _ if it is a base for others)"
            )
    return sorted(found)
