"""The console's "never retried" badge goes by the names in ``ui/src/lib/errorTypes.ts``; what is
retried goes by class (``core/job_retry.py``). The two must name the same errors."""

import importlib
import pathlib
import pkgutil
import re
from typing import Iterator, Type

import reflowfy
from reflowfy.core.job_retry import default_never_retry

CONSOLE_LIST = pathlib.Path(__file__).resolve().parents[2] / "ui" / "src" / "lib" / "errorTypes.ts"

# What runs inside a job, and so can be a failed job's error. (The manager's own never are.)
JOB_PACKAGES = (
    "core",
    "destinations",
    "execution",
    "factories",
    "sources",
    "transformations",
    "worker",
)


def _with_subclasses(error: Type[BaseException]) -> Iterator[Type[BaseException]]:
    yield error
    for subclass in error.__subclasses__():
        yield from _with_subclasses(subclass)


def test_the_console_names_every_error_that_is_never_retried() -> None:
    packages = tuple(f"reflowfy.{name}" for name in JOB_PACKAGES)
    for module in pkgutil.walk_packages(reflowfy.__path__, "reflowfy."):
        if module.name.startswith(packages) and not module.name.endswith("__main__"):
            importlib.import_module(module.name)

    own = {
        error.__name__
        for default in default_never_retry()
        for error in _with_subclasses(default)
        if error is default or error.__module__.startswith(packages)
    }

    names = re.search(r"new Set\(\[(.*?)\]\)", CONSOLE_LIST.read_text(), re.DOTALL)
    assert names is not None
    assert set(re.findall(r"'(\w+)'", names.group(1))) == own
