"""Global pipeline discovery utility.

This module provides centralized pipeline auto-discovery and loading,
used by the API, Worker, and ReflowManager services.

It recursively scans the following user directories (including any nested
subdirectories, with or without ``__init__.py``):
- pipelines/          → Pipeline definitions (auto-registered via metaclass)
- sources/            → Reusable source configurations (functions) and BaseSource subclasses
- destinations/       → Reusable destination configurations (functions, @destination(per_record=True))
- transformations/    → Shared transformations (@transformation decorator or BaseTransformation subclass)
"""

import importlib
import logging
import os
import sys
from os.path import exists
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, List, Optional, cast

from reflowfy.core.authoring_checks import (
    failure_reason,
    misspelling_problems,
    unnamed_pipelines,
)

if TYPE_CHECKING:
    from reflowfy.core.abstract_pipeline import AbstractPipeline

logger = logging.getLogger(__name__)

# Component files that raised on import (a SyntaxError, an ImportError, a pipeline
# module that raised at import time): file -> "Type: message". Kept so the CLI can
# fail on them; the services only log them.
_load_failures: Dict[str, str] = {}


def _load_failed(where: str, label: str, display: str, exc: BaseException) -> None:
    """Keep and log a component file that raised when it was imported."""
    _load_failures[where] = failure_reason(exc, where)
    logger.warning(
        "Failed to load %s %s",
        label,
        display,
        exc_info=exc,
        extra={"event": "component_load_failed"},
    )


def _package_failed(module_name: str, label: str, exc: BaseException) -> int:
    """A component folder whose ``__init__.py`` raised: none of its files can be imported.

    It was taken for a folder that does not exist, and the project had no pipelines.
    """
    where = module_name.replace(".", os.sep) + f"{os.sep}__init__.py"
    found = [path for path in (os.path.join(root, where) for root in sys.path) if exists(path)]
    _load_failed(found[0] if found else where, label, where, exc)
    return 0


def _scan_directory(module_name: str, label: str) -> int:
    """
    Recursively scan and import all Python modules under a directory.

    Walks the package tree so modules in nested subdirectories are loaded too.
    Modules are imported by dotted name (e.g. ``pipelines.group_a.sub.deep``),
    which works even when intermediate directories lack ``__init__.py`` thanks
    to Python's implicit namespace packages, while still honouring relative
    imports in subtrees that are regular packages.

    Args:
        module_name: Dotted module path (e.g., 'pipelines', 'transformations')
        label: Human-readable label for logging

    Returns:
        Number of modules loaded
    """
    loaded_count = 0

    try:
        package = importlib.import_module(module_name)
    except ModuleNotFoundError as exc:
        if exc.name and f"{module_name}.".startswith(f"{exc.name}."):
            return 0  # the project has no such directory
        return _package_failed(module_name, label, exc)
    except (Exception, SystemExit) as exc:
        return _package_failed(module_name, label, exc)

    # __path__ exists for both regular and namespace packages (unlike __file__,
    # which is None for namespace packages).
    for base in getattr(package, "__path__", []):
        for dirpath, dirnames, filenames in os.walk(base):
            dirnames[:] = [d for d in dirnames if d != "__pycache__"]

            rel_dir = Path(dirpath).relative_to(base)
            for filename in sorted(filenames):
                if not filename.endswith(".py") or filename == "__init__.py":
                    continue

                rel_parts = [*rel_dir.parts, filename[: -len(".py")]]
                suffix = ".".join(rel_parts)
                full_module = f"{module_name}.{suffix}"
                display = rel_dir / filename
                where = str(Path(dirpath) / filename)
                try:
                    importlib.import_module(full_module)
                    logger.debug(
                        "Loaded %s: %s", label, display, extra={"event": "component_loaded"}
                    )
                    loaded_count += 1
                    _load_failures.pop(where, None)
                except (Exception, SystemExit) as exc:
                    # sys.exit() in a script without a __main__ guard stopped the service.
                    _load_failed(where, label, str(display), exc)

    return loaded_count


def discover_and_load_pipelines(module_name: Optional[str] = None) -> int:
    """
    Auto-discover and import all pipeline modules and reusable components.

    Scans the following directories (recursively, including nested
    subdirectories) relative to the pipeline module:
    - The pipeline module itself (e.g., 'pipelines/')
    - 'sources/' — reusable source configs
    - 'destinations/' — reusable destination configs
    - 'transformations/' — shared transformations

    Pipelines are auto-registered via metaclass when their class is defined.
    A BaseSource subclass registers itself with SourceFactory the same way, and a
    transformation via metaclass or the @transformation decorator.

    Args:
        module_name: Name of the module/directory containing pipelines.
            When ``None`` (the default), reads the ``PIPELINE_MODULE`` env var,
            falling back to ``"pipelines"``. This is the single place the
            env var is resolved for all three services.

    Returns:
        Number of pipeline files loaded
    """
    if module_name is None:
        module_name = _pipeline_module()

    # A fresh scan: a file deleted or fixed since the last one is no longer a failure.
    _load_failures.clear()

    # Ensure current directory is in sys.path
    cwd = os.getcwd()
    if cwd not in sys.path:
        sys.path.insert(0, cwd)
    # Projects scaffolded by `reflowfy init` keep their packages under src/
    src = os.path.join(cwd, "src")
    if os.path.isdir(src) and src not in sys.path:
        sys.path.insert(0, src)

    total_loaded = 0

    logger.info("Discovering components...", extra={"event": "discovery_start"})

    # Scan reusable components first (so pipelines can reference them)
    total_loaded += _scan_directory("sources", "source")
    total_loaded += _scan_directory("destinations", "destination")
    total_loaded += _scan_directory("transformations", "transformation")

    # Scan pipelines last (they may import from sources/destinations/transformations)
    total_loaded += _scan_directory(module_name, "pipeline")

    failed = len(_load_failures)
    if total_loaded == 0 and failed == 0:
        logger.warning("No component files found", extra={"event": "discovery_empty"})
    else:
        logger.info(
            "Loaded %d component file(s) total%s",
            total_loaded,
            f", {failed} failed to load" if failed else "",
            extra={
                "event": "discovery_done",
                "components_loaded": total_loaded,
                "components_failed": failed,
            },
        )

    # A setting that has no effect, or a pipeline that is not there, looks like a healthy
    # start otherwise: "why is there no rate limit?" needs a line to find.
    for problem in misspelling_problems() + unnamed_pipelines(_component_packages(module_name)):
        logger.warning("%s", problem, extra={"event": "pipeline_code_problem"})

    return total_loaded


def _pipeline_module() -> str:
    return os.getenv("PIPELINE_MODULE", "pipelines")


def pipeline_folder(pipeline: object, module_name: Optional[str] = None) -> str:
    """Folder of the pipeline's file relative to the pipeline module, '' at the top level.

    ``pipelines/bob1_pipeline/pipeline1.py`` (module ``pipelines.bob1_pipeline.pipeline1``)
    gives ``"bob1_pipeline"``; ``pipelines/a/b/x.py`` gives ``"a/b"``. A pipeline defined
    outside the pipeline module (a test, an installed package) counts as top level.
    """
    if module_name is None:
        module_name = _pipeline_module()
    defined_in = type(pipeline).__module__
    prefix = module_name + "."
    if not defined_in.startswith(prefix):
        return ""
    parts = defined_in[len(prefix) :].split(".")
    return "/".join(parts[:-1])  # drop the file name itself


def _component_packages(module_name: str) -> List[str]:
    return ["sources", "destinations", "transformations", module_name]


def unnamed_problems() -> List[str]:
    """Pipeline classes of the project that are not registered for want of a ``name``."""
    return unnamed_pipelines(_component_packages(_pipeline_module()))


def load_failures() -> Dict[str, str]:
    """Files the last discovery could not import: path -> ``"Type: message"``."""
    return dict(_load_failures)


def registration_problems() -> Dict[str, str]:
    """The pipelines whose construction raised: name -> what to say about it."""
    from reflowfy.core.registry import pipeline_registry

    return {
        name: f"pipeline '{name}' failed to register: {reason}"
        for name, reason in sorted(pipeline_registry.failures().items())
    }


def name_problems() -> List[str]:
    """The pipeline names that two classes claim."""
    from reflowfy.core.registry import pipeline_registry

    return [
        f"pipeline name '{name}' is used by {len(places)} classes: {', '.join(places)}"
        for name, places in sorted(pipeline_registry.conflicts().items())
    ]


def project_problems() -> List[str]:
    """What is wrong with the discovered project, one line each, for the CLI to show.

    A file that failed to import, a pipeline whose construction raised, a pipeline
    name claimed by two classes, a misspelled setting and a pipeline with no name. Empty
    when every file loaded and every pipeline registered under a name of its own.
    """
    problems = [f"{path}: {reason}" for path, reason in sorted(_load_failures.items())]
    problems += registration_problems().values()
    problems += name_problems()
    problems += misspelling_problems()
    problems += unnamed_problems()
    problems += _declaration_problems()
    return problems


def _declaration_problems() -> List[str]:
    """What is wrong with the parameters and the schedules each pipeline declares.

    Reading them runs the author's code (``define_parameters``, ``validate_parameters``). One
    that raises is a problem of its pipeline, not the end of the list for all the others.
    """
    from reflowfy.core.abstract_pipeline import AbstractPipeline
    from reflowfy.core.registry import pipeline_registry

    problems: List[str] = []
    # Tests register stand-ins with only a name; a real pipeline has parameters.
    pipelines = [
        p for p in pipeline_registry.list_all() if isinstance(cast(object, p), AbstractPipeline)
    ]
    for pipeline in sorted(pipelines, key=lambda p: p.name):
        step = "parameters cannot be read"
        try:
            problems += _param_problems(pipeline)
            step = "schedules cannot be checked"
            problems += _schedule_problems(pipeline)
        except Exception as exc:
            problems.append(f"pipeline '{pipeline.name}': its {step}: {failure_reason(exc)}")
    return problems


def _schedule_problems(pipeline: "AbstractPipeline[Any]") -> List[str]:
    """Schedules whose params the pipeline refuses: each fire failed with only a log line
    (``schedule_trigger_error``), and ``validate`` passed them. An undeclared key (a typo of
    a declared one) is named too: the run would go ahead without the value.
    """
    problems: List[str] = []
    for run in pipeline.schedules:
        errors = list(pipeline.validate_parameters(pipeline.apply_defaults(dict(run.params))) or [])
        unknown = sorted(pipeline.undeclared_names(run.params, exact=True))
        if unknown:
            errors.append(f"undeclared parameter(s) {unknown}")
        if errors:
            problems.append(
                f"pipeline '{pipeline.name}' schedule '{run.name}' cannot run: " + "; ".join(errors)
            )
    return problems


def _param_problems(pipeline: "AbstractPipeline[Any]") -> List[str]:
    """A parameter named like the run route's own: the API built no route for the
    pipeline, and only its log said so (``validate`` passed it). And a hand-written
    one with a wrong ``format``, whose runs are all refused.
    """
    from reflowfy.core.abstract_pipeline import RESERVED_ROUTE_PARAMS, reserved_parameter
    from reflowfy.core.runtime_params import FRAMEWORK_KEYS

    parameters = pipeline.get_all_parameters()
    declared = {p.name for p in parameters}
    problems = [
        f"pipeline '{pipeline.name}': {reserved_parameter(name)}"
        for name in sorted(FRAMEWORK_KEYS & declared)
    ]
    clash = sorted(RESERVED_ROUTE_PARAMS & declared)
    if clash:
        problems.append(
            f"pipeline '{pipeline.name}' declares parameter(s) {clash}, reserved by its run "
            f"route ({', '.join(sorted(RESERVED_ROUTE_PARAMS))}): it gets no API route; "
            "rename them"
        )
    wrong = (p.problem(f"pipeline '{pipeline.name}' parameter '{p.name}'") for p in parameters)
    return problems + [problem for problem in wrong if problem]
