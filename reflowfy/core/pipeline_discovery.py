"""Global pipeline discovery utility.

This module provides centralized pipeline auto-discovery and loading,
used by the API, Worker, and ReflowManager services.

It recursively scans the following user directories (including any nested
subdirectories, with or without ``__init__.py``):
- pipelines/          → Pipeline definitions (auto-registered via metaclass)
- sources/            → Reusable source configurations (@source decorator)
- destinations/       → Reusable destination configurations (@destination decorator)
- transformations/    → Shared transformations (@transformation decorator or BaseTransformation subclass)
"""

import importlib
import logging
import os
import sys
from pathlib import Path
from typing import Dict, List, Optional, cast

logger = logging.getLogger(__name__)

# Component files that raised on import (a SyntaxError, an ImportError, a pipeline
# module that raised at import time): file -> "Type: message". Kept so the CLI can
# fail on them; the services only log them.
_load_failures: Dict[str, str] = {}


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
    except ImportError:
        # Directory doesn't exist or isn't importable — that's fine
        return 0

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
                except Exception as exc:
                    _load_failures[where] = f"{type(exc).__name__}: {exc}"
                    logger.warning(
                        "Failed to load %s %s",
                        label,
                        display,
                        exc_info=True,
                        extra={"event": "component_load_failed"},
                    )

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
    Sources/destinations are registered via @source/@destination decorators.
    Transformations are registered via metaclass or @transformation decorator.

    Args:
        module_name: Name of the module/directory containing pipelines.
            When ``None`` (the default), reads the ``PIPELINE_MODULE`` env var,
            falling back to ``"pipelines"``. This is the single place the
            env var is resolved for all three services.

    Returns:
        Number of pipeline files loaded
    """
    if module_name is None:
        module_name = os.getenv("PIPELINE_MODULE", "pipelines")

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

    return total_loaded


def load_failures() -> Dict[str, str]:
    """Files the last discovery could not import: path -> ``"Type: message"``."""
    return dict(_load_failures)


def project_problems() -> List[str]:
    """What is wrong with the discovered project, one line each, for the CLI to show.

    A file that failed to import, a pipeline whose construction raised, and a
    pipeline name claimed by two classes. Empty when every file loaded and every
    pipeline registered under a name of its own.
    """
    from reflowfy.core.registry import pipeline_registry

    problems = [f"{path}: {reason}" for path, reason in sorted(_load_failures.items())]
    problems += [
        f"pipeline '{name}' failed to register: {reason}"
        for name, reason in sorted(pipeline_registry.failures().items())
    ]
    problems += [
        f"pipeline name '{name}' is used by {len(places)} classes: {', '.join(places)}"
        for name, places in sorted(pipeline_registry.conflicts().items())
    ]
    problems += _reserved_param_problems()
    problems += _schedule_problems()
    return problems


def project_warnings() -> List[str]:
    """What looks like a mistake in the project but may be meant, one line each: an
    attribute close to a setting's name, and a framework key callers are asked for. Not
    :func:`project_problems`: these must not fail a CI check."""
    from reflowfy.core.abstract_pipeline import AbstractPipeline, restated_framework_keys
    from reflowfy.core.hook_contracts import misspelt_attributes
    from reflowfy.core.registry import pipeline_registry

    warnings: List[str] = []
    for pipeline in sorted(pipeline_registry.list_all(), key=lambda p: p.name):
        if not isinstance(cast(object, pipeline), AbstractPipeline):
            continue
        where = f"pipeline '{pipeline.name}': "
        warnings += [where + line for line in misspelt_attributes(type(pipeline))]
        params_type = pipeline.params_type
        if params_type is None:
            continue
        for key in restated_framework_keys(params_type):
            warnings.append(
                f"{where}{params_type.__name__}.{key} is declared as a parameter, but reflowfy "
                f"sets {key!r} on every job, over the value a caller passes"
            )
    return warnings


def _schedule_problems() -> List[str]:
    """Schedules whose params the pipeline refuses: each fire failed with only a log line
    (``schedule_trigger_error``), and ``validate`` passed them. An undeclared key (a typo of
    a declared one) is named too: the run would go ahead without the value.
    """
    from reflowfy.core.abstract_pipeline import AbstractPipeline
    from reflowfy.core.registry import pipeline_registry

    problems: List[str] = []
    for pipeline in sorted(pipeline_registry.list_all(), key=lambda p: p.name):
        if not isinstance(cast(object, pipeline), AbstractPipeline) or not pipeline.schedules:
            continue
        declared = {p.name for p in pipeline.get_all_parameters()}
        for run in pipeline.schedules:
            errors = pipeline.validate_parameters(pipeline.apply_defaults(dict(run.params)))
            unknown = sorted(set(run.params) - declared) if declared else []
            if unknown:
                errors.append(f"undeclared parameter(s) {unknown}")
            if errors:
                problems.append(
                    f"pipeline '{pipeline.name}' schedule '{run.name}' cannot run: "
                    + "; ".join(errors)
                )
    return problems


def _reserved_param_problems() -> List[str]:
    """Pipelines with a parameter named like the run route's own: the API built no
    route for them, and only its log said so (``validate`` passed them).
    """
    from reflowfy.core.abstract_pipeline import (
        RESERVED_ROUTE_PARAMS,
        AbstractPipeline,
        reserved_parameter,
    )
    from reflowfy.core.runtime_params import FRAMEWORK_KEYS
    from reflowfy.core.registry import pipeline_registry

    problems: List[str] = []
    # Tests register stand-ins with only a name; a real pipeline has parameters.
    pipelines = [
        p for p in pipeline_registry.list_all() if isinstance(cast(object, p), AbstractPipeline)
    ]
    for pipeline in sorted(pipelines, key=lambda p: p.name):
        declared = {p.name for p in pipeline.get_all_parameters()}
        for name in sorted(FRAMEWORK_KEYS & declared):
            problems.append(f"pipeline '{pipeline.name}': {reserved_parameter(name)}")
        clash = sorted(RESERVED_ROUTE_PARAMS & declared)
        if clash:
            problems.append(
                f"pipeline '{pipeline.name}' declares parameter(s) {clash}, reserved by its run "
                f"route ({', '.join(sorted(RESERVED_ROUTE_PARAMS))}): it gets no API route; "
                "rename them"
            )
    return problems
