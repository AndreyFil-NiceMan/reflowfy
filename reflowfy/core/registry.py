"""Pipeline registry for dynamic registration and lookup."""

import logging
import threading
from typing import TYPE_CHECKING, Dict, List, Optional

from reflowfy.core.authoring_checks import failure_reason

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from reflowfy.core.abstract_pipeline import AbstractPipeline


class PipelineNotFoundError(ValueError):
    """No pipeline of that name is registered in this process (``/run`` answers 404)."""


class PipelineRegistry:
    """
    Thread-safe singleton registry for pipelines.

    Pipelines are registered at module import time via:
        pipeline_registry.register(pipeline)

    The API uses this registry to:
    - Discover all registered pipelines
    - Generate dynamic routes
    - Look up pipelines for execution
    """

    _instance: "Optional[PipelineRegistry]" = None
    _lock = threading.Lock()

    _pipelines: Dict[str, "AbstractPipeline"]
    _failures: Dict[str, str]
    _conflicts: Dict[str, List[str]]
    _registry_lock: threading.RLock

    def __new__(cls) -> "PipelineRegistry":
        """Singleton pattern to ensure single registry instance."""
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._pipelines = {}
                    cls._instance._failures = {}
                    cls._instance._conflicts = {}
                    cls._instance._registry_lock = threading.RLock()
        return cls._instance

    def record_failure(self, name: str, error: Exception) -> None:
        """Record why a pipeline could not be registered, for later lookups.

        Args:
            name: Pipeline name that failed to register
            error: The exception raised during instantiation/registration
        """
        with self._registry_lock:
            self._failures[name] = failure_reason(error)

    def describe_missing(self, name: str) -> str:
        """Explain why a pipeline is absent, as a message suffix.

        Returns:
            e.g. " (it failed to register: KeyError: 'ES_URL')". A name never attempted
            is a typo, an undiscovered module, or in a file that failed to import:
            those files are named, since that error was otherwise only in the
            service's startup log; "" when every file imported.
        """
        with self._registry_lock:
            reason = self._failures.get(name)
        if reason:
            return f" (it failed to register: {reason})"
        return _import_failures_hint()

    def register(self, pipeline: "AbstractPipeline") -> None:
        """
        Register a pipeline.

        Args:
            pipeline: AbstractPipeline instance to register

        Note:
            The same class registered again (its module imported twice) is a no-op.
            A *different* class with a name already taken is a conflict: the first
            stays registered, and the clash is logged as an error and kept
            (:meth:`conflicts`), so ``reflowfy validate`` / ``reflowfy test`` fail on
            it. It used to be skipped silently, and the other file's pipeline ran
            under that name.
        """
        with self._registry_lock:
            existing = self._pipelines.get(pipeline.name)
            if existing is not None:
                first, second = _location(existing), _location(pipeline)
                if first != second:
                    places = self._conflicts.setdefault(pipeline.name, [first])
                    if second not in places:
                        places.append(second)
                    logger.error(
                        "Two pipelines are named '%s' (%s); %s stays registered and %s "
                        "is ignored. Pipeline names must be unique: rename one.",
                        pipeline.name,
                        ", ".join(places),
                        first,
                        second,
                        extra={
                            "event": "pipeline_name_conflict",
                            "pipeline_name": pipeline.name,
                            "classes": list(places),
                        },
                    )
                return

            self._pipelines[pipeline.name] = pipeline
            logger.debug(
                "Registered pipeline: %s", pipeline.name, extra={"event": "pipeline_registered"}
            )

    def conflicts(self) -> Dict[str, List[str]]:
        """Names claimed by more than one pipeline class: name -> the classes, first first."""
        with self._registry_lock:
            return {name: list(places) for name, places in self._conflicts.items()}

    def failures(self) -> Dict[str, str]:
        """Pipelines whose construction raised: name -> ``"Type: message"``."""
        with self._registry_lock:
            return {
                name: reason
                for name, reason in self._failures.items()
                if name not in self._pipelines
            }

    def get(self, name: str) -> Optional["AbstractPipeline"]:
        """
        Retrieve a pipeline by name.

        Args:
            name: Pipeline name

        Returns:
            AbstractPipeline instance or None if not found
        """
        with self._registry_lock:
            return self._pipelines.get(name)

    def require(self, name: str, where: str = "registry") -> "AbstractPipeline":
        """The pipeline registered as ``name``.

        Raises:
            PipelineNotFoundError: there is none in ``where``, and why, when that is known.
        """
        pipeline = self.get(name)
        if pipeline is None:
            raise PipelineNotFoundError(
                f"Pipeline '{name}' not found in {where}{self.describe_missing(name)}"
            )
        return pipeline

    def list_all(self) -> List["AbstractPipeline"]:
        """
        Get all registered pipelines.

        Returns:
            List of all AbstractPipeline instances
        """
        with self._registry_lock:
            return list(self._pipelines.values())

    def list_names(self) -> List[str]:
        """
        Get all registered pipeline names.

        Returns:
            List of pipeline names
        """
        with self._registry_lock:
            return list(self._pipelines.keys())

    def unregister(self, name: str) -> bool:
        """
        Unregister a pipeline (mainly for testing).

        Args:
            name: Pipeline name to remove

        Returns:
            True if pipeline was removed, False if not found
        """
        with self._registry_lock:
            if name in self._pipelines:
                del self._pipelines[name]
                return True
            return False

    def clear(self) -> None:
        """Clear all registered pipelines (mainly for testing)."""
        with self._registry_lock:
            self._pipelines.clear()
            self._failures.clear()
            self._conflicts.clear()


def _location(pipeline: "AbstractPipeline") -> str:
    """Where a pipeline's class is defined: ``module.QualName``."""
    cls = type(pipeline)
    return f"{cls.__module__}.{cls.__qualname__}"


pipeline_registry = PipelineRegistry()


def _import_failures_hint(limit: int = 3) -> str:
    """The files discovery could not import, as a message suffix ("" when none)."""
    from reflowfy.core.pipeline_discovery import load_failures
    from reflowfy.core.secrets import mask_error_text

    failures = sorted(load_failures().items())
    if not failures:
        return ""
    shown = "; ".join(f"{path}: {mask_error_text(reason)}" for path, reason in failures[:limit])
    more = f"; and {len(failures) - limit} more" if len(failures) > limit else ""
    return f" (it may be in a file that failed to import: {shown}{more})"
