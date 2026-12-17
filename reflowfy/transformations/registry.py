"""Registry for transformation lookup by name."""

import logging
import threading
from typing import Any, Dict, List, Optional, Type

logger = logging.getLogger(__name__)


class TransformationRegistry:
    """
    Thread-safe singleton registry for transformations.

    Transformations are automatically registered via metaclass when defined. The
    framework does not read it at runtime: the worker gets a job's transformations
    from the pipeline's ``define_transformations``, not by name.
    """

    _instance: "Optional[TransformationRegistry]" = None
    _lock = threading.Lock()

    _transformations: Dict[str, Type[Any]]
    _registry_lock: threading.RLock

    def __new__(cls) -> "TransformationRegistry":
        """Singleton pattern to ensure single registry instance."""
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._transformations = {}
                    cls._instance._registry_lock = threading.RLock()
        return cls._instance

    def register(self, transformation_class: Type[Any]) -> None:
        """
        Register a transformation class.

        Args:
            transformation_class: Transformation class to register

        Raises:
            ValueError: If transformation with same name already registered
        """
        with self._registry_lock:
            name = transformation_class.name

            if not name:
                raise ValueError(
                    f"Transformation class {transformation_class.__name__} "
                    "must define a non-empty 'name' attribute"
                )

            if name in self._transformations:
                existing = self._transformations[name]
                if _same_declaration(existing, transformation_class):
                    # Declared inside a hook: define_transformations runs again before
                    # every step, so the same declaration registers again. The newest
                    # class wins (its closure holds this call's values).
                    self._transformations[name] = transformation_class
                    return
                raise ValueError(
                    f"Transformation '{name}' is already registered by "
                    f"{existing.__name__} (in {existing.__module__}). Cannot register "
                    f"{transformation_class.__name__} (in {transformation_class.__module__})"
                    ' under the same name — give one of them another name (@transformation("...") or the '
                    "class's `name` attribute)."
                )

            self._transformations[name] = transformation_class
            logger.debug(
                "Registered transformation: %s", name, extra={"event": "transformation_registered"}
            )

    def get(self, name: str) -> Optional[Type[Any]]:
        """
        Get transformation class by name.

        Args:
            name: Transformation name

        Returns:
            Transformation class or None if not found
        """
        with self._registry_lock:
            return self._transformations.get(name)

    def list_all(self) -> List[str]:
        """
        Get all registered transformation names.

        Returns:
            List of transformation names
        """
        with self._registry_lock:
            return list(self._transformations.keys())

    def exists(self, name: str) -> bool:
        """
        Check if a transformation is registered.

        Args:
            name: Transformation name

        Returns:
            True if transformation exists, False otherwise
        """
        with self._registry_lock:
            return name in self._transformations

    def clear(self) -> None:
        """Clear all registered transformations (mainly for testing)."""
        with self._registry_lock:
            self._transformations.clear()


# Global singleton instance
transformation_registry = TransformationRegistry()


def _same_declaration(existing: Type[Any], new: Type[Any]) -> bool:
    """True when ``new`` is ``existing`` declared again by the same code.

    A ``@transformation`` function re-declared inside a hook has the same code object
    each time; a class declared there has the same module and ``<locals>`` qualname.
    Two different functions or classes taking one name are still refused.
    """
    old_fn: object = getattr(existing, "_transform_fn", None)
    new_fn: object = getattr(new, "_transform_fn", None)
    if old_fn is not None or new_fn is not None:
        old_code: object = getattr(old_fn, "__code__", None)
        return old_code is not None and old_code is getattr(new_fn, "__code__", None)
    return (
        "<locals>" in existing.__qualname__
        and existing.__module__ == new.__module__
        and existing.__qualname__ == new.__qualname__
    )
