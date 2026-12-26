"""Registry for transformation lookup by name."""

import logging
import threading
from typing import TYPE_CHECKING, Dict, Optional, Type

from reflowfy.core.authoring_checks import declared_at

if TYPE_CHECKING:
    from reflowfy.transformations.base import BaseTransformation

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

    _transformations: "Dict[str, Type[BaseTransformation]]"
    _registry_lock: threading.RLock

    def __new__(cls) -> "TransformationRegistry":
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._transformations = {}
                    cls._instance._registry_lock = threading.RLock()
        return cls._instance

    def register(self, transformation_class: "Type[BaseTransformation]") -> None:
        """``ValueError`` for a name that another transformation has."""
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
                    # Declared again: inside a hook (define_transformations runs before
                    # every step) or by a module imported twice. The newest class wins
                    # (its closure holds this call's values).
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

    def get(self, name: str) -> "Optional[Type[BaseTransformation]]":
        with self._registry_lock:
            return self._transformations.get(name)


transformation_registry = TransformationRegistry()


def _same_declaration(
    existing: "Type[BaseTransformation]", new: "Type[BaseTransformation]"
) -> bool:
    """True when ``new`` is ``existing`` declared again by the same code: the same
    ``@transformation`` function, else the same class. Two different ones taking one name
    are still refused."""
    return declared_at(existing.decorated_function or existing) == declared_at(
        new.decorated_function or new
    )
