"""Factory for creating source instances by type name.

Every concrete :class:`~reflowfy.sources.base.BaseSource` subclass registers itself here
when its class is defined (``BaseSource.__init_subclass__``), so a source written in a
user project is rebuilt on the worker the same way a built-in one is: discovery imports
the module on every service, and the worker looks the job's ``source.type`` up here.
"""

import inspect
import json
import logging
import threading
from typing import Any, Dict, FrozenSet, Optional, Set, Tuple, Type, cast

from reflowfy.core.retry import RetryConfig
from reflowfy.core.secrets import (
    decode_secret_refs,
    encode_secret_refs,
    literal_secret_fields,
    redact_config,
)
from reflowfy.sources.base import BaseSource, register_source_type, source_types

logger = logging.getLogger(__name__)


class SourceRoundTripError(ValueError):
    """A source cannot be rebuilt from its serialized config (found at planning)."""


class SourceFactory:
    """
    Factory for creating sources by type name.

    Allows dynamic source creation based on configuration:

    Example:
        >>> source = SourceFactory.create("ElasticSource", {
        ...     "url": "http://localhost:9200",
        ...     "index": "my-index"
        ... })
    """

    # The registry BaseSource subclasses fill as they are defined (shared, not copied).
    _registry: Dict[str, Type[BaseSource]] = source_types
    # (type, config keys) shapes already proven to round-trip in this process.
    _checked: Set[Tuple[str, FrozenSet[str]]] = set()
    # (pipeline, type, field) already warned about holding a literal secret.
    _warned_literal: Set[Tuple[Optional[str], str, str]] = set()
    _lock = threading.Lock()

    @classmethod
    def register(cls, type_name: str, source_class: Type[BaseSource]) -> None:
        """Register a source type under ``type_name`` (a class's own name, normally).

        Concrete ``BaseSource`` subclasses register themselves when they are defined;
        this is for registering one under another name.
        """
        register_source_type(type_name, source_class)

    @classmethod
    def create(cls, type_name: str, config: Dict[str, Any]) -> BaseSource:
        """Reconstruct a source from its registry type name and config dict.

        ``secret()`` references in the config are read from this process's
        environment, then the class's ``from_config`` builds the instance (by default
        ``cls(**config)``).
        """
        if type_name not in cls._registry:
            available = ", ".join(sorted(cls._registry)) if cls._registry else "none"
            raise ValueError(
                f"Unknown source type: '{type_name}'. Available types: {available}. "
                "A custom source must be defined in a module pipeline discovery imports "
                "(the pipelines/ or sources/ directory) on every service."
            )
        return cls._registry[type_name].from_config(decode_secret_refs(config))

    @classmethod
    def from_descriptor(cls, descriptor: Dict[str, Any]) -> BaseSource:
        """Rebuild a source from :meth:`serialize`'s ``{type, config[, retry]}`` (the worker)."""
        source = cls.create(descriptor["type"], descriptor["config"])
        retry: Any = descriptor.get("retry")
        if isinstance(retry, dict):
            source.retry = RetryConfig.from_dict(cast(Dict[str, Any], retry))
        return source

    @classmethod
    def serialize(cls, source: BaseSource, pipeline_name: Optional[str] = None) -> Dict[str, Any]:
        """Serialize a source instance to a ``{type, config}`` descriptor.

        ``secret()`` values are written as their variable name. The first time a
        source type with a given set of config keys is serialized, it is also rebuilt
        from the descriptor (:meth:`check_round_trip`), so a source the worker could
        not rebuild fails here, at planning, instead of on every job.
        """
        descriptor: Dict[str, Any] = {
            "type": source.registry_type,
            "config": encode_secret_refs(source.config),
        }
        if source.retry is not None:
            # Beside config, not in it: the constructor does not take it.
            descriptor["retry"] = source.retry.to_dict()
        cls.check_round_trip(source, descriptor)
        cls._warn_literal_secrets(source, descriptor, pipeline_name)
        return descriptor

    @classmethod
    def check_round_trip(cls, source: BaseSource, descriptor: Dict[str, Any]) -> None:
        """Rebuild ``source`` from ``descriptor`` as a worker would; raise if it cannot.

        That the config is JSON depends on its values, so it is checked every time; that
        the class can be rebuilt, once per type and config keys.
        """
        type_name: str = descriptor["type"]
        config: Dict[str, Any] = descriptor["config"]
        name = type(source).__name__
        try:
            encoded = json.dumps(config)
        except (TypeError, ValueError) as exc:
            raise SourceRoundTripError(
                f"Source {name} cannot be sent to a worker: its config is not JSON "
                f"({exc}). Keep only JSON values (str, numbers, bool, None, lists, "
                "dicts) in config."
            ) from exc
        shape = (type_name, frozenset(config))
        if shape in cls._checked:
            return
        fix = (
            f"{name}.config must hold exactly its constructor's keyword arguments, "
            f"or {name} must override the classmethod from_config(cls, config)"
        )
        wire = json.loads(encoded)
        registered = cls._registry.get(type_name)
        if registered is not type(source):
            raise SourceRoundTripError(
                f"Source {name} cannot be rebuilt on a worker: its type {type_name!r} "
                + (
                    "is not registered"
                    if registered is None
                    else f"is registered to {registered.__module__}.{registered.__qualname__}"
                )
                + ". Call SourceFactory.register(type_name, cls) for a source whose "
                "registry_type is not its class name."
            )
        try:
            rebuilt = cls.create(type_name, wire)
        except Exception as exc:
            raise SourceRoundTripError(
                f"Source {name} cannot be rebuilt on a worker from its config "
                f"({type(exc).__name__}: {exc}). {fix}."
            ) from exc
        rebuilt_config = json.loads(json.dumps(encode_secret_refs(rebuilt.config)))
        if rebuilt_config != wire:
            changed = sorted(
                k
                for k in set(wire) | set(rebuilt_config)
                if wire.get(k, ...) != rebuilt_config.get(k, ...)
            )
            raise SourceRoundTripError(
                f"Source {name} does not round-trip: rebuilt from its config, it has a "
                f"different config (keys {', '.join(changed)}). {fix}."
            )
        _warn_left_out(source, wire)
        with cls._lock:
            cls._checked.add(shape)

    @classmethod
    def _warn_literal_secrets(
        cls, source: BaseSource, descriptor: Dict[str, Any], pipeline_name: Optional[str]
    ) -> None:
        """Warn, once per pipeline/type/field, that a literal credential is serialized."""
        type_name: str = descriptor["type"]
        for field in literal_secret_fields(descriptor["config"], source.secret_fields):
            key = (pipeline_name, type_name, field)
            with cls._lock:
                if key in cls._warned_literal:
                    continue
                cls._warned_literal.add(key)
            logger.warning(
                "Source %s field %r holds a literal credential, which is stored in every "
                "job row and Kafka message of this pipeline; pass it as "
                'secret("ENV_NAME") so only the variable name is sent',
                type_name,
                field,
                extra={
                    "event": "literal_secret_serialized",
                    "source_type": type_name,
                    "field": field,
                    "pipeline_name": pipeline_name,
                },
            )

    @classmethod
    def redact(cls, descriptor: Dict[str, Any]) -> Dict[str, Any]:
        """Copy of a ``{type, config}`` descriptor with the source's credentials hidden."""
        source_class = cls._registry.get(str(descriptor.get("type")))
        fields = source_class.secret_fields if source_class is not None else ()
        redacted: Dict[str, Any] = {k: redact_config(v) for k, v in descriptor.items()}
        redacted["config"] = redact_config(descriptor.get("config"), fields)
        return redacted


def _register_builtin_sources() -> None:
    """Import the built-in sources: each registers itself when its class is defined."""
    import reflowfy.sources.api  # noqa: F401  # pyright: ignore[reportUnusedImport]
    import reflowfy.sources.elastic  # noqa: F401  # pyright: ignore[reportUnusedImport]
    import reflowfy.sources.mock  # noqa: F401  # pyright: ignore[reportUnusedImport]
    import reflowfy.sources.sql  # noqa: F401  # pyright: ignore[reportUnusedImport]
    import reflowfy.sources.static  # noqa: F401  # pyright: ignore[reportUnusedImport]

    try:
        import reflowfy.sources.s3  # noqa: F401  # pyright: ignore[reportUnusedImport]
    except ImportError:
        pass  # boto3 is the optional [s3] extra


# Auto-register on import
_register_builtin_sources()


def _warn_left_out(source: BaseSource, config: Dict[str, Any]) -> None:
    """Warn about a constructor argument the worker rebuilds the source without.

    ``S(n=5)`` whose ``config`` holds no ``n`` is rebuilt as ``S()``: it read other data on
    the worker than in a test, with no error. Once per type and config keys (the caller's
    cache). A warning: the argument may not matter to the worker (an injected client).
    """
    name = type(source).__name__
    if (
        getattr(type(source).from_config, "__func__")
        is not vars(BaseSource)["from_config"].__func__
    ):
        return  # it rebuilds itself its own way
    parameters = list(inspect.signature(type(source).__init__).parameters.values())[1:]
    if [p.name for p in parameters] == ["config"]:
        return
    left_out = [
        p.name
        for p in parameters
        if p.kind in (p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY) and p.name not in config
    ]
    if left_out:
        logger.warning(
            "Source %s: constructor argument(s) %s are not in its config, so every worker "
            "rebuilds it with their defaults; put them in the dict given to "
            "super().__init__(), or override from_config(cls, config)",
            name,
            ", ".join(left_out),
            extra={"event": "source_config_incomplete", "source_type": name},
        )
