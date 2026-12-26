"""Execution context for passing runtime state through the pipeline."""

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set, cast

from jinja2 import (
    BaseLoader,
    TemplateSyntaxError,
    Undefined,
    UndefinedError,
    select_autoescape,
)
from jinja2.exceptions import SecurityError
from jinja2.sandbox import SandboxedEnvironment

from reflowfy.core.literal import LiteralStr, literal
from reflowfy.core.secrets import SecretRef


def _empty_params() -> Dict[str, Any]:
    """Typed default factory — a bare `dict` resolves to dict[Unknown, Unknown]."""
    return {}


@dataclass
class ExecutionContext:
    """
    Runtime execution context passed through pipeline execution.

    Contains:
    - Execution tracking IDs
    - Runtime parameters provided by user
    - Metadata (timestamps, batch info, etc.)

    Used by:
    - API to track executions
    - Workers to execute jobs
    - Sources to resolve runtime parameters
    """

    execution_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    batch_id: Optional[str] = None
    pipeline_name: str = ""
    runtime_params: Dict[str, Any] = field(default_factory=_empty_params)
    metadata: Dict[str, Any] = field(default_factory=_empty_params)
    created_at: datetime = field(
        default_factory=lambda: datetime.now(timezone.utc).replace(tzinfo=None)
    )
    batch_number: int = 0
    total_batches: int = 0
    retry_count: int = 0
    is_retry: bool = False

    def __post_init__(self) -> None:
        """Initialize batch_id if not provided."""
        if self.batch_id is None:
            self.batch_id = str(uuid.uuid4())

    def to_dict(self) -> Dict[str, Any]:
        """Serialize context for job metadata."""
        return {
            "execution_id": self.execution_id,
            "batch_id": self.batch_id,
            "pipeline_name": self.pipeline_name,
            "runtime_params": self.runtime_params,
            "created_at": self.created_at.isoformat(),
            "batch_number": self.batch_number,
            "total_batches": self.total_batches,
            "retry_count": self.retry_count,
            "is_retry": self.is_retry,
        }


def build_flat_runtime_params_from_metadata(metadata: Dict[str, Any]) -> Dict[str, Any]:
    """The flat mutable ``runtime_params`` of one job, from its serialized
    :meth:`ExecutionContext.to_dict` (the job message's ``metadata``).

    The run's own params are the base; the execution-context keys go on top, so user input
    cannot shadow them.
    """
    return {
        **(metadata.get("runtime_params") or {}),
        "execution_id": metadata.get("execution_id", ""),
        "batch_id": metadata.get("batch_id", ""),
        "pipeline_name": metadata.get("pipeline_name", ""),
        "created_at": metadata.get("created_at", ""),
        "batch_number": metadata.get("batch_number", 0),
        "total_batches": metadata.get("total_batches", 0),
        "retry_count": metadata.get("retry_count", 0),
        "is_retry": metadata.get("is_retry", False),
    }


class _FailsWhenRendered(Undefined):
    """A name the params do not hold fails when written out, not before.

    Jinja's default rendered it as "": an Elasticsearch ``{{ envx }}`` typo became a
    term query for "" that matched nothing, and the run completed with no data. A
    test (``{% if x %}``) and ``{{ x | default(...) }}`` still see it as undefined.
    """

    __str__ = Undefined._fail_with_undefined_error  # as jinja2's StrictUndefined does


class ParameterResolver:
    """
    Resolves Jinja2 template parameters in source configurations.

    Example:
        >>> resolver = ParameterResolver()
        >>> query = {"range": {"timestamp": {"gte": "{{ start_time }}"}}}
        >>> params = {"start_time": "2024-01-01"}
        >>> resolved = resolver.resolve(query, params)
        >>> # Result: {"range": {"timestamp": {"gte": "2024-01-01"}}}
    """

    def __init__(self) -> None:
        # No HTML escaping, said explicitly: these templates fill source queries and
        # URLs, where escaping would change the value (``a&b`` → ``a&amp;b``).
        # Sandboxed: a value from outside can end up in a config string (an f-string
        # around a record's field), and an open environment ran it as Python.
        self.env = SandboxedEnvironment(
            loader=BaseLoader(),
            undefined=_FailsWhenRendered,
            autoescape=select_autoescape(enabled_extensions=(), default_for_string=False),
        )

    def resolve(self, obj: Any, params: Dict[str, Any]) -> Any:
        """
        Recursively resolve Jinja2 templates in nested objects.

        Args:
            obj: Object to resolve (dict, list, str, or primitive)
            params: Runtime parameters to inject

        Returns:
            Resolved object with template values replaced

        Raises:
            ValueError: If template syntax is invalid or parameter is missing
        """
        if isinstance(obj, dict):
            # isinstance narrows Any to dict[Unknown, Unknown]; name the element types
            mapping = cast(Dict[Any, Any], obj)
            return {k: self.resolve(v, params) for k, v in mapping.items()}

        elif isinstance(obj, list):
            items = cast(List[Any], obj)
            return [self.resolve(item, params) for item in items]

        elif isinstance(obj, (LiteralStr, SecretRef)):
            # A credential is a value too: rendered, one holding ``{{`` was changed, and it
            # lost its reference, so the job carried it in clear.
            return obj

        elif isinstance(obj, str):
            if "{{" in obj or "{%" in obj:
                try:
                    template = self.env.from_string(obj)
                    # Marked, so a slice that carries the rendered config to a worker is
                    # not rendered a second time there.
                    return literal(template.render(**params))
                except SecurityError as e:
                    raise ValueError(f"Not allowed in a template: {e}") from None
                except TemplateSyntaxError as e:
                    raise ValueError(f"Invalid template syntax: {e}")
                except UndefinedError as e:
                    raise ValueError(f"Missing required parameter: {e}") from None

        return obj

    def extract_parameters(self, obj: Any) -> set[str]:
        """
        Extract all parameter names from Jinja2 templates.

        Args:
            obj: Object to scan for parameters

        Returns:
            Set of parameter names used in templates
        """
        params: Set[str] = set()

        if isinstance(obj, dict):
            mapping = cast(Dict[Any, Any], obj)
            for v in mapping.values():
                params.update(self.extract_parameters(v))

        elif isinstance(obj, list):
            items = cast(List[Any], obj)
            for item in items:
                params.update(self.extract_parameters(item))

        elif isinstance(obj, str):
            if "{{" in obj:
                import re

                matches = re.findall(r"\{\{\s*(\w+)\s*\}\}", obj)
                params.update(matches)

        return params


parameter_resolver = ParameterResolver()
