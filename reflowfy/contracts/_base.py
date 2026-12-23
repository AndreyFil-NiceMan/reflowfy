"""What every answer model shares."""

from typing import Any, Dict, Optional, Sequence

from pydantic import BaseModel, ConfigDict, Field, model_validator
from typing_extensions import Self


class Answer(BaseModel):
    """A JSON object a route answers with.

    Keys the model does not name are kept (``extra="allow"``): the model says what a client
    may rely on, and a field added to a row reaches the client before the model names it.
    Routes declare it with ``response_model_exclude_unset=True``, so the answer holds exactly
    the keys the route wrote, none added as ``null``.
    """

    model_config = ConfigDict(extra="allow")

    @model_validator(mode="after")
    def _values_documented(self) -> Self:
        """A :func:`one_of` field holds one of its values (or None where optional)."""
        for name, field in type(self).model_fields.items():
            extra = field.json_schema_extra
            if extra is None or callable(extra):
                continue
            allowed = extra.get("enum")
            value = getattr(self, name)
            if isinstance(allowed, list) and value is not None and value not in allowed:
                raise ValueError(f"{name} is {value!r}, not one of {allowed}")
        return self


#: An ISO 8601 timestamp, naive UTC as the database stores it, or None when not set.
Timestamp = Optional[str]

#: A JSON object whose keys are the user's (parameters, a job's message, a source's settings).
Json = Dict[str, Any]


def one_of(values: Sequence[str], description: str, *, optional: bool = False) -> Any:
    """A string field that takes one of ``values`` (``store.states``): the OpenAPI document
    lists them (the console's types are their union) and :class:`Answer` checks them when the
    answer is made, so a value outside them, a bug, is a 500 rather than handed out.
    ``optional``: None on rows from before the column.

    Only for values the code writes from constants: one read from stored JSON a worker of
    another version wrote (a step's ``mode``) or from the environment is a plain ``str``."""
    extra: Dict[str, Any] = {"enum": list(values)}
    if optional:
        return Field(default=None, description=description, json_schema_extra=extra)
    return Field(description=description, json_schema_extra=extra)
