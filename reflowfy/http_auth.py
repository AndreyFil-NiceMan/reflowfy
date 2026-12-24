"""Shared HTTP authentication header construction.

Used by both the API source (sync ``httpx.Client``) and the API destination
(async ``httpx.AsyncClient``) so auth lives in exactly one place.
"""

from __future__ import annotations

import base64
from typing import Any, Dict, Mapping, Optional

import httpx


def build_auth_headers(
    headers: Dict[str, str],
    auth_type: Optional[str],
    auth_token: Optional[str],
) -> Dict[str, str]:
    """Return a new headers dict with the auth header applied.

    - ``bearer``  -> ``Authorization: Bearer <token>``
    - ``apikey``  -> ``X-API-Key: <token>``
    - ``basic``   -> ``Authorization: Basic base64(<token>)`` where ``token``
      is ``"username:password"``.

    ``auth_type`` is case-insensitive. ``None`` leaves the headers unchanged; any other
    name raises ``ValueError`` (it used to send the requests with no auth at all, which
    surfaced only as a 401 later), and so does an empty ``auth_token`` (e.g. an unset
    variable) or a ``basic`` token with no ``:``. The token is never in a message.
    The input dict is never mutated.
    """
    result = dict(headers)
    if auth_type is None:
        return result
    kind = auth_type.lower()
    if kind not in AUTH_TYPES:
        raise ValueError(unknown_auth_type(auth_type))
    if not auth_token:
        raise ValueError(
            f"auth_type {auth_type!r} is set but auth_token is empty: the requests "
            "would go without credentials"
        )
    if kind == "bearer":
        name, value = "Authorization", f"Bearer {auth_token}"
    elif kind == "apikey":
        name, value = "X-API-Key", auth_token
    else:
        if ":" not in auth_token:
            raise ValueError("auth_type 'basic' needs auth_token as 'username:password'")
        encoded = base64.b64encode(auth_token.encode("utf-8")).decode("ascii")
        name, value = "Authorization", f"Basic {encoded}"
    # In place of the same header however it is written: names have no case, and both
    # ``authorization`` and ``Authorization`` were sent.
    result = {given: text for given, text in result.items() if given.lower() != name.lower()}
    result[name] = value
    return result


AUTH_TYPES = ("bearer", "apikey", "basic")


def unknown_auth_type(auth_type: object) -> str:
    """The message for an ``auth_type`` that is not one of :data:`AUTH_TYPES`."""
    return f"unknown auth_type {auth_type!r}: use 'bearer', 'apikey' or 'basic'"


def check_auth_type(auth_type: Optional[str]) -> None:
    """Raise ``ValueError`` for an ``auth_type`` :func:`build_auth_headers` would refuse.

    Called when a destination or source is built, so the typo fails in
    ``define_destination`` rather than on the first send (or, with no token set
    yet, never — sending without auth).
    """
    if auth_type is not None and auth_type.lower() not in AUTH_TYPES:
        raise ValueError(unknown_auth_type(auth_type))


def with_query(url: str, params: Optional[Mapping[str, Any]]) -> str:
    """``url`` with ``params`` added to the query it already has; a name in both takes the
    value in ``params``.

    Handed to httpx as ``params=``, they *replace* the URL's own query, an empty mapping
    included: ``/items?key={id}`` with ``params={"v": 1}`` was sent as ``/items?v=1``.
    A URL httpx cannot read raises ``ValueError``, without the value (httpx quotes it).
    """
    if not params:
        return url
    try:
        return str(httpx.URL(url).copy_merge_params(dict(params)))
    except httpx.InvalidURL:
        raise ValueError("the request's URL is not a valid one") from None
