"""Secret references and redaction of credentials in job payloads.

Two separate jobs:

* :func:`secret` names an environment variable instead of embedding its value in a
  source's config. The value is read from the environment of the process that builds
  the source, and only the *name* is serialized into the job message
  (``{"$secret": "NAME"}``); the worker reads the same variable from its own
  environment when it rebuilds the source (:func:`decode_secret_refs`).
* :func:`redact_config` / :func:`redact_job_payload` hide credentials in what the API
  returns. A job row stores the whole source descriptor, so without them
  ``GET /executions/{id}/jobs`` handed out database passwords and API tokens.
"""

import os
import re
from typing import Any, Collection, Dict, List, Mapping, Optional, Tuple, cast

from reflowfy.core.literal import LiteralStr, literal

#: Key of the wire form of a secret reference: ``{"$secret": "ENV_NAME"}``.
SECRET_MARKER = "$secret"

#: Key of the wire form of data taken as it is: ``{"$literal": value}``. A string marked with
#: ``literal`` (still not a template on the worker), or a record that itself looks like one
#: of these two forms: a pushed ``{"$secret": "ENV_NAME"}`` was read from the worker's
#: environment and sent on.
LITERAL_MARKER = "$literal"

#: What a redacted value is replaced with.
REDACTED = "***"

# The words that make a key a credential's, matched anywhere in it (``auth_token``,
# ``aws_secret_access_key``, ``sasl_password``, ``X-Api-Key``), case-insensitively.
# :func:`names_credential` adds every "auth", redaction the words below. A word added here
# (or to ``_AUTH_WORD``) changes what is hashed for content dedup and the keys of saved
# fixtures; one that only has to be hidden goes in ``_SENSITIVE_KEY``.
_CREDENTIAL_WORDS = r"password|secret|token|credential|api[-_]?key"
_CREDENTIAL_KEY = re.compile(_CREDENTIAL_WORDS, re.IGNORECASE)
# Every "auth" (oauth2, X-Authentication, Authorization) but the one of "author".
_AUTH_WORD = re.compile(r"[Aa]uth(?!or(?!i[sz]))|AUTH(?!OR(?!I[SZ]))")

# Config / params keys whose value is hidden whatever the source declares.
_SENSITIVE_KEY = re.compile(
    _CREDENTIAL_WORDS + r"|passwd|pwd|authorization|cookie|private[-_]?key", re.IGNORECASE
)
# Exact names that are too short to match as a substring safely. They take a login, so a
# pair under one is (username, password).
_SENSITIVE_EXACT = frozenset({"auth", "basic_auth", "http_auth"})

# ``scheme://user:password@host`` — only the password is hidden. It ends at the ``@``,
# whatever is before it: a driver takes ``app:pa/ss@h`` and ``app:pa#ss@h`` as they are.
# (After ``http://h:`` a number up to a ``/``, ``?`` or ``#`` is a port, and a later ``@`` is
# not the login's.) The length limit bounds the search in a text of many such starts, and
# what a scheme cannot start with is taken with it (``failed...postgresql://``).
_URL_LOGIN = (
    r"(?<![A-Za-z0-9+.\-])([0-9+.\-]*(?:(?!https?://)[A-Za-z][A-Za-z0-9+.\-]*://[^/@\s:\[]*:"
    r"|https?://[^/@\s:\[]*:(?!\d+(?:[/?#]|$))))"
)
_URL_WITH_PASSWORD = re.compile(rf"^{_URL_LOGIN}[^@]{{0,4096}}(?:@[^/?#@\s]*(?=@))*@")
_URL_SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.\-]*://\S*$")
#: The same ``user:password@`` part anywhere inside free text (an error message).
_URL_PASSWORD_IN_TEXT = re.compile(rf"{_URL_LOGIN}[^@\s]{{0,4096}}(?:@[^/?#@\s]*(?=@))*@")
#: What can hold a URL inside free text: up to whitespace, a quote or a bracket.
_RUN_IN_TEXT = re.compile(r"[^\s'\"<>()\[\]]+")
_URL_START = re.compile(r"(?<![A-Za-z0-9+.\-])[0-9+.\-]*([A-Za-z][A-Za-z0-9+.\-]*://)")


def names_credential(key: Any) -> bool:
    """Whether a config key belongs to an account's credentials rather than to where the
    config points (``auth_type`` too: it says how the account signs in)."""
    name = str(key)
    return _CREDENTIAL_KEY.search(name) is not None or _AUTH_WORD.search(name) is not None


def without_secrets(value: Any) -> Any:
    """``value`` with every credential-looking key removed, at any depth.

    For callers that write a config somewhere a person will read it, or that must not
    change with a rotated credential (``reflowfy.testing`` fixtures).
    """
    if isinstance(value, dict):
        mapping = cast(Dict[Any, Any], value)
        return {k: without_secrets(v) for k, v in mapping.items() if not names_credential(k)}
    if isinstance(value, list):
        return [without_secrets(v) for v in cast(List[Any], value)]
    return value


class SecretError(KeyError):
    """A :func:`secret` names an environment variable that is not set."""

    def __str__(self) -> str:  # KeyError would repr() the message
        return str(self.args[0])


class SecretRef(str):
    """A string whose value came from an environment variable.

    It *is* the value (a ``str`` subclass), so every source uses it as it would any
    string, but it remembers the variable's name: serialization writes the name, never
    the value, and ``repr`` shows the name only.
    """

    env_name: str

    def __new__(cls, env_name: str, value: str) -> "SecretRef":
        obj = super().__new__(cls, value)
        obj.env_name = env_name
        return obj

    def __getnewargs__(self) -> Tuple[str, str]:  # type: ignore[override]  # copy/pickle
        return (self.env_name, str(self))

    def __repr__(self) -> str:
        return f"secret({self.env_name!r})"


def secret(env_name: str) -> SecretRef:
    """Reference the credential in environment variable ``env_name``.

    Use it in a source's config instead of the literal value::

        sql_source(connection_url=secret("ORDERS_DB_URL"), query="SELECT ...")

    The job message carries only the name; each process (the manager while it plans,
    every worker while it fetches) reads the variable from its own environment, so the
    variable must be set on all of them. Raises :class:`SecretError` when it is unset.
    There is no default value: it would not travel with the name, so a worker without
    the variable would silently use something else.
    """
    value = os.environ.get(env_name)
    if value is None:
        raise SecretError(
            f"secret({env_name!r}): environment variable {env_name} is not set "
            "in this process (the manager plans with it and every worker fetches "
            "with it, so set it on both)"
        )
    return SecretRef(env_name, value)


# Exact types (not subclasses: a SecretRef is a str) that hold nothing to encode or redact.
_PLAIN_SCALARS = frozenset({str, int, float, bool, type(None)})


def encode_secret_refs(value: Any) -> Any:
    """Copy of ``value`` with every :class:`SecretRef` replaced by its wire form.

    Tuples become lists, as JSON would make them anyway. Data that must not be read as
    a template or as a reference is wrapped (:data:`LITERAL_MARKER`).
    """
    if isinstance(value, SecretRef):
        return {SECRET_MARKER: value.env_name}
    if isinstance(value, LiteralStr):
        return {LITERAL_MARKER: value}
    # Plain scalars are taken as they are, without a call each: a job's config can hold
    # its records (a PushPipeline's), so this runs over every field of every record.
    if isinstance(value, dict):
        mapping = cast(Dict[Any, Any], value)
        if len(mapping) == 1 and (_is_marker(mapping) or _is_literal(mapping)):
            return {LITERAL_MARKER: mapping}
        return {
            k: v if type(v) in _PLAIN_SCALARS else encode_secret_refs(v) for k, v in mapping.items()
        }
    if isinstance(value, (list, tuple)):
        items = cast(List[Any], value)
        return [v if type(v) in _PLAIN_SCALARS else encode_secret_refs(v) for v in items]
    return value


def _is_marker(value: Any) -> bool:
    if not isinstance(value, dict):
        return False
    mapping = cast(Dict[Any, Any], value)
    return len(mapping) == 1 and isinstance(mapping.get(SECRET_MARKER), str)


def _is_literal(value: Any) -> bool:
    if not isinstance(value, dict):
        return False
    mapping = cast(Dict[Any, Any], value)
    return len(mapping) == 1 and LITERAL_MARKER in mapping


def decode_secret_refs(value: Any) -> Any:
    """Inverse of :func:`encode_secret_refs`: resolve each reference from the environment."""
    # Plain scalars without a call each, as in encode_secret_refs.
    if isinstance(value, dict):
        mapping = cast(Dict[Any, Any], value)
        if len(mapping) == 1:
            if _is_literal(mapping):
                inner = mapping[LITERAL_MARKER]
                return LiteralStr(inner) if isinstance(inner, str) else literal(inner)
            if _is_marker(mapping):
                return secret(mapping[SECRET_MARKER])
        return {
            k: v if type(v) in _PLAIN_SCALARS else decode_secret_refs(v) for k, v in mapping.items()
        }
    if isinstance(value, list):
        items = cast(List[Any], value)
        return [v if type(v) in _PLAIN_SCALARS else decode_secret_refs(v) for v in items]
    return value


def is_sensitive_key(key: Any) -> bool:
    """True when a config/params key names a credential (``password``, ``auth_token``…)."""
    if not isinstance(key, str):
        return False
    return key.lower() in _SENSITIVE_EXACT or _SENSITIVE_KEY.search(key) is not None


# Query keys that carry a credential in URLs although too short to match as a
# substring of a config key (``?key=…`` on many APIs, a signed URL's ``sig``).
_SENSITIVE_QUERY_EXACT = frozenset({"key", "sig", "signature", "code"})


def is_sensitive_query_key(key: str) -> bool:
    """True when a URL query parameter's value is a credential (``api_key``, ``key``…)."""
    return is_sensitive_key(key) or key.lower() in _SENSITIVE_QUERY_EXACT


def _mask_query(query: str) -> str:
    """The query with credential values masked, the rest kept byte for byte."""
    pairs = query.split("&")
    masked: List[str] = []
    for pair in pairs:
        key, sep, _value = pair.partition("=")
        masked.append(f"{key}={REDACTED}" if sep and is_sensitive_query_key(key) else pair)
    return "&".join(masked)


def mask_url_password(value: str) -> str:
    """``postgresql://u:pw@h/db`` → ``postgresql://u:***@h/db``, and a credential in the
    query (``https://h/x?api_key=k`` → ``?api_key=***``); other strings unchanged."""
    if "://" not in value:
        return value
    value = _URL_WITH_PASSWORD.sub(lambda m: f"{m.group(1)}{REDACTED}@", value)
    base, sep, rest = value.partition("?")
    if not sep or not _URL_SCHEME.match(base):
        return value
    query, hash_sep, fragment = rest.partition("#")
    return f"{base}?{_mask_query(query)}{hash_sep}{fragment}"


def mask_url_passwords_in_text(text: Optional[str]) -> Optional[str]:
    """Hide the password of every ``scheme://user:password@`` URL inside ``text``, and
    the credential values in each URL's query (``?api_key=***``).

    For free text such as an error message or traceback, where a driver may quote
    the connection URL it failed to reach.
    """
    if not text:
        return text
    if "@" in text:
        text = _URL_PASSWORD_IN_TEXT.sub(lambda m: f"{m.group(1)}{REDACTED}@", text)
    if "?" not in text:
        return text
    # httpx's errors quote the request URL, query credentials included.
    return _RUN_IN_TEXT.sub(lambda m: _mask_query_of_run(m.group(0)), text)


def _mask_query_of_run(run: str) -> str:
    """``run`` with the credentials in the query of its first URL masked. In two steps: one
    pattern for both looks for the ``?`` again from every scheme, seconds for a long text."""
    url = _URL_START.search(run)
    return run[: url.start(1)] + mask_url_password(run[url.start(1) :]) if url else run


def mask_url_passwords_in(value: Any) -> Any:
    """:func:`mask_url_passwords_in_text` for every text in JSON-like data, keys too. Counts
    whose keys become the same are added up (reasons to skip that differ in a token only)."""
    if isinstance(value, str):
        return mask_url_passwords_in_text(value)
    if isinstance(value, dict):
        masked: Dict[Any, Any] = {}
        for key, item in cast(Dict[Any, Any], value).items():
            key, item = mask_url_passwords_in(key), mask_url_passwords_in(item)
            both = type(item) is int and type(masked.get(key)) is int
            masked[key] = masked[key] + item if both else item
        return masked
    if isinstance(value, list):
        return [mask_url_passwords_in(v) for v in cast(List[Any], value)]
    return value


# A database driver's error quotes the data of the statement: SQLAlchemy appends the
# bound values, PostgreSQL quotes a value it could not parse and repeats the statement
# (with psycopg2, the values inlined) on a "LINE n:" line with a caret under it. A bound
# value is data (an id, an email in a WHERE clause), never shown (docs: "never the value").
_BOUND_VALUES = re.compile(r"\n?\[parameters: ")
_BOUND_VALUES_END = re.compile(r"\](?=\n|$)")
_QUOTED_INPUT = re.compile(
    r"(invalid input (?:syntax|value) for (?:type|enum) [\w ]{1,200}?: |"
    r"date/time field value out of range: |malformed \w{1,20} literal: |"
    r"\bvalue (?=\"[^\"]*\" is out of range for type))\"(?:[^\"]|\"\")*\"",
    re.IGNORECASE,
)
# "DETAIL:  Failing row contains (…)", "Key (id)=(7) already exists", "CONTEXT:  JSON data,
# line 1: {…": the row and the document themselves.
_ROW_DETAIL = re.compile(
    r"\n?(?:DETAIL:  (?:Failing row contains|Key \()|CONTEXT:  (?:JSON data|COPY )|"
    r"CONTEXT:  unnamed portal parameter).*?"
    # A value can hold line breaks: up to the next part of the message, or its end.
    r"(?=\n(?:DETAIL|HINT|CONTEXT|QUERY|LOCATION|LINE \d+):|\n\[SQL|\n\(Background|"
    r"\n\n(?:The above|During handling|Traceback)|\Z)",
    re.DOTALL,
)
_STATEMENT_CONTEXT = re.compile(r"\n?LINE \d+: [^\n]*(?:\n *\^ *(?=\n|$))?")


def mask_error_text(text: Optional[str]) -> Optional[str]:
    """``text`` (an error message or traceback) without the credentials of the URLs it
    quotes (:func:`mask_url_passwords_in_text`) and without the values a database
    error quotes from its statement: the run's data, not the cause."""
    if not text:
        return text
    text = _without_bound_values(text)
    text = _QUOTED_INPUT.sub(lambda m: m.group(1) + '"…"', text)
    text = _STATEMENT_CONTEXT.sub("", text)
    text = _ROW_DETAIL.sub("", text)
    return mask_url_passwords_in_text(text)


def _without_bound_values(text: str) -> str:
    """Not one pattern: without an end to find, it would look for it from every start again."""
    kept: List[str] = []
    at = 0
    while (start := _BOUND_VALUES.search(text, at)) and (
        end := _BOUND_VALUES_END.search(text, start.end())
    ):
        kept.append(text[at : start.start()])
        at = end.end()
    return "".join(kept) + text[at:]


#: Headers that describe the request, not who sends it: shown inside a secret field.
_PUBLIC_HEADERS = frozenset(
    {
        "accept",
        "accept-encoding",
        "accept-language",
        "cache-control",
        "content-encoding",
        "content-language",
        "content-type",
        "user-agent",
    }
)


def _is_public_header(key: Any) -> bool:
    return isinstance(key, str) and key.lower().replace("_", "-") in _PUBLIC_HEADERS


def _takes_login(key: Any) -> bool:
    return isinstance(key, str) and key.lower() in _SENSITIVE_EXACT


def _redact_secret_value(value: Any, key: Any = None) -> Any:
    """Redact a value that is known to hold a credential, found under ``key``.

    Only a login's pair keeps its username: two ``api_keys`` are two secrets.
    """
    if value is None or value == "" or _is_marker(value):
        return value
    if isinstance(value, SecretRef):
        return encode_secret_refs(value)
    if isinstance(value, str):
        masked = mask_url_password(value)
        if masked != value or _URL_SCHEME.match(value):
            return masked  # a URL: only its password is secret
        return REDACTED
    if isinstance(value, dict):
        # A mapping declared secret (headers): every value but a known-public header's.
        # Only credential-named keys used to be hidden, so a literal X-Key was shown.
        mapping = cast(Dict[Any, Any], value)
        return {
            k: _redact(v, ()) if _is_public_header(k) else _redact_secret_value(v, k)
            for k, v in mapping.items()
        }
    if isinstance(value, (list, tuple)):
        items: List[Any] = list(cast(Any, value))
        if len(items) == 2 and isinstance(items[0], str) and _takes_login(key):
            return [items[0], _redact_secret_value(items[1])]
        return [_redact_secret_value(v) for v in items]
    return REDACTED


def _redact(value: Any, secret_fields: Collection[str]) -> Any:
    if _is_marker(value):
        return value
    if isinstance(value, SecretRef):
        return encode_secret_refs(value)
    if isinstance(value, dict):
        mapping = cast(Dict[Any, Any], value)
        return {
            k: (
                _redact_secret_value(v, k)
                if k in secret_fields or is_sensitive_key(k)
                else _redact(v, ())
            )
            for k, v in mapping.items()
        }
    if isinstance(value, (list, tuple)):
        items = cast(List[Any], value)
        return [_redact(v, ()) for v in items]
    if isinstance(value, str):
        return mask_url_password(value)
    return value


def redact_config(config: Any, secret_fields: Collection[str] = ()) -> Any:
    """Copy of ``config`` with credentials hidden.

    Hidden: the top-level keys named in ``secret_fields``, any key at any depth whose
    name looks like a credential (:func:`is_sensitive_key`), and the password of any
    ``scheme://user:password@host`` string. A :func:`secret` reference is shown as its
    variable name: that is not a secret.
    """
    return _redact(config, secret_fields)


_KEY_SENSITIVITY: Dict[Any, bool] = {}
_KEY_SENSITIVITY_MAX = 4096


def _is_sensitive_key_cached(key: Any) -> bool:
    """:func:`is_sensitive_key`, remembered: records repeat the same few keys."""
    known = _KEY_SENSITIVITY.get(key)
    if known is None:
        known = is_sensitive_key(key)
        if len(_KEY_SENSITIVITY) < _KEY_SENSITIVITY_MAX:
            _KEY_SENSITIVITY[key] = known
    return known


def _redaction_may_change(value: Any) -> bool:
    """False only when ``_redact(value, ())`` is surely equal to ``value`` (encoded).

    Redaction changes a value only below a credential-named key or in a string holding
    a URL (``mask_url_password`` needs ``://``), so with neither anywhere it is a plain
    copy. True means "compare to be sure", not "holds a secret".
    """
    stack: List[Any] = [value]
    while stack:
        item = stack.pop()
        if isinstance(item, str):
            if "://" in item:
                return True
        elif isinstance(item, dict):
            mapping = cast(Dict[Any, Any], item)
            for key, child in mapping.items():
                if _is_sensitive_key_cached(key):
                    return True
                kind: type = type(cast(object, child))
                if kind is str:
                    if "://" in child:
                        return True
                elif kind not in _PLAIN_SCALARS:
                    stack.append(child)
        elif isinstance(item, (list, tuple)):
            stack.extend(cast(List[Any], item))
    return False


def literal_secret_fields(config: Mapping[str, Any], secret_fields: Collection[str]) -> List[str]:
    """Top-level keys of an *encoded* config that hold a literal credential.

    A key counts when redaction would change it: a declared or credential-named field
    with a literal value, or a URL with an inline password. ``secret()`` references
    are already encoded as markers and do not count.

    # ponytail: the comparison redacts and re-encodes the whole field, and planning
    # calls this for every job — a PushPipeline job's config holds its records, so it
    # was most of the planner's time. A field nothing in could change skips it.
    """
    return [
        key
        for key, value in config.items()
        if (key in secret_fields or is_sensitive_key(key) or _redaction_may_change(value))
        and _redact({key: value}, secret_fields) != {key: value}
    ]
