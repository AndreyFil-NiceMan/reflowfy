"""Structured (ECS) logging setup for reflowfy services.

Where logs go is driven entirely by env (LOG_DESTINATION):
  stdout   -> console only (default)
  elastic  -> the user's Elasticsearch only
  both     -> stdout + Elasticsearch
"""

import json
import logging
import math
import os
import socket
import sys
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple, cast

from reflowfy.core.secrets import (
    mask_error_text,
    mask_url_passwords_in,
    mask_url_passwords_in_text,
)
from reflowfy.observability.context import install_context_filter

# Attributes every LogRecord has. Anything else on a record came from `extra=` or the
# log_context() record factory, and is emitted — so a field passed to a log call can
# never be silently dropped for not being on an allowlist.
_STANDARD_ATTRS = frozenset(logging.LogRecord("", 0, "", 0, "", (), None).__dict__) | {
    "message",
    "asctime",
    "taskName",
}

# Context fields shown in the plain-text format, in this order.
_TEXT_CONTEXT = ("execution_id", "job_id", "pipeline_name", "event")

# Extra keys renamed to their ECS name. Everything else keeps its own name.
_ECS_RENAMES = {"event": "event.action", "reason": "event.reason"}


# Names that are objects in the lines written here (or in the framework's other lines).
_ECS_OBJECTS = frozenset(
    ("error", "event", "host", "kubernetes", "labels", "log", "process", "service", "span", "trace")
)


def _kubernetes_fields() -> Dict[str, Any]:
    """Where in the cluster this process runs: pod, namespace and node.

    The chart passes them from the downward API (POD_NAME, POD_NAMESPACE, NODE_NAME).
    Without POD_NAME, a process that is in Kubernetes still has its pod name as
    HOSTNAME. Outside Kubernetes (docker compose, a laptop) none of these are set, so
    nothing is emitted rather than a container id posing as a pod.
    """
    in_cluster = bool(os.getenv("KUBERNETES_SERVICE_HOST"))
    pod = os.getenv("POD_NAME") or (os.getenv("HOSTNAME") if in_cluster else None)
    fields = {
        "kubernetes.pod.name": pod,
        "kubernetes.namespace": os.getenv("POD_NAMESPACE"),
        "kubernetes.node.name": os.getenv("NODE_NAME"),
    }
    return {k: v for k, v in fields.items() if v}


def _service_version() -> str:
    # Logging is configured while the reflowfy package may itself still be importing.
    try:
        from reflowfy import __version__

        return str(__version__)
    except Exception:
        return "unknown"


def _message(record: logging.LogRecord) -> str:
    """The line's own text, masked for what it was given (``"failed: %s", exc``)."""
    args: Any = record.args or ()
    given = cast(Mapping[str, object], args).values() if isinstance(args, Mapping) else args
    return _masked(record.getMessage(), given)


def _masked(text: str, given: Iterable[object]) -> str:
    """``text`` made of ``given``: an exception quotes what one in ``exc_info`` does, and any
    text can hold a database URL."""
    failed = any(isinstance(value, BaseException) for value in given)
    return (mask_error_text(text) if failed else mask_url_passwords_in_text(text)) or ""


def _text(value: object) -> str:
    """A field that is not text yet."""
    return _masked(str(value), (value,))


class ECSJSONFormatter(logging.Formatter):
    """Render a LogRecord as a single ECS-shaped JSON line.

    Beyond the message it carries: where the line came from (service, version, host,
    pid, pod/namespace/node in Kubernetes, logger, file:line), when it happened (the record's own time, not the time it
    was formatted), the bound ``log_context`` / ``extra=`` fields (execution_id,
    job_id, pipeline_name, ...), ``event`` as ``event.action`` for a stable name to
    filter on, and ``error.type`` / ``error.message`` / ``error.stack_trace``.
    """

    def __init__(self, service_name: str = "reflowfy", environment: str = "local") -> None:
        super().__init__()
        self.service_name = service_name
        self.environment = environment
        self._static: Dict[str, Any] = {
            "service.name": service_name,
            "service.environment": environment,
            "service.version": _service_version(),
            "host.name": os.getenv("HOSTNAME") or socket.gethostname(),
            "process.pid": os.getpid(),
            **_kubernetes_fields(),
        }

    def format(self, record: logging.LogRecord) -> str:
        data: Dict[str, Any] = {
            "@timestamp": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
            "log.level": record.levelname.lower(),
            "logger": record.name,
            "log.origin.file.name": record.filename,
            "log.origin.file.line": record.lineno,
            "log.origin.function": record.funcName,
            "message": _message(record),
            **self._static,
        }
        for key, val in record.__dict__.items():
            if key in _STANDARD_ATTRS or key.startswith("_") or val is None:
                continue
            name = _ECS_RENAMES.get(key, key)
            if name in _ECS_OBJECTS or any(field.startswith(name + ".") for field in data):
                # A scalar named like an ECS object (extra={"service": "api"} beside
                # service.name) makes Elasticsearch reject the whole document, so the
                # line is lost. Keep it, as a label. By name, not only by the fields this
                # line has: {"error": "x"} on the first line of a day made `error` text, and
                # every exception's error.type was refused until the next day's index.
                name = f"labels.{name}"
            data[name] = val
        if record.exc_info:
            exc_type, exc, _tb = record.exc_info
            if exc_type is not None:
                data["error.type"] = exc_type.__name__
            if exc is not None:
                data["error.message"] = mask_error_text(str(exc))
            data["error.stack_trace"] = mask_error_text(self.formatException(record.exc_info))
        # A stray extra must not lose the whole line: _text takes a value JSON has no
        # form for, _plain a key, a NaN (Elasticsearch refuses the line) or a loop.
        try:
            line = json.dumps(data, default=_text, allow_nan=False)
        except (TypeError, ValueError):
            line = json.dumps(_plain(data), default=_text)
        if "://" in line:  # a field of `extra=` can quote a URL: a reason to skip, an address
            line = json.dumps(mask_url_passwords_in(json.loads(line)))
        if "\\ud" not in line:  # no character past the basic plane, whole or cut
            return line
        # Whole pairs become characters again here, so only a cut one is replaced.
        return json.dumps(json.loads(_encodable(json.dumps(json.loads(line), ensure_ascii=False))))


def _plain(value: Any, depth: int = 0) -> Any:
    """``value`` with text for the keys and numbers JSON has no form for, and for what is
    nested deeper than any log field (a dict holding itself)."""
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if depth > 8 and isinstance(value, (dict, list, tuple)):
        return str(cast(object, value))
    if isinstance(value, dict):
        items = cast(Dict[Any, Any], value).items()
        return {str(key): _plain(item, depth + 1) for key, item in items}
    if isinstance(value, (list, tuple)):
        return [_plain(item, depth + 1) for item in cast(List[Any], value)]
    return value


def _encodable(text: str) -> str:
    """``text`` with ``?`` for half a surrogate pair (a message cut inside an emoji): it has
    no UTF-8 form, so stdout and Elasticsearch refuse the whole line."""
    return text.encode("utf-8", "replace").decode("utf-8")


class TextFormatter(logging.Formatter):
    """Human format (LOG_JSON=false) that still shows who/what the line is about."""

    def __init__(self) -> None:
        super().__init__("%(asctime)s - %(name)s - %(levelname)s - %(message)s")
        self.leave_out: Dict[str, Optional[str]] = {}
        """Context fields not to show: with this value, or (None) with any."""

    def formatMessage(self, record: logging.LogRecord) -> str:
        record.message = _message(record)
        return super().formatMessage(record)

    def formatException(self, ei: Any) -> str:
        # As in the JSON line: an exception can quote a database URL with its password, or
        # the values of a statement.
        return mask_error_text(super().formatException(ei)) or ""

    def _left_out(self, key: str, value: object) -> bool:
        return key in self.leave_out and self.leave_out[key] in (None, value)

    def format(self, record: logging.LogRecord) -> str:
        line = super().format(record)
        tags = [
            f"{k}={_text(getattr(record, k))}"
            for k in _TEXT_CONTEXT
            if getattr(record, k, None) and not self._left_out(k, getattr(record, k))
        ]
        # Fields a line asks to show (a SkipRecord/SkipJob's extra=): only in JSON before.
        shown: object = getattr(record, "_text_fields", ())
        if isinstance(shown, tuple):
            for key in cast(Tuple[object, ...], shown):
                tags.append(f"{key}={_text(getattr(record, str(key), None))}")
        return _encodable(f"{line} [{' '.join(tags)}]" if tags else line)


def setup_logging(service_name: str = "reflowfy") -> logging.Logger:
    """Configure the root 'reflowfy' logger. Idempotent per process.

    Honors LOG_DESTINATION (stdout|elastic|both), LOG_LEVEL, LOG_JSON.
    """
    logger = logging.getLogger("reflowfy")
    # log_context fields and the current span's trace.id / span.id on every record,
    # not only once something has called log_context.
    install_context_filter()
    log_level = os.getenv("LOG_LEVEL") or "INFO"
    level = getattr(logging, log_level.strip().upper(), None)
    unknown_level = not isinstance(level, int)
    logger.setLevel(level if isinstance(level, int) else logging.INFO)

    # Idempotent: drop our previously-installed handlers before re-adding.
    for h in list(logger.handlers):
        if getattr(h, "_reflowfy_managed", False):
            logger.removeHandler(h)

    destination = os.getenv("LOG_DESTINATION", "stdout").lower()
    json_logs = os.getenv("LOG_JSON", "true").lower() == "true"
    environment = os.getenv("ENVIRONMENT") or "local"

    want_stdout = destination in ("stdout", "both")
    want_elastic = destination in ("elastic", "both")

    # Guard the footgun: LOG_DESTINATION=elastic with no ELASTIC_LOG_URL would
    # attach an Elastic handler with no client and silently drop every log.
    # Fall back to stdout so logs are never black-holed.
    elastic_misconfigured = want_elastic and not os.getenv("ELASTIC_LOG_URL")
    if elastic_misconfigured:
        want_elastic = False
        want_stdout = True

    # An unrecognized value (typo) must not leave the logger with no handlers.
    unknown_destination = destination not in ("stdout", "elastic", "both")
    if unknown_destination:
        want_stdout = True

    if want_stdout:
        stdout = logging.StreamHandler(sys.stdout)
        stdout.setFormatter(
            ECSJSONFormatter(service_name, environment) if json_logs else TextFormatter()
        )
        stdout._reflowfy_managed = True  # type: ignore[attr-defined]
        logger.addHandler(stdout)

    if want_elastic:
        from reflowfy.observability.elastic_handler import ElasticLogHandler

        es_handler = ElasticLogHandler(service_name=service_name)
        es_handler.setFormatter(ECSJSONFormatter(service_name, environment))
        es_handler._reflowfy_managed = True  # type: ignore[attr-defined]
        logger.addHandler(es_handler)

    logger.propagate = False

    if elastic_misconfigured:
        logger.warning(
            "LOG_DESTINATION=%s requested but ELASTIC_LOG_URL is empty; "
            "falling back to stdout logging.",
            destination,
        )
    if unknown_destination:
        logger.warning(
            "Unrecognized LOG_DESTINATION=%r (expected stdout|elastic|both); "
            "defaulting to stdout.",
            destination,
        )
    if unknown_level:
        logger.warning(
            "Unrecognized LOG_LEVEL=%r (expected DEBUG|INFO|WARNING|ERROR); defaulting to INFO.",
            log_level,
        )
    return logger


def get_logger(name: Optional[str] = None) -> logging.Logger:
    """Return a child of the configured 'reflowfy' logger.

    ``get_logger(__name__)`` in a reflowfy module (``reflowfy.destinations.api``) is that
    name itself: it used to become ``reflowfy.reflowfy.destinations.api``, so a level or
    filter set on ``reflowfy.destinations`` missed it.
    """
    if not name or name == "reflowfy":
        return logging.getLogger("reflowfy")
    if name.startswith("reflowfy."):
        return logging.getLogger(name)
    return logging.getLogger(f"reflowfy.{name}")
