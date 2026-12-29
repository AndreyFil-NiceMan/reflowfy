"""Hide credentials in the job, execution, schedule and DLQ rows the manager's routes return.

Nothing here changes a stored row. The columns of an error text are stored masked already
(``store.storable.ErrorText``), but rows of older releases hold it as it was.
"""

from typing import Any, Dict, List, Protocol, cast

from reflowfy.core.runtime_params import RECORDS_PARAM
from reflowfy.core.secrets import mask_error_text, mask_url_passwords_in, redact_config
from reflowfy.factories.source_factory import SourceFactory


def redact_job_payload(payload: Any) -> Any:
    """Copy of a job payload with credentials hidden.

    A v2 job message's ``source`` descriptor is redacted with its source class's
    ``secret_fields``; everything else (``metadata.runtime_params``, or the runtime
    params a DLQ job stores as its payload) by key name and URL passwords.
    """
    if not isinstance(payload, dict):
        return redact_config(payload)
    data = cast(Dict[str, Any], payload)
    redacted: Dict[str, Any] = redact_config({k: v for k, v in data.items() if k != "source"})
    source = data.get("source")
    if isinstance(source, dict):
        redacted["source"] = SourceFactory.redact(cast(Dict[str, Any], source))
    elif "source" in data:
        redacted["source"] = redact_config(source)
    return {k: redacted[k] for k in data}  # keep the key order


#: Fields of an API row (job, execution, schedule, DLQ job) that can hold credentials.
_ROW_FIELDS = ("job_payload", "runtime_params")
#: Free-text fields: an error from a driver may quote its connection URL.
_TEXT_FIELDS = ("error_message", "error_traceback", "hook_error", "error")


def redact_row(row: Dict[str, Any]) -> Dict[str, Any]:
    """Copy of an API row dict with its ``job_payload`` / ``runtime_params`` redacted.

    Every API response that returns job, execution, schedule or DLQ rows goes through
    this, so a credential stored in a job message or passed as a run parameter is not
    handed out to whoever can read the API.
    """
    redacted = dict(row)
    for field in _ROW_FIELDS:
        if field in redacted:
            redacted[field] = redact_job_payload(redacted[field])
    for field in _TEXT_FIELDS:
        if isinstance(redacted.get(field), str):
            redacted[field] = mask_error_text(redacted[field])
    stats = redacted.get("stats")
    if isinstance(stats, dict):
        # A job's stats repeat its error (and each retry's): stored unmasked before the
        # worker masked them, so a row written then still holds a URL's password.
        redacted["stats"] = _redact_stats(cast(Dict[str, Any], stats))
    return redacted


def _redact_stats(stats: Dict[str, Any]) -> Dict[str, Any]:
    # A reason a step gave for skipping can quote a URL too.
    masked = cast(Dict[str, Any], mask_url_passwords_in(stats))
    if isinstance(masked.get("error"), str):
        masked["error"] = mask_error_text(masked["error"])
    history: Any = masked.get("error_history")
    if isinstance(history, list):
        masked["error_history"] = [_mask_entry(entry) for entry in cast(List[Any], history)]
    return masked


def _mask_entry(entry: Any) -> Any:
    if not isinstance(entry, dict):
        return entry
    fields = cast(Dict[str, Any], entry)
    message = fields.get("message")
    return {**fields, "message": mask_error_text(message)} if isinstance(message, str) else fields


class _Row(Protocol):
    def to_dict(self) -> Dict[str, Any]: ...


def public_row(row: _Row) -> Dict[str, Any]:
    """A stored row (job, execution, schedule, DLQ job) as a route returns it: its
    ``to_dict()``, redacted. Routes never return ``to_dict()`` directly."""
    return redact_row(row.to_dict())


#: What ``compact`` does on the lists of queued runs, for their OpenAPI entries.
COMPACT_ROWS = (
    'Give the records pushed to a run as their number, {"count": 1000}. The route of one run '
    "has them all"
)


def compact_row(row: _Row) -> Dict[str, Any]:
    """:func:`public_row` of a queued run, its pushed records as their count, the way an
    execution's ``runtime_params`` show them (``Execution.public_params``)."""
    fields = row.to_dict()
    payload = cast(Dict[str, Any], fields["job_payload"])
    records: Any = payload.get(RECORDS_PARAM)
    if isinstance(records, list):
        count = len(cast(List[Any], records))
        fields["job_payload"] = {**payload, RECORDS_PARAM: {"count": count}}
    return redact_row(fields)
