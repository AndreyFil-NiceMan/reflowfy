"""A job message by reference: for a job too large for Kafka, everything but its data.

The whole message is in ``jobs.job_payload`` already, so the manager sends the small part
and the worker reads the rest from the row. It has a ``schema_version`` of its own: a
worker from before it exists refuses the message without touching the job, which is then
sent again once its dispatch lease expires (version 2 without a source would be claimed
and failed). So upgrade the workers before the manager.
"""

from typing import Any, Dict

REFERENCE_SCHEMA_VERSION = 3

# What holds the job's data. Everything else travels, so whatever the manager adds to a
# message when it sends it (total_batches, record_budget) reaches the worker.
_DATA = ("source", "job_params")
_METADATA_DATA = ("runtime_params",)


def reference_to(message: Dict[str, Any]) -> Dict[str, Any]:
    """The message to send instead of ``message``, whose data the worker loads."""
    metadata: Dict[str, Any] = message.get("metadata") or {}
    return {
        **{key: value for key, value in message.items() if key not in _DATA},
        "schema_version": REFERENCE_SCHEMA_VERSION,
        "metadata": {k: v for k, v in metadata.items() if k not in _METADATA_DATA},
    }


def resolve_reference(reference: Dict[str, Any], saved: Dict[str, Any]) -> Dict[str, Any]:
    """The message ``reference`` stands for, given the job's ``saved`` payload."""
    return {
        **saved,
        **reference,
        "schema_version": saved.get("schema_version"),
        "metadata": {**(saved.get("metadata") or {}), **(reference.get("metadata") or {})},
    }
