"""How a boto3 S3 client is built: the one place for ``s3_source`` and ``s3_destination``.

Needs the optional boto3, so only those two modules import it.
"""

import inspect
from typing import Any, Dict, Iterable, Mapping, cast

import boto3
from botocore.exceptions import BotoCoreError, ClientError

# What a call raises: an answer that is an error, and (BotoCoreError) no whole answer: a
# timeout, a dropped connection, a body cut short.
CALL_ERRORS = (ClientError, BotoCoreError)

# Keyword arguments of boto3's client() a connector passes on beside its own parameters.
CLIENT_SETTINGS = frozenset(inspect.signature(cast(Any, boto3).Session.client).parameters) - {
    "self",
    "service_name",
}


def check_client_settings(owner: str, names: Iterable[str]) -> None:
    """``TypeError`` for a keyword argument that boto3's client() does not take."""
    unknown = sorted(set(names) - CLIENT_SETTINGS)
    if unknown:
        raise TypeError(
            f"{owner}: unknown setting {', '.join(unknown)}; it takes its own parameters "
            f"and those of boto3.client ({', '.join(sorted(CLIENT_SETTINGS))})"
        )


def client_settings(config: Mapping[str, Any]) -> Dict[str, Any]:
    """The arguments of ``boto3.client`` in a connector's ``config``.

    Without a key id boto3 finds the credentials itself (environment, pod role).
    """
    key_id = config.get("aws_access_key_id") or None
    return {
        **{k: v for k, v in config.items() if k in CLIENT_SETTINGS},
        "region_name": config["region_name"],
        "aws_access_key_id": key_id,
        "aws_secret_access_key": config["aws_secret_access_key"] if key_id else None,
        "endpoint_url": config.get("endpoint_url") or None,
    }
