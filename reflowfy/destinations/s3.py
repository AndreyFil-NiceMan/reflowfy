"""S3 destination: a job's records as one object, or one object per record."""

import asyncio
import contextlib
import csv
import gzip
import hashlib
import io
import json
from typing import TYPE_CHECKING, Any, Dict, List, Mapping, NamedTuple, Optional, Tuple, cast

import boto3
from boto3.s3.transfer import S3Transfer
from botocore.config import Config
from botocore.exceptions import ClientError, ParamValidationError

from reflowfy.core.async_utils import for_each_concurrently
from reflowfy.core.delivery import current_delivery
from reflowfy.core.exceptions import DestinationError, PermanentDestinationError
from reflowfy.core.health import log_unhealthy
from reflowfy.core.http_errors import is_permanent
from reflowfy.core.record_rate import observing_sends, report_sent
from reflowfy.core.record_steps import default_record_concurrency
from reflowfy.core.record_templates import fill, has_placeholders, json_problem
from reflowfy.core.s3_settings import (
    CALL_ERRORS,
    CLIENT_SETTINGS,
    check_client_settings,
    client_settings,
)
from reflowfy.destinations.api import KEEP_ENCODED_BYTES
from reflowfy.destinations.base import BaseDestination, RetryConfig
from reflowfy.destinations.delivered import mark_written, still_to_send
from reflowfy.observability.logging import get_logger

if TYPE_CHECKING:
    from mypy_boto3_s3.client import S3Client

logger = get_logger(__name__)

#: How a job's records are written in its object, and the MIME type it is stored with.
MIME_TYPES = {
    "json": "application/json",
    "jsonl": "application/x-ndjson",
    "csv": "text/csv; charset=utf-8",
}

MAX_KEY_BYTES = 1024
"""S3's own limit on an object key."""

#: S3 answers these with a 4xx (a new bucket's TemporaryRedirect is a 307), and the same
#: request succeeds later.
_RETRYABLE_CODES = frozenset(
    {
        "RequestTimeout",
        "OperationAborted",
        "ConditionalRequestConflict",
        "IncompleteBody",
        "TemporaryRedirect",
    }
)

#: What says where a record goes, and as what. Not the key id (the framework tells accounts
#: apart by the secret beside it), nor how the client connects.
_IDENTITY = frozenset(
    {
        "bucket",
        "prefix",
        "key",
        "per_record",
        "content_type",
        "body_field",
        "compression_type",
        "endpoint_url",
        "aws_secret_access_key",
    }
)


class _Object(NamedTuple):
    """One object to write, checked before anything is sent."""

    key: str
    #: Positions, in the records being sent, of the records it holds.
    positions: List[int]
    mime_type: str
    content: Optional[bytes]
    #: A large record's body, encoded again when it is sent (``content`` is None): a job of
    #: 200 records of 5 MB would hold another GB until its end.
    value: Any = None


class S3Destination(BaseDestination):
    """
    Writes records to S3, or anything that speaks its API (MinIO, Ceph, ...).

    By default a job's records become **one object** under ``prefix``, named after the job
    and its content: the same job sent again replaces its own object, and no job ever
    replaces another's. ``{field}`` placeholders in ``prefix`` split the job into one
    object per distinct prefix, and a job parked by a record rate limit writes one per
    slice. With ``per_record=True`` each record is an object of its own, at the ``key``
    filled from it.
    """

    reports_acks = True

    def __init__(
        self,
        bucket: str,
        prefix: str = "",
        content_type: str = "json",
        per_record: bool = False,
        key: Optional[str] = None,
        body_field: Optional[str] = None,
        compression_type: Optional[str] = None,
        extra_args: Optional[Mapping[str, Any]] = None,
        aws_access_key_id: Optional[str] = None,
        aws_secret_access_key: Optional[str] = None,
        region_name: str = "us-east-1",
        endpoint_url: Optional[str] = None,
        retry_config: Optional[RetryConfig] = None,
        **kwargs: Any,
    ):
        """
        Initialize S3 destination.

        Args:
            bucket: Bucket to write to. It must exist.
            prefix: The "folder" of the job's objects; a ``/`` is added when missing.
                ``{field}`` placeholders are filled from each record
                (``"orders/region={region}"``).
            content_type: How the job's object holds the records: ``json`` (an array, what
                ``s3_source`` reads by default), ``jsonl`` (one record per line) or
                ``csv`` (a header, then one row per record).
            per_record: Write one object per record, at ``key``: the record as JSON, or a
                ``str``/``bytes`` body as it is.
            key: Per-record mode only: each object's key, with ``{field}`` placeholders
                (``"users/{user_id}.json"``). It is replaced when it exists; of several
                records of a job with one key, the last is written.
            body_field: When set and present on a record, only that field's value is
                written (instead of the whole record).
            compression_type: ``"gzip"`` or None. A job's object then ends in ``.gz``.
            extra_args: What boto3 calls an upload's ``ExtraArgs``:
                ``{"ServerSideEncryption": "aws:kms", "StorageClass": "STANDARD_IA"}``.
            aws_access_key_id: AWS access key (boto3 finds the credentials if not given)
            aws_secret_access_key: AWS secret key
            region_name: AWS region
            endpoint_url: Custom endpoint URL (for S3-compatible services)
            retry_config: Optional retry configuration
            **kwargs: Additional boto3 client params (``aws_session_token``, ``verify``,
                ``config``…); a name boto3 does not take raises
        """
        check_client_settings("s3_destination", kwargs)
        if not isinstance(cast(object, bucket), str) or not bucket:
            raise ValueError(f"s3_destination: bucket must be a non-empty str, got {bucket!r}")
        if content_type not in MIME_TYPES:
            raise ValueError(
                f"s3_destination: content_type {content_type!r} is not one of "
                f"{', '.join(MIME_TYPES)}"
            )
        if compression_type not in (None, "gzip"):
            raise ValueError(
                f"s3_destination: compression_type must be 'gzip' or None, got "
                f"{compression_type!r}"
            )
        if per_record:
            _check_per_record(key, prefix, content_type)
        elif key is not None:
            raise ValueError(
                "s3_destination: key= needs per_record=True. Without it a job's object is "
                "named by the destination, under prefix="
            )
        unknown = sorted(set(extra_args or {}) - set(S3Transfer.ALLOWED_UPLOAD_ARGS))
        if unknown:
            raise ValueError(
                f"s3_destination: extra_args cannot hold {', '.join(unknown)}; it takes "
                f"{', '.join(S3Transfer.ALLOWED_UPLOAD_ARGS)}"
            )
        config = {
            "bucket": bucket,
            "prefix": prefix if not prefix or prefix.endswith("/") else f"{prefix}/",
            "content_type": content_type,
            "per_record": per_record,
            "key": key,
            "body_field": body_field,
            "compression_type": compression_type,
            "aws_access_key_id": aws_access_key_id,
            "aws_secret_access_key": aws_secret_access_key,
            "region_name": region_name,
            "endpoint_url": endpoint_url,
            **kwargs,
        }
        super().__init__(config, retry_config)
        # Not in config, which repr() shows: it may hold an encryption key.
        self._extra_args: Dict[str, Any] = dict(extra_args or {})
        # Under a record rate limit a job's object waits for the tokens of all its records
        # (of its slice, when the job parks), rather than being one small object a second.
        self.record_pacing = "slices" if per_record else "batch"
        self._client: "Optional[S3Client]" = None

    # ------------------------------------------------------------------ the client

    def _connection_key(self) -> str:
        """Same key, same client: the endpoint, credentials and client settings."""
        settings = client_settings(self.config)
        return "s3:" + json.dumps(settings, sort_keys=True, default=_object_key)

    async def _get_client(self) -> "S3Client":
        """The client: the pool's one for these settings, else this destination's."""
        pool = self._active_pool()
        if pool is not None:
            return await self._pooled(pool, self._connection_key(), self._new_client, _close)
        if self._client is None:
            self._client = await self._new_client()
        return self._client

    async def _new_client(self) -> "S3Client":
        settings = client_settings(self.config)
        # boto3 keeps 10 connections and waits a minute for one to open. 32 is as many
        # threads as asyncio.to_thread uses at most.
        defaults = Config(max_pool_connections=32, connect_timeout=10)
        own: Optional[Config] = settings.get("config")
        settings["config"] = defaults if own is None else defaults.merge(own)
        # In a thread: it reads the service's description from disk, tens of milliseconds.
        return await asyncio.to_thread(_open_client, settings)

    # ------------------------------------------------------------------ what is written

    def check_messages(self, records: List[Any]) -> None:
        self._build_objects(records)

    def _build_objects(self, records: List[Any]) -> List[_Object]:
        """Every object of ``records``, or the error the send fails with."""
        if self.config["per_record"]:
            return self._object_per_record(records)
        return self._object_per_prefix(records)

    def _object_per_record(self, records: List[Any]) -> List[_Object]:
        total = len(records)
        objects: Dict[str, _Object] = {}
        for index, record in enumerate(records):
            key = self._filled("key", record, index, total)
            _check_key(key, index, total)
            payload = self._payload(record)
            try:
                content, mime_type = _encode_one(payload)
            except (TypeError, ValueError) as e:
                raise _not_encodable(index, total, "JSON", e) from e
            earlier = objects.pop(key, None)
            positions = [*earlier.positions, index] if earlier else [index]
            large = len(content) > KEEP_ENCODED_BYTES
            objects[key] = _Object(
                key, positions, mime_type, None if large else content, payload if large else None
            )
        if len(objects) < total:
            logger.warning(
                "s3_destination: %d records have %d distinct keys; of those sharing one, only "
                "the last is written",
                total,
                len(objects),
                extra={"event": "s3_key_repeated", "records": total, "objects": len(objects)},
            )
        return list(objects.values())

    def _object_per_prefix(self, records: List[Any]) -> List[_Object]:
        total = len(records)
        content_type: str = self.config["content_type"]
        by_prefix: Dict[str, List[int]] = {}
        for index, record in enumerate(records):
            prefix = self._filled("prefix", record, index, total)
            by_prefix.setdefault(prefix, []).append(index)
        payloads = [self._payload(record) for record in records]
        zipped = self.config["compression_type"] == "gzip"
        delivery = current_delivery()
        position = delivery.position if delivery else 0
        settings = self._settings()
        objects: List[_Object] = []
        for prefix, positions in by_prefix.items():
            encode = _csv if content_type == "csv" else _json_lines
            content = encode(payloads, positions)
            if content_type == "json":  # the same lines, as the items of an array
                content = b"[" + content.rstrip(b"\n").replace(b"\n", b",\n") + b"]\n"
            # The content too, not the job alone: one job may write several objects under a
            # prefix (a parked job's slices, a retry without the records already sent), and
            # its position in the job tells equal slices apart, the settings the equal parts
            # that a record destination writes with different ones.
            digest = hashlib.sha256(b"%d:%s:" % (position, settings) + content).hexdigest()[:16]
            name = f"{delivery.job_id}-{digest}" if delivery else digest
            key = f"{prefix}{name}.{content_type}{'.gz' if zipped else ''}"
            _check_key(key, positions[0], total)
            objects.append(_Object(key, positions, MIME_TYPES[content_type], content))
        return objects

    def _settings(self) -> bytes:
        """What a record destination may set per record, but for how the client connects:
        the same bytes in every process, so a job run again finds its names."""
        return json.dumps(
            {
                **{k: v for k, v in self.config.items() if k not in CLIENT_SETTINGS},
                "account": self.config["aws_access_key_id"],
                "extra_args": self._extra_args,
                "retry": self.retry_config.to_dict(),
            },
            sort_keys=True,
            default=str,
        ).encode("utf-8")

    def _filled(self, setting: str, record: Any, index: int, total: int) -> str:
        """``config[setting]`` with its placeholders filled from ``record``."""
        return fill(
            self.config[setting],
            record,
            owner="s3_destination",
            what=setting,
            index=index,
            total=total,
            encode=_key_value,
        )

    def _payload(self, record: Any) -> Any:
        """What is written of ``record``: ``record[body_field]`` when set and present."""
        body_field = self.config["body_field"]
        if not body_field or not isinstance(record, dict):
            return record
        fields = cast(Dict[str, Any], record)
        return fields.get(body_field, fields)

    # ------------------------------------------------------------------ sending

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        """
        Write the records' objects, up to 16 at a time (``TRANSFORM_CONCURRENCY``).

        Once one has failed no new one starts, and those on the wire finish: a thread cannot
        be stopped, and its object would be written but not marked. Every object is built
        first, so a record that cannot be written fails the job (a
        ValueError, not retried) with nothing written.

        Raises:
            PermanentDestinationError: S3 refused the request itself (not retried).
            DestinationError: any other failure; a retry leaves out the objects written.
        """
        # In threads, all of it: encoding a large job takes seconds, and boto3 is blocking.
        objects = await asyncio.to_thread(self._build_objects, records)
        total = len(records)
        left = set(still_to_send(self, total, "s3_destination"))
        pending = [o for o in objects if o.positions[0] in left]
        client = await self._get_client()
        budget = self.connection_pool.requests if self.connection_pool is not None else None
        sizes: List[int] = []
        failures: List[DestinationError] = []

        async def write(_: int, item: _Object) -> None:
            # A record destination's limit covers all its destinations together.
            async with budget if budget is not None else contextlib.nullcontext():
                if failures:
                    return
                try:
                    sizes.append(await asyncio.to_thread(self._put, client, item))
                except CALL_ERRORS as e:
                    if self._used_pool is not None:
                        self._used_pool.forget_health(self.health_key())
                    failures.append(_failure(e, item, total))
                    return
            for position in item.positions:
                mark_written(self, position)
            if observing_sends():
                await report_sent(self, [records[i] for i in item.positions], metadata)

        concurrency = self.send_concurrency or default_record_concurrency()
        await for_each_concurrently(pending, concurrency, write)
        if failures:
            raise failures[0]
        logger.debug(
            "Wrote %d objects (%d records, %d bytes) to bucket %s",
            len(pending),
            len(left),
            sum(sizes),
            self.config["bucket"],
            extra={
                "event": "s3_objects_written",
                "bucket": self.config["bucket"],
                "objects": len(pending),
                "records": len(left),
                "bytes": sum(sizes),
            },
        )

    def _put(self, client: "S3Client", item: _Object) -> int:
        """Write one object; its size as stored."""
        content = _encode_one(item.value)[0] if item.content is None else item.content
        mime_type = item.mime_type
        if self.config["compression_type"] == "gzip":
            content, mime_type = gzip.compress(content, mtime=0), "application/gzip"
        cast(Any, client).put_object(
            **{"ContentType": mime_type, **self._extra_args},
            Bucket=self.config["bucket"],
            Key=item.key,
            Body=content,
        )
        return len(content)

    # ------------------------------------------------------------------ destination API

    def identity_config(self) -> Dict[str, Any]:
        """``config`` without what does not say where a record goes (:data:`_IDENTITY`)."""
        return {k: v for k, v in self.config.items() if k in _IDENTITY}

    def span_target(self) -> Dict[str, Any]:
        return {"bucket": self.config["bucket"]}

    def health_key(self) -> Optional[str]:
        """One check per bucket and client settings."""
        return f"{self._connection_key()}|{self.config['bucket']}"

    async def health_check(self) -> bool:
        """The bucket exists and answers.

        A 403 is healthy: HeadBucket needs the right to list the bucket, which credentials
        that may only write do not have. Wrong ones fail the write itself.
        """

        async def probe() -> bool:
            try:
                client = await self._get_client()
                await asyncio.to_thread(client.head_bucket, Bucket=self.config["bucket"])
                return True
            except Exception as exc:
                if isinstance(exc, ClientError) and _status(exc) == 403:
                    logger.debug(
                        "S3 destination: not allowed to look at bucket %s; writing to it anyway",
                        self.config["bucket"],
                        extra={"event": "s3_bucket_probe_forbidden"},
                    )
                    return True
                return log_unhealthy(logger, f"S3 destination {self.config['bucket']}", exc)

        return await self._cached_health(probe)

    async def close(self) -> None:
        """Close this destination's own client; a pooled one is only released."""
        await self._release_pooled()
        if self._client is not None:
            client, self._client = self._client, None
            await _close(client)


def _open_client(settings: Dict[str, Any]) -> "S3Client":
    # A session of its own: boto3's default one is not thread-safe.
    client: "S3Client" = cast(Any, boto3).session.Session().client("s3", **settings)
    return client


async def _close(client: "S3Client") -> None:
    client.close()


def _object_key(value: Any) -> str:
    """JSON fallback for a connection key: a botocore ``Config`` is its settings."""
    settings = cast(Dict[str, Any], vars(value))
    return f"{type(value).__name__}{sorted(map(str, settings.items()))}"


def _check_per_record(key: Optional[str], prefix: str, content_type: str) -> None:
    if key is None or not has_placeholders(key):
        raise ValueError(
            "s3_destination: per_record=True needs key= with a {field} placeholder, e.g. "
            "key='users/{user_id}.json': every record would replace the one before"
        )
    if prefix:
        raise ValueError("s3_destination: per_record=True takes the whole key=, not prefix=")
    if content_type != "json":
        raise ValueError(
            "s3_destination: per_record=True writes each record as JSON (or a str or bytes "
            f"body as it is), not {content_type}"
        )


def _key_value(value: Any) -> str:
    """A ``{field}`` of a key. As it is, ``/`` included: a record may hold a path."""
    if value is None:
        raise ValueError("is None")
    text = str(value)
    if not text:
        raise ValueError("is empty")
    text.encode("utf-8")  # a lone surrogate: fill() names the record
    return text


def _check_key(key: str, index: int, total: int) -> None:
    size = len(key.encode("utf-8"))
    if size > MAX_KEY_BYTES:
        raise ValueError(
            f"s3_destination: the key for record {index + 1} of {total} is {size} bytes; "
            f"S3 takes at most {MAX_KEY_BYTES}"
        )


def _not_encodable(index: int, total: int, what: str, error: Exception) -> ValueError:
    return ValueError(
        f"s3_destination: record {index + 1} of {total} is not {what} serializable: "
        f"{json_problem(error)}"
    )


def _json(value: Any) -> bytes:
    text = json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    return text.encode("utf-8")


def _encode_one(value: Any) -> Tuple[bytes, str]:
    """A per-record body and its MIME type: str and bytes as they are, the rest JSON."""
    if isinstance(value, bytes):
        return value, "application/octet-stream"
    if isinstance(value, str):
        return value.encode("utf-8"), "text/plain; charset=utf-8"
    return _json(value), MIME_TYPES["json"]


def _json_lines(payloads: List[Any], positions: List[int]) -> bytes:
    """One JSON value per line. JSON writes a newline inside a string as ``\\n``."""
    lines: List[bytes] = []
    for index in positions:
        try:
            lines.append(_json(payloads[index]) + b"\n")
        except (TypeError, ValueError) as e:
            raise _not_encodable(index, len(payloads), "JSON", e) from e
    return b"".join(lines)


def _csv(payloads: List[Any], positions: List[int]) -> bytes:
    """A header with every record's fields, then a row each; a nested value as JSON."""
    total = len(payloads)
    columns: Dict[str, None] = {}
    rows: List[Dict[str, Any]] = []
    for index in positions:
        payload = payloads[index]
        if not isinstance(payload, dict):
            raise ValueError(
                f"s3_destination: record {index + 1} of {total} is a "
                f"{type(payload).__name__}; a csv row needs an object"
            )
        row = cast(Dict[str, Any], payload)
        columns.update(dict.fromkeys(row))
        try:
            rows.append({name: _cell(value) for name, value in row.items()})
        except (TypeError, ValueError) as e:
            raise _not_encodable(index, total, "CSV", e) from e
    if not columns:
        raise ValueError(
            f"s3_destination: record {positions[0] + 1} of {total} and those written with it "
            "have no fields; a csv needs at least one column"
        )
    text = io.StringIO()
    writer = csv.DictWriter(text, list(columns))
    writer.writeheader()
    writer.writerows(rows)
    return text.getvalue().encode("utf-8")


def _cell(value: Any) -> Any:
    """What the csv module writes for ``value``: anything it would write as a Python repr
    (a dict, a list) is JSON, or refused as JSON refuses it (bytes, a datetime)."""
    if value is None or isinstance(value, (bool, int, float)):
        return value
    text = value if isinstance(value, str) else _json(value).decode("utf-8")
    text.encode("utf-8")  # a lone surrogate
    return text


def _status(error: ClientError) -> int:
    return int(error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0))


def _failure(error: Exception, item: _Object, total: int) -> DestinationError:
    """``error`` as the job's: which record and S3's code, never the key or its message."""
    permanent = isinstance(error, ParamValidationError)
    reason = type(error).__name__
    if isinstance(error, ClientError):
        code = error.response.get("Error", {}).get("Code", "Unknown")
        reason = f"{code} (HTTP {_status(error)})"
        permanent = is_permanent(_status(error)) and code not in _RETRYABLE_CODES
    more = f" and {len(item.positions) - 1} more" if len(item.positions) > 1 else ""
    message = f"could not write record {item.positions[0] + 1} of {total}{more}: {reason}"
    if permanent:
        return PermanentDestinationError(
            "s3",
            f"{message}, not retried: the request itself was refused (check the bucket, the "
            "credentials and extra_args)",
            error,
        )
    return DestinationError("s3", message, error)


def s3_destination(
    bucket: str,
    prefix: str = "",
    content_type: str = "json",
    per_record: bool = False,
    key: Optional[str] = None,
    body_field: Optional[str] = None,
    compression_type: Optional[str] = None,
    extra_args: Optional[Mapping[str, Any]] = None,
    aws_access_key_id: Optional[str] = None,
    aws_secret_access_key: Optional[str] = None,
    region_name: str = "us-east-1",
    endpoint_url: Optional[str] = None,
    retry_config: Optional[RetryConfig] = None,
    **kwargs: Any,
) -> S3Destination:
    """
    Factory function for S3 destination. Needs ``boto3`` (``pip install boto3``).

    Example:
        >>> destination = s3_destination(
        ...     bucket="data-lake",
        ...     prefix="orders/region={data.region}/",  # one object per region and job
        ...     content_type="jsonl",
        ...     body_field="data",  # write record["data"] only
        ... )

        One object per record, at a key of your own:
        >>> destination = s3_destination(
        ...     bucket="profiles",
        ...     per_record=True,
        ...     key="users/{user_id}.json",
        ...     endpoint_url="http://minio:9000",
        ...     aws_access_key_id=secret("S3_KEY_ID"),
        ...     aws_secret_access_key=secret("S3_SECRET"),
        ... )

    A job's object is named ``<job id>-<hash of its content>``, so a job that runs again
    with the same records replaces its own object; with others (a step stamps the time, a
    parked slice is cut anew) it writes another beside it. A request S3 refuses (no such
    bucket, access denied) is not retried; timeouts, connection errors, throttling and 5xx
    are.
    """
    return S3Destination(
        bucket=bucket,
        prefix=prefix,
        content_type=content_type,
        per_record=per_record,
        key=key,
        body_field=body_field,
        compression_type=compression_type,
        extra_args=extra_args,
        aws_access_key_id=aws_access_key_id,
        aws_secret_access_key=aws_secret_access_key,
        region_name=region_name,
        endpoint_url=endpoint_url,
        retry_config=retry_config,
        **kwargs,
    )
