# boto3-stubs marks most response keys NotRequired (Key, Size, ETag...). The S3 API
# always returns them for the calls below. Scoped here so the rule keeps guarding our
# own all-optional TypedDicts (RuntimeParams) everywhere else.
# pyright: reportTypedDictNotRequiredAccess=false
"""AWS S3 source with pagination support."""

import inspect
from typing import TYPE_CHECKING, Any, Dict, Iterator, List, Optional, cast
import boto3
from botocore.exceptions import BotoCoreError, ClientError
from reflowfy.core.literal import literal
from reflowfy.core.types import Records, wrap_as_record
from reflowfy.sources.base import BaseSource
from reflowfy.sources.step_fetch import shared_client
from reflowfy.core.exceptions import SourceError
from reflowfy.core.retry import RetryConfig
from reflowfy.core.health import log_unhealthy
from reflowfy.observability.logging import get_logger

logger = get_logger(__name__)

# What a read raises: an answer that is an error, and (BotoCoreError) no whole answer: a
# timeout, a dropped connection, a body cut short.
_READ_ERRORS = (ClientError, BotoCoreError)

# Keyword arguments of boto3's client() a source passes on beside its own parameters.
CLIENT_SETTINGS = frozenset(inspect.signature(cast(Any, boto3).Session.client).parameters) - {
    "self",
    "service_name",
}


#: The key of a CSV row's fields past the header's last. The csv module's own is None, which
#: JSON writes as "null" and duplicate protection cannot hash.
CSV_EXTRA_FIELDS = "_extra"

CONTENT_TYPES = ("json", "csv", "text", "binary")


def _check_content_type(content_type: Any) -> None:
    """Refuse a type that is not one of :data:`CONTENT_TYPES` (or a template of one).

    ``"JSON"`` and ``"jsonl"`` used to be read as binary, and each file arrived as one
    record holding its text.
    """
    if content_type in CONTENT_TYPES or "{" in str(content_type):
        return
    raise ValueError(
        f"s3_source: content_type {content_type!r} is not one of {', '.join(CONTENT_TYPES)}"
    )


class S3ContentError(SourceError, ValueError):
    """An object whose content cannot be read as its ``content_type``. Names the key,
    never the content. A ``ValueError`` too: bad data fails the same way every time,
    so ``job_retry`` and step retries never retry it."""


if TYPE_CHECKING:
    # boto3.client() is typed by overloads on a literal service name, so the
    # **kwargs call below resolves to Unknown. Name the client type instead.
    from mypy_boto3_s3.client import S3Client


class S3Source(BaseSource):
    """
    AWS S3 source connector with pagination.

    Supports:
    - Listing objects with prefix filtering
    - Continuation token-based pagination
    - Reading object contents (JSON, CSV, text)
    - Runtime parameter resolution (Jinja2)
    """

    # Hidden in API responses; pass it as secret("ENV") to keep it out of job messages.
    secret_fields = ("aws_secret_access_key", "aws_session_token")

    def __init__(
        self,
        bucket: str,
        prefix: str = "",
        file_pattern: Optional[str] = None,
        page_size: int = 1000,
        read_content: bool = True,
        content_type: str = "json",
        aws_access_key_id: Optional[str] = None,
        aws_secret_access_key: Optional[str] = None,
        region_name: str = "us-east-1",
        endpoint_url: Optional[str] = None,
        **kwargs: Any,
    ):
        """
        Initialize S3 source.

        Args:
            bucket: S3 bucket name
            prefix: Object key prefix filter
            file_pattern: Optional glob pattern for filtering (e.g., "*.json")
            page_size: Number of objects to list per page
            read_content: Whether to read object content or just metadata
            content_type: How to read an object: ``json``, ``csv``, ``text`` (UTF-8, a byte order
                mark is dropped) or ``binary`` (bytes; a job's record holds them as base64 text)
            aws_access_key_id: AWS access key (uses env if not provided)
            aws_secret_access_key: AWS secret key (uses env if not provided)
            region_name: AWS region
            endpoint_url: Custom endpoint URL (for S3-compatible services)
            **kwargs: Additional boto3 client params (``aws_session_token``,
                ``verify``, ``use_ssl``…); a name boto3 does not take raises
        """
        unknown = sorted(set(kwargs) - CLIENT_SETTINGS - {"keys"})  # keys: from split()
        if unknown:
            raise TypeError(
                f"s3_source: unknown setting {', '.join(unknown)}; it takes its own parameters "
                f"and those of boto3.client ({', '.join(sorted(CLIENT_SETTINGS))})"
            )
        _check_content_type(content_type)
        config = {
            "bucket": bucket,
            "prefix": prefix,
            "file_pattern": file_pattern,
            "page_size": page_size,
            "read_content": read_content,
            "content_type": content_type,
            "aws_access_key_id": aws_access_key_id,
            "aws_secret_access_key": aws_secret_access_key,
            "region_name": region_name,
            "endpoint_url": endpoint_url,
            **kwargs,
        }
        super().__init__(config)
        self._client: "Optional[S3Client]" = None

    def connection_settings(self, config: Dict[str, Any]) -> Dict[str, Any]:
        """The arguments of ``boto3.client``."""
        key_id = config.get("aws_access_key_id") or None
        return {
            **{k: v for k, v in config.items() if k in CLIENT_SETTINGS},
            "region_name": config["region_name"],
            "aws_access_key_id": key_id,
            "aws_secret_access_key": config["aws_secret_access_key"] if key_id else None,
            "endpoint_url": config.get("endpoint_url") or None,
        }

    def disconnect(self) -> None:
        self._client = None

    def _get_client(self) -> "S3Client":
        """Get or create S3 client."""
        if self._client is None:
            settings = self.connection_settings(self.config)

            def create() -> "S3Client":
                client: "S3Client" = cast(Any, boto3).client("s3", **settings)
                return client

            shared = shared_client(self, settings, create, lambda client: client.close())
            if shared is not None:
                return shared
            self._client = create()
        return self._client

    @staticmethod
    def _matches_pattern(key: str, pattern: Optional[str]) -> bool:
        """Check if key matches file pattern."""
        if not pattern:
            return True

        import fnmatch

        return fnmatch.fnmatch(key.split("/")[-1], pattern)

    @staticmethod
    def _read_object_content(client: "S3Client", resolved: Dict[str, Any], key: str) -> Any:
        """Read and parse object content."""
        bucket = resolved["bucket"]
        content_type = resolved["content_type"]
        _check_content_type(content_type)  # a template, resolved

        try:
            response = client.get_object(Bucket=bucket, Key=key)
            body = response["Body"].read()
        except _READ_ERRORS as e:
            raise SourceError("s3", f"Failed to read object {key}: {e}", e)

        if content_type == "json" and not body.strip():
            # A marker such as _SUCCESS, or a placeholder: no records, not a broken file.
            logger.info(
                "S3 object %s is empty: no records",
                key,
                extra={"event": "s3_object_empty", "key": key},
            )
            return []
        try:
            if content_type == "json":
                import json

                return json.loads(body.decode("utf-8-sig"))
            elif content_type == "csv":
                import csv
                import io

                reader = csv.DictReader(io.StringIO(body.decode("utf-8-sig")))
                name = CSV_EXTRA_FIELDS
                while name in (reader.fieldnames or ()):  # a column of the file's own
                    name = f"_{name}"
                reader.restkey = name
                rows = list(reader)
                extra = sum(name in row for row in rows)
                if extra:
                    logger.warning(
                        "S3 object %s: %d row(s) have more fields than the header; the rest "
                        "of each is a list under %r",
                        key,
                        extra,
                        name,
                        extra={"event": "s3_csv_extra_fields", "key": key, "rows": extra},
                    )
                return rows
            elif content_type == "text":
                return body.decode("utf-8-sig")
            else:
                return body
        except ValueError as e:
            # JSONDecodeError and UnicodeDecodeError are ValueErrors; their messages hold
            # positions and a byte value, never the content. They used to fail the job
            # without naming the object, so one bad file among many was hard to find.
            raise S3ContentError(
                "s3", f"object {key} is not valid {content_type}: {type(e).__name__}: {e}", e
            ) from e

    def fetch(self, runtime_params: Any, limit: Optional[int] = None) -> Records:
        """
        Fetch data from S3 (local mode).

        Args:
            runtime_params: Runtime parameters for template resolution
            limit: Optional limit for testing

        Returns:
            List of records (object contents or metadata)
        """
        resolved_config = self.resolve_parameters(runtime_params)
        if resolved_config is None:
            raise SourceError("s3", "No valid configuration resolved", None)

        client = self.filled(resolved_config)._get_client()
        explicit_keys = resolved_config.get("keys")
        if explicit_keys:
            records: Records = []
            for key in explicit_keys:
                if resolved_config["read_content"]:
                    content = self._read_object_content(client, resolved_config, key)
                    if isinstance(content, list):
                        records.extend(wrap_as_record(item) for item in cast(List[Any], content))
                    else:
                        records.append(wrap_as_record(content))
                else:
                    records.append(wrap_as_record({"key": key}))
                if limit and len(records) >= limit:
                    return records[:limit]
            return records

        bucket = resolved_config["bucket"]
        pattern = resolved_config.get("file_pattern")
        prefix = resolved_config["prefix"]
        read_content = resolved_config["read_content"]

        records = []

        try:
            paginator = client.get_paginator("list_objects_v2")
            page_iterator = paginator.paginate(
                Bucket=bucket,
                Prefix=prefix,
                PaginationConfig={"PageSize": min(limit or 1000, 1000)},
            )

            for page in page_iterator:
                for obj in page.get("Contents", []):
                    if not self._matches_pattern(obj["Key"], pattern):
                        continue

                    if read_content:
                        content = self._read_object_content(client, resolved_config, obj["Key"])
                        if isinstance(content, list):
                            records.extend(
                                wrap_as_record(item) for item in cast(List[Any], content)
                            )
                        else:
                            records.append(wrap_as_record(content))
                    else:
                        records.append(
                            wrap_as_record(
                                {
                                    "key": obj["Key"],
                                    "size": obj["Size"],
                                    "last_modified": obj["LastModified"].isoformat(),
                                    "etag": obj["ETag"],
                                }
                            )
                        )

                    if limit and len(records) >= limit:
                        return records[:limit]

            return records

        except _READ_ERRORS as e:
            raise SourceError("s3", f"Failed to fetch data: {e}", e)

    def split(self, runtime_params: Dict[str, Any]) -> Iterator["S3Source"]:
        """List object keys (metadata-only) and yield page_size key batches."""
        try:
            yield from self._plan(runtime_params)
        except _READ_ERRORS as e:  # a missing bucket, a refused key: as in fetch
            raise SourceError("s3", f"Failed to plan jobs: {e}", e) from e

    def _plan(self, runtime_params: Dict[str, Any]) -> Iterator["S3Source"]:
        resolved = self.resolve_parameters(runtime_params) or self.config
        client = self.filled(resolved)._get_client()
        pattern = resolved.get("file_pattern")
        page_size = resolved.get("page_size", 1000)
        paginator = client.get_paginator("list_objects_v2")
        pages = paginator.paginate(
            Bucket=resolved["bucket"],
            Prefix=resolved["prefix"],
            PaginationConfig={"PageSize": page_size},
        )
        for page in pages:
            keys = [
                o["Key"]
                for o in page.get("Contents", [])
                if self._matches_pattern(o["Key"], pattern)
            ]
            if not keys:
                continue
            # The whole config, so nothing (extra boto3 kwargs included) is lost.
            yield S3Source.from_config({**resolved, "page_size": page_size, "keys": literal(keys)})

    def health_check(self) -> bool:
        """Check S3 bucket accessibility."""
        try:
            client = self._get_client()
            client.head_bucket(Bucket=self.config["bucket"])
            return True
        except Exception as exc:
            return log_unhealthy(logger, "S3 source", exc)


def s3_source(
    bucket: str,
    prefix: str = "",
    file_pattern: Optional[str] = None,
    page_size: int = 1000,
    read_content: bool = True,
    content_type: str = "json",
    aws_access_key_id: Optional[str] = None,
    aws_secret_access_key: Optional[str] = None,
    region_name: str = "us-east-1",
    endpoint_url: Optional[str] = None,
    retry: Optional[RetryConfig] = None,
    **kwargs: Any,
) -> S3Source:
    """
    Factory function for S3 source.

    Example:
        >>> source = s3_source(
        ...     bucket="my-data-bucket",
        ...     prefix="logs/{{ date }}/",
        ...     file_pattern="*.json",
        ...     page_size=100,
        ...     read_content=True,
        ...     content_type="json"
        ... )

    ``retry`` (a :class:`RetryConfig`) retries a failed fetch inside the job. Other
    keyword arguments go to ``boto3.client`` (``aws_session_token``, ``verify``…).
    """
    return S3Source(
        bucket=bucket,
        prefix=prefix,
        file_pattern=file_pattern,
        page_size=page_size,
        read_content=read_content,
        content_type=content_type,
        aws_access_key_id=aws_access_key_id,
        aws_secret_access_key=aws_secret_access_key,
        region_name=region_name,
        endpoint_url=endpoint_url,
        **kwargs,
    ).with_retry(retry)
