"""Source connectors with job splitting strategies.

Every built-in one is imported here, which registers it: a worker rebuilds a job's source
by its class name (``SourceFactory``).
"""

from typing import TYPE_CHECKING, NoReturn

from reflowfy.sources.base import BaseSource, SourceJob
from reflowfy.core.exceptions import SourceError

# API sources (httpx is a core dependency)
from reflowfy.sources.api import (
    IDBasedAPISource,
    id_based_api_source,
)
from reflowfy.sources.elastic import ElasticSource, elastic_source
from reflowfy.sources.mock import MockSource, mock_source
from reflowfy.sources.sql import SqlSource, sql_source
from reflowfy.sources.static import StaticSource

__all__ = [
    "BaseSource",
    "SourceJob",
    "SourceError",
    "IDBasedAPISource",
    "id_based_api_source",
    "ElasticSource",
    "elastic_source",
    "MockSource",
    "mock_source",
    "SqlSource",
    "sql_source",
    "StaticSource",
]

# Optional S3 source (requires boto3)
try:
    from reflowfy.sources.s3 import S3Source, s3_source

    __all__ += ["S3Source", "s3_source"]
except ImportError:
    if not TYPE_CHECKING:  # or a type checker takes any name for one of this module's

        def __getattr__(name: str) -> NoReturn:
            if name in ("S3Source", "s3_source"):
                raise ImportError(f"reflowfy.sources.{name} needs boto3: pip install boto3")
            raise AttributeError(f"module 'reflowfy.sources' has no attribute {name!r}")
