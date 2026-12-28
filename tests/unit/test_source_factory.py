"""Round-trip (type, config) -> instance for every built-in source."""

import subprocess
import sys

import pytest

from reflowfy.factories.source_factory import SourceFactory
from reflowfy.sources.static import StaticSource
from reflowfy.sources.mock import MockSource
from reflowfy.sources.api import IDBasedAPISource
from reflowfy.sources.sql import SqlSource


def test_serialize_returns_type_and_config():
    src = StaticSource([1, 2, 3])
    serialized = SourceFactory.serialize(src)
    assert serialized == {"type": "StaticSource", "config": {"records": [1, 2, 3]}}


def test_roundtrip_static_source():
    src = StaticSource([{"a": 1}])
    rebuilt = SourceFactory.create("StaticSource", src.config)
    assert isinstance(rebuilt, StaticSource)
    assert rebuilt.config == src.config


def test_roundtrip_mock_source():
    src = MockSource(data=[{"x": 1}], batch_size=5)
    rebuilt = SourceFactory.create("MockSource", src.config)
    assert isinstance(rebuilt, MockSource)
    assert rebuilt.config == src.config


def test_roundtrip_api_source():
    src = IDBasedAPISource(base_url="http://h", endpoint_template="/u/{id}", ids=[1, 2])
    rebuilt = SourceFactory.create("IDBasedAPISource", src.config)
    assert isinstance(rebuilt, IDBasedAPISource)
    assert rebuilt.config == src.config


def test_roundtrip_sql_source():
    src = SqlSource(connection_url="sqlite://", query="SELECT 1", id_column="id")
    rebuilt = SourceFactory.create("SqlSource", src.config)
    assert isinstance(rebuilt, SqlSource)
    assert rebuilt.config == src.config


def test_unknown_type_raises():
    with pytest.raises(ValueError, match="Unknown source type"):
        SourceFactory.create("NopeSource", {})


def test_a_worker_without_boto3_is_told_to_install_it():
    """It said the source had to be in the project's sources/ directory."""
    script = (
        "import sys; sys.modules['boto3'] = None\n"
        "from reflowfy.factories.source_factory import SourceFactory\n"
        "assert 'ElasticSource' in SourceFactory._registry\n"
        "SourceFactory.create('S3Source', {'bucket': 'b'})\n"
    )
    done = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
    assert "Unknown source type: 'S3Source'" in done.stderr
    assert "pip install boto3" in done.stderr


def test_an_s3_source_that_is_not_registered_names_the_extra(monkeypatch):
    monkeypatch.delitem(SourceFactory._registry, "S3Source")
    with pytest.raises(ValueError, match=r"needs boto3 on every service: pip install"):
        SourceFactory.create("S3Source", {"bucket": "b"})


def test_the_s3_source_without_boto3_names_the_package():
    """It was None, so a call said that 'NoneType' is not callable."""
    script = (
        "import sys; sys.modules['boto3'] = None\n"
        "import reflowfy.sources\n"
        "print(hasattr(reflowfy.sources, 'nope'), 's3_source' in reflowfy.sources.__all__)\n"
        "from reflowfy.sources import s3_source\n"
    )
    done = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
    assert done.stdout.split() == ["False", "False"]
    assert "ImportError: reflowfy.sources.s3_source needs boto3: pip install boto3" in done.stderr
