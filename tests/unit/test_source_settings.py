"""The settings of the built-in sources: checked and typed once, and none lost on the way
to a job."""

import inspect
import sqlite3
from types import SimpleNamespace
from typing import Any, Callable, Dict, List, Set

import pytest

from reflowfy.sources.api import IDBasedAPISource, id_based_api_source
from reflowfy.sources.base import BaseSource
from reflowfy.sources.elastic import ElasticSource, elastic_source
from reflowfy.sources.mock import MockSource, mock_source
from reflowfy.sources.s3 import S3Source, s3_source
from reflowfy.sources.sql import SqlSource, sql_source
from test_elastic_range_windows import _FakeEs

QUERY: Dict[str, Any] = {"query": {"match_all": {}}, "sort": [{"v": "asc"}]}


@pytest.mark.parametrize("window_mode", ["snapshot", "range"])
def test_a_templated_page_size_reaches_the_jobs_as_a_number(
    monkeypatch: pytest.MonkeyPatch, window_mode: str
) -> None:
    """The jobs were planned with ``size="4"``, and each failed comparing it with a number."""
    es = _FakeEs(list(range(20)))
    monkeypatch.setattr(ElasticSource, "_get_client", lambda self: es)
    source = elastic_source(
        "http://es", "i", QUERY, size="{{ n }}", docs_per_job=10, window_mode=window_mode
    )

    jobs = list(source.split({"n": 4}))

    assert [job.config["size"] for job in jobs] == [4, 4]
    assert [r["data"]["id"] for job in jobs for r in job.fetch({})] == list(range(20))


def test_any_template_is_checked_once_filled(monkeypatch: pytest.MonkeyPatch) -> None:
    es = _FakeEs(list(range(20)))
    monkeypatch.setattr(ElasticSource, "_get_client", lambda self: es)
    source = elastic_source(
        "http://es", "i", QUERY, docs_per_job="{% if all %}20{% else %}5{% endif %}"
    )
    assert len(list(source.split({"all": False}))) == 4
    assert list(source.split({"all": True})) == [source]


@pytest.mark.parametrize("num_slices, jobs", [("3", 3), (0, 1)])
def test_slices_may_be_text(monkeypatch: pytest.MonkeyPatch, num_slices: Any, jobs: int) -> None:
    es = _FakeEs(list(range(20)))
    monkeypatch.setattr(ElasticSource, "_get_client", lambda self: es)
    source = elastic_source("http://es", "i", QUERY, num_slices=num_slices)
    assert len(list(source.split({}))) == jobs


@pytest.mark.parametrize(
    "build",
    [
        lambda n: s3_source("b", page_size=n),  # planned no job: the run ended with no data
        lambda n: mock_source([{"a": 1}], batch_size=n),
        lambda n: id_based_api_source("http://a", "/i/{id}", ids=[1], batch_size=n),
    ],
)
@pytest.mark.parametrize("bad", [0, -1, True, "many"])
def test_a_size_below_one_is_refused(build: Callable[[Any], BaseSource], bad: Any) -> None:
    with pytest.raises(ValueError, match="_size must be an int >= 1, got"):
        build(bad)


def test_an_s3_page_size_of_none_is_boto3s_own() -> None:
    source = s3_source("b", **{"page_size": None})
    assert source.resolve_parameters({})["page_size"] is None


def test_a_templated_api_batch_size_plans_the_jobs() -> None:
    source = id_based_api_source("http://a", "/i/{id}", ids=[1, 2, 3], batch_size="{{ n }}")
    ids: List[Any] = [job.config["ids"] for job in source.split({"n": 2})]
    assert ids == [[1, 2], [3]]
    with pytest.raises(ValueError, match="id_based_api: batch_size must be an int >= 1, got '0'"):
        list(source.split({"n": 0}))


def _every_setting(source: BaseSource) -> List[Dict[str, Any]]:
    """Per job, the settings of ``source`` its own config lacks or has with another value."""
    lost: List[Dict[str, Any]] = []
    for job in source.split({}):
        assert job is not source
        lost.append({k: v for k, v in source.config.items() if job.config.get(k, ...) != v})
    assert lost
    return lost


def test_every_elasticsearch_setting_reaches_every_job(monkeypatch: pytest.MonkeyPatch) -> None:
    client = {"request_timeout": 7, "ca_certs": "/ca", "api_key": "k"}
    own = {"scroll": "9m", "pit_keep_alive": "8m", "size": 3, "verify_certs": False}
    monkeypatch.setattr(ElasticSource, "_get_client", lambda self: _FakeEs(list(range(20))))
    plans = [
        {"docs_per_job": 5, "max_slices": 9, "window_mode": "snapshot"},
        {"docs_per_job": 5, "max_slices": 9, "window_mode": "range"},
        {"num_slices": 2},
    ]
    for plan in plans:
        source = ElasticSource("http://es", "i", QUERY, auth=("u", "p"), **own, **client, **plan)
        # How to plan is the manager's; nothing else may be left behind.
        assert all(set(lost) == set(plan) for lost in _every_setting(source))


def test_every_sql_setting_reaches_every_job(tmp_path: Any) -> None:
    url = f"sqlite:///{tmp_path}/t.db"
    with sqlite3.connect(tmp_path / "t.db") as db:
        db.execute("CREATE TABLE t (id INTEGER)")
        db.executemany("INSERT INTO t VALUES (?)", [(i,) for i in range(6)])
    source = SqlSource(
        url, "SELECT * FROM t", id_column="id", batch_size=2, echo=False, pool_recycle=9
    )
    # A window is another statement: rendered, bound and not split again.
    changed = {"query", "id_column", "params", "template"}
    assert all(set(lost) == changed for lost in _every_setting(source))


def test_every_s3_api_and_mock_setting_reaches_every_job() -> None:
    bucket = s3_source(
        "b", "p/", "*.json", 2, False, "text", "id", "key", "eu", "http://s3", verify=False
    )
    pages = [{"Contents": [{"Key": "p/a.json"}]}]
    client = SimpleNamespace(
        get_paginator=lambda name: SimpleNamespace(paginate=lambda **kwargs: pages)
    )
    setattr(bucket, "_client", client)
    assert _every_setting(bucket) == [{}]
    api = id_based_api_source("http://a", "/i/{id}", ids=[1, 2], batch_size=1, params={"q": 1})
    assert all(set(lost) == {"ids"} for lost in _every_setting(api))
    mock = mock_source([{"a": 1}, {"a": 2}], batch_size=1)
    assert all(set(lost) == {"data"} for lost in _every_setting(mock))


@pytest.mark.parametrize(
    "factory, source_class, only_factory, only_class",
    [
        # How to plan: read by split() alone, so the constructor takes them as **kwargs.
        (elastic_source, ElasticSource, {"docs_per_job", "max_slices", "window_mode"}, set()),
        (sql_source, SqlSource, set(), {"template"}),  # off for a planned slice only
        (s3_source, S3Source, set(), set()),
        (id_based_api_source, IDBasedAPISource, set(), set()),
        (mock_source, MockSource, set(), set()),
    ],
)
def test_a_factory_takes_what_its_source_takes(
    factory: Any, source_class: Any, only_factory: Set[str], only_class: Set[str]
) -> None:
    """``id_based_api_source`` had no ``timeout``, so nobody could change it."""

    def settings(function: Any, without: Set[str]) -> Dict[str, Any]:
        parameters = inspect.signature(function).parameters.items()
        return {name: p.default for name, p in parameters if name not in without}

    assert settings(factory, only_factory | {"retry"}) == settings(source_class, only_class)


def test_the_api_timeout_reaches_the_client() -> None:
    source = id_based_api_source("http://a", "/i/{id}", ids=[1], timeout=5)
    assert source._get_client().timeout.read == 5
