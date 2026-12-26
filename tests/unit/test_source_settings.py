"""The settings of the built-in sources: checked and typed once, and none lost on the way
to a job."""

from typing import Any, Callable, Dict, List

import pytest

from reflowfy.sources.api import id_based_api_source
from reflowfy.sources.base import BaseSource
from reflowfy.sources.elastic import ElasticSource, elastic_source
from reflowfy.sources.mock import mock_source
from reflowfy.sources.s3 import s3_source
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
