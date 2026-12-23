from sqlalchemy import make_url

from reflowfy.sources.static import StaticSource
from reflowfy.sources.mock import MockSource


def test_default_split_yields_self():
    from reflowfy.sources.base import BaseSource

    class _PlainSource(BaseSource):
        def fetch(self, runtime_params, limit=None):
            return []

        def health_check(self):
            return True

    src = _PlainSource(config={"k": "v"})
    subs = list(src.split({}))
    assert subs == [src]  # default: one job, identity


def test_static_split_yields_self():
    src = StaticSource([1, 2, 3])
    subs = list(src.split({}))
    assert len(subs) == 1
    assert subs[0].config == {"records": [1, 2, 3]}


def test_static_split_empty_yields_nothing():
    src = StaticSource([])
    assert list(src.split({})) == []


def test_mock_split_by_batch_size():
    src = MockSource(data=[{"i": i} for i in range(25)], batch_size=10)
    subs = list(src.split({}))
    assert len(subs) == 3
    assert [len(s.config["data"]) for s in subs] == [10, 10, 5]
    assert subs[0].fetch({}) == [{"data": {"i": i}} for i in range(10)]


def test_sql_split_id_range(monkeypatch):
    from reflowfy.sources.sql import SqlSource

    src = SqlSource(
        connection_url="sqlite://", query="SELECT * FROM t", id_column="id", batch_size=100
    )

    class _Row:
        def __getitem__(self, i):
            return (0, 250, 250, 0)[i]  # MIN, MAX, COUNT(id), NULL ids

    class _Result:
        def fetchone(self):
            return _Row()

    class _Conn:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, *a, **k):
            return _Result()

    monkeypatch.setattr(
        src,
        "_get_engine",
        lambda: type("E", (), {"connect": lambda self: _Conn(), "url": make_url("sqlite://")})(),
    )

    subs = list(src.split({}))
    bounds = [(s.config["slice"]["lo"], s.config["slice"]["hi"]) for s in subs]
    assert bounds == [(0, 100), (100, 200), (200, 300)]
    assert "BETWEEN" in subs[0].config["query"] or ">=" in subs[0].config["query"]


def test_sql_split_no_id_column_empty_yields_nothing(monkeypatch):
    from reflowfy.sources.sql import SqlSource

    src = SqlSource(connection_url="sqlite://", query="SELECT * FROM t", batch_size=100)

    class _Result:
        def fetchone(self):
            return None  # existence probe finds no rows

    class _Conn:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, *a, **k):
            return _Result()

    monkeypatch.setattr(
        src,
        "_get_engine",
        lambda: type("E", (), {"connect": lambda self: _Conn(), "url": make_url("sqlite://")})(),
    )
    assert list(src.split({})) == []


def test_sql_split_no_id_column_nonempty_yields_self(monkeypatch):
    from reflowfy.sources.sql import SqlSource

    src = SqlSource(connection_url="sqlite://", query="SELECT * FROM t", batch_size=100)

    class _Result:
        def fetchone(self):
            return (1,)  # at least one row exists

    class _Conn:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, *a, **k):
            return _Result()

    monkeypatch.setattr(
        src,
        "_get_engine",
        lambda: type("E", (), {"connect": lambda self: _Conn(), "url": make_url("sqlite://")})(),
    )
    subs = list(src.split({}))
    assert len(subs) == 1
    assert subs[0] is src


def test_api_split_per_id_mode_groups_ids():
    from reflowfy.sources.api import IDBasedAPISource

    src = IDBasedAPISource(
        base_url="http://h", endpoint_template="/u/{id}", ids=[1, 2, 3, 4, 5], batch_size=2
    )
    subs = list(src.split({}))
    assert [s.config["ids"] for s in subs] == [[1, 2], [3, 4], [5]]
    assert all(s.config["base_url"] == "http://h" for s in subs)


def test_api_split_batch_mode_yields_self():
    from reflowfy.sources.api import IDBasedAPISource

    src = IDBasedAPISource(
        base_url="http://h",
        endpoint_template="/batch",
        ids=[1, 2, 3],
        method="POST",
        body={"ids": [1, 2, 3]},
    )
    subs = list(src.split({}))
    assert len(subs) == 1  # one batch request -> one job


def test_s3_split_lists_keys_only(monkeypatch):
    from reflowfy.sources.s3 import S3Source

    src = S3Source(bucket="b", prefix="p/", page_size=2, read_content=False)

    pages = [
        {
            "Contents": [
                {"Key": "p/a", "Size": 1, "ETag": "x", "LastModified": _Dt()},
                {"Key": "p/b", "Size": 1, "ETag": "y", "LastModified": _Dt()},
            ]
        },
        {"Contents": [{"Key": "p/c", "Size": 1, "ETag": "z", "LastModified": _Dt()}]},
    ]

    class _Paginator:
        def paginate(self, **k):
            return iter(pages)

    class _Client:
        def get_paginator(self, n):
            return _Paginator()

    monkeypatch.setattr(src, "_get_client", lambda: _Client())

    subs = list(src.split({}))
    assert [s.config["keys"] for s in subs] == [["p/a", "p/b"], ["p/c"]]


class _Dt:
    def isoformat(self):
        return "t"


def test_s3_split_resolves_templated_config(monkeypatch):
    from reflowfy.sources.s3 import S3Source

    src = S3Source(
        bucket="{{ env }}-data", prefix="logs/{{ env }}/", page_size=2, read_content=False
    )

    pages = [{"Contents": [{"Key": "logs/prod/a", "Size": 1, "ETag": "x", "LastModified": _Dt()}]}]

    class _Paginator:
        def paginate(self, **k):
            return iter(pages)

    class _Client:
        def get_paginator(self, n):
            return _Paginator()

    monkeypatch.setattr(src, "_get_client", lambda: _Client())

    subs = list(src.split({"env": "prod"}))
    assert subs[0].config["bucket"] == "prod-data"
    assert subs[0].config["prefix"] == "logs/prod/"
    assert subs[0].config["keys"] == ["logs/prod/a"]


def test_elastic_split_opens_pit_and_yields_slices(monkeypatch):
    from reflowfy.sources.elastic import ElasticSource

    src = ElasticSource(
        url="http://es:9200", index="logs-*", base_query={"query": {"match_all": {}}}, size=1000
    )
    src.config["num_slices"] = 4

    class _Client:
        def count(self, **k):
            return {"count": 100}

        def open_point_in_time(self, **k):
            return {"id": "PIT123"}

    monkeypatch.setattr(src, "_get_client", lambda: _Client())

    subs = list(src.split({}))
    assert len(subs) == 4
    assert all(s.config["pit_id"] == "PIT123" for s in subs)
    assert [s.config["slice"] for s in subs] == [
        {"id": 0, "max": 4},
        {"id": 1, "max": 4},
        {"id": 2, "max": 4},
        {"id": 3, "max": 4},
    ]


def test_elastic_split_empty_yields_nothing(monkeypatch):
    from reflowfy.sources.elastic import ElasticSource

    src = ElasticSource(
        url="http://es:9200", index="logs-*", base_query={"query": {"match_all": {}}}, size=1000
    )

    class _Client:
        def count(self, **k):
            return {"count": 0}

        def open_point_in_time(self, **k):
            raise AssertionError("must not open a PIT when the query matches no documents")

    monkeypatch.setattr(src, "_get_client", lambda: _Client())
    assert list(src.split({})) == []


def test_elastic_split_single_slice_nonempty_yields_self(monkeypatch):
    from reflowfy.sources.elastic import ElasticSource

    src = ElasticSource(
        url="http://es:9200", index="logs-*", base_query={"query": {"match_all": {}}}, size=1000
    )

    class _Client:
        def count(self, **k):
            return {"count": 5}

    monkeypatch.setattr(src, "_get_client", lambda: _Client())
    subs = list(src.split({}))
    assert len(subs) == 1
    assert subs[0] is src


def test_elastic_fetch_slice_paginates(monkeypatch):
    from reflowfy.sources.elastic import ElasticSource

    src = ElasticSource(url="http://es", index="i", base_query={"query": {"match_all": {}}}, size=2)
    src.config["pit_id"] = "PIT"
    src.config["slice"] = {"id": 0, "max": 2}

    calls = {"n": 0}

    class _Client:
        def search(self, body=None, size=None, **_):
            calls["n"] += 1
            if calls["n"] == 1:
                return {
                    "hits": {
                        "hits": [
                            {"_source": {"a": 1}, "sort": [1]},
                            {"_source": {"a": 2}, "sort": [2]},
                        ]
                    }
                }
            return {"hits": {"hits": []}}

    monkeypatch.setattr(src, "_get_client", lambda: _Client())

    out = src.fetch({})
    assert out == [{"data": {"a": 1}}, {"data": {"a": 2}}]
    assert calls["n"] == 2


def test_elastic_fetch_single_job_scrolls_all_pages(monkeypatch):
    # Default (num_slices=1) job must fetch every doc, not just one `size` page.
    from reflowfy.sources.elastic import ElasticSource

    src = ElasticSource(url="http://es", index="i", base_query={"query": {"match_all": {}}}, size=2)

    pages = [
        {"_scroll_id": "S", "hits": {"hits": [{"_source": {"a": 1}}, {"_source": {"a": 2}}]}},
        {"_scroll_id": "S", "hits": {"hits": [{"_source": {"a": 3}}]}},
        {"_scroll_id": "S", "hits": {"hits": []}},
    ]

    class _Client:
        def search(self, index=None, body=None, scroll=None, size=None, **_):
            return pages[0]

        def scroll(self, scroll_id=None, scroll=None):
            return pages.pop(1) if len(pages) > 1 else pages[-1]

        def clear_scroll(self, scroll_id=None):
            pass

    monkeypatch.setattr(src, "_get_client", lambda: _Client())

    assert src.fetch({}) == [{"data": {"a": 1}}, {"data": {"a": 2}}, {"data": {"a": 3}}]


class _ScanES:
    """Fake ES that counts, opens a PIT, and pages sort keys [0], [1], ... up to n.

    Serves both the split() pre-scan and a window fetch: each hit carries a
    ``sort`` value and a ``_source`` so callers can assert exact documents.
    """

    def __init__(self, n):
        self._n = n
        self.searches = 0

    def count(self, **k):
        return {"count": self._n}

    def open_point_in_time(self, **k):
        return {"id": "PIT"}

    def search(self, body=None, size=None, **_):
        self.searches += 1
        after = body.get("search_after") if body else None
        start = 0 if after is None else after[0] + 1
        hits = [
            {"sort": [i], "_source": {"i": i}} for i in range(start, min(start + size, self._n))
        ]
        return {"hits": {"total": {"value": self._n}, "hits": hits}}


def test_elastic_split_docs_per_job_one_doc_per_window(monkeypatch):
    from reflowfy.sources.elastic import ElasticSource

    src = ElasticSource(
        url="http://es:9200",
        index="logs-*",
        base_query={"query": {"match_all": {}}},
        size=1000,
        docs_per_job=1,
    )
    monkeypatch.setattr(src, "_get_client", lambda: _ScanES(10))

    subs = list(src.split({}))
    assert len(subs) == 10  # one job per doc, no empties
    assert all(s.config["pit_id"] == "PIT" for s in subs)
    # window 0 starts at the beginning; window k resumes after doc k-1.
    assert [s.config["window"] for s in subs] == [
        {"search_after": None if i == 0 else [i - 1], "size": 1} for i in range(10)
    ]


def test_elastic_split_docs_per_job_windows_partition_all_docs(monkeypatch):
    # Every doc lands in exactly one window (no overlap, no gap) when fetched.
    from reflowfy.sources.elastic import ElasticSource

    src = ElasticSource(
        url="http://es:9200",
        index="logs-*",
        base_query={"query": {"match_all": {}}},
        size=1000,
        docs_per_job=3,
    )
    es = _ScanES(10)  # ceil(10/3) == 4 windows of ceil(10/4)==3 (last shorter)
    monkeypatch.setattr(src, "_get_client", lambda: es)

    subs = list(src.split({}))
    assert len(subs) == 4
    fetched = []
    for sub in subs:
        monkeypatch.setattr(sub, "_get_client", lambda: es)
        fetched.extend(d["data"]["i"] for d in sub.fetch({}))
    assert fetched == list(range(10))  # exact cover, in order


def test_elastic_split_docs_per_job_rounds_up(monkeypatch):
    from reflowfy.sources.elastic import ElasticSource

    src = ElasticSource(
        url="http://es:9200",
        index="logs-*",
        base_query={"query": {"match_all": {}}},
        size=1000,
        docs_per_job=100,
    )
    monkeypatch.setattr(src, "_get_client", lambda: _ScanES(950))  # ceil(950/100) == 10
    assert len(list(src.split({}))) == 10


def test_elastic_split_docs_per_job_capped_by_max_slices(monkeypatch):
    from reflowfy.sources.elastic import ElasticSource

    src = ElasticSource(
        url="http://es:9200",
        index="logs-*",
        base_query={"query": {"match_all": {}}},
        size=1000,
        docs_per_job=1,
        max_slices=100,
    )
    monkeypatch.setattr(src, "_get_client", lambda: _ScanES(5000))
    assert len(list(src.split({}))) == 100


def test_elastic_fetch_window_pulls_exact_size(monkeypatch):
    from reflowfy.sources.elastic import ElasticSource

    src = ElasticSource(url="http://es", index="i", base_query={"query": {"match_all": {}}}, size=2)
    src.config["pit_id"] = "PIT"
    src.config["window"] = {"search_after": [4], "size": 3}
    es = _ScanES(100)
    monkeypatch.setattr(src, "_get_client", lambda: es)

    # Resumes after sort [4] and pulls exactly 3 docs, paging by size=2.
    assert src.fetch({}) == [{"data": {"i": 5}}, {"data": {"i": 6}}, {"data": {"i": 7}}]


def test_elastic_split_docs_per_job_single_slice_yields_self(monkeypatch):
    from reflowfy.sources.elastic import ElasticSource

    src = ElasticSource(
        url="http://es:9200",
        index="logs-*",
        base_query={"query": {"match_all": {}}},
        size=1000,
        docs_per_job=1000,
    )

    class _Client:
        def count(self, **k):
            return {"count": 5}  # ceil(5/1000) == 1

        def open_point_in_time(self, **k):
            raise AssertionError("must not open a PIT for a single-slice split")

    monkeypatch.setattr(src, "_get_client", lambda: _Client())
    subs = list(src.split({}))
    assert len(subs) == 1
    assert subs[0] is src


def test_elastic_split_docs_per_job_empty_yields_nothing(monkeypatch):
    from reflowfy.sources.elastic import ElasticSource

    src = ElasticSource(
        url="http://es:9200",
        index="logs-*",
        base_query={"query": {"match_all": {}}},
        size=1000,
        docs_per_job=1,
    )

    class _Client:
        def count(self, **k):
            return {"count": 0}

        def open_point_in_time(self, **k):
            raise AssertionError("must not open a PIT when the query matches no documents")

    monkeypatch.setattr(src, "_get_client", lambda: _Client())
    assert list(src.split({})) == []


# --- PIT keep_alive is independent of `scroll` -------------------------------
# The manager opens the PIT at plan time; workers search it one checkpoint
# batch later. Tying its lifetime to `scroll` (a 2m per-page timeout) expired
# it mid-execution -> ApiError(503, 'search_phase_execution_exception').


class _PitSpyES:
    """Records the keep_alive of every open_point_in_time / search call."""

    def __init__(self, n=10):
        self._n = n
        self.opened = []
        self.searched = []

    def count(self, **k):
        return {"count": self._n}

    def open_point_in_time(self, **k):
        self.opened.append(k.get("keep_alive"))
        return {"id": "PIT"}

    def search(self, body=None, size=None, **_):
        if body and "pit" in body:
            self.searched.append(body["pit"]["keep_alive"])
        after = body.get("search_after") if body else None
        start = 0 if after is None else after[0] + 1
        hits = [
            {"sort": [i], "_source": {"i": i}}
            for i in range(start, min(start + (size or 0), self._n))
        ]
        return {"hits": {"total": {"value": self._n}, "hits": hits}}


def test_elastic_split_pit_uses_pit_keep_alive_not_scroll(monkeypatch):
    from reflowfy.sources.elastic import ElasticSource

    src = ElasticSource(
        url="http://es:9200",
        index="logs-*",
        base_query={"query": {"match_all": {}}},
        scroll="2m",
        size=1000,
        docs_per_job=3,
        pit_keep_alive="45m",
    )
    es = _PitSpyES(10)
    monkeypatch.setattr(src, "_get_client", lambda: es)

    subs = list(src.split({}))

    assert es.opened == ["45m"]
    # the window pre-scan searches the PIT too
    assert es.searched and set(es.searched) == {"45m"}
    # every child job carries it, so the worker sends the same keep_alive
    assert all(s.config["pit_keep_alive"] == "45m" for s in subs)


def test_elastic_split_sliced_pit_uses_pit_keep_alive(monkeypatch):
    from reflowfy.sources.elastic import ElasticSource

    src = ElasticSource(
        url="http://es:9200",
        index="logs-*",
        base_query={"query": {"match_all": {}}},
        scroll="2m",
        size=1000,
        pit_keep_alive="45m",
    )
    src.config["num_slices"] = 2
    es = _PitSpyES(10)
    monkeypatch.setattr(src, "_get_client", lambda: es)

    subs = list(src.split({}))
    assert es.opened == ["45m"]
    assert all(s.config["pit_keep_alive"] == "45m" for s in subs)


def test_elastic_fetch_sends_pit_keep_alive_on_both_pit_paths(monkeypatch):
    from reflowfy.sources.elastic import ElasticSource

    for narrowing in (
        {"window": {"search_after": None, "size": 2}},
        {"slice": {"id": 0, "max": 2}},
    ):
        src = ElasticSource(
            url="http://es",
            index="i",
            base_query={"query": {"match_all": {}}},
            scroll="2m",
            size=2,
            pit_keep_alive="45m",
        )
        src.config["pit_id"] = "PIT"
        src.config.update(narrowing)
        es = _PitSpyES(2)
        monkeypatch.setattr(src, "_get_client", lambda: es)

        src.fetch({})
        assert es.searched, f"no PIT search recorded for {narrowing}"
        assert set(es.searched) == {"45m"}, f"{narrowing} sent {es.searched}"


def test_elastic_fetch_legacy_payload_without_pit_keep_alive_uses_default(monkeypatch):
    # Jobs serialized before pit_keep_alive existed must not fall back to `scroll`.
    from reflowfy.sources.elastic import DEFAULT_PIT_KEEP_ALIVE, ElasticSource

    src = ElasticSource(
        url="http://es", index="i", base_query={"query": {"match_all": {}}}, scroll="2m", size=2
    )
    src.config.pop("pit_keep_alive")
    src.config["pit_id"] = "PIT"
    src.config["window"] = {"search_after": None, "size": 2}
    es = _PitSpyES(2)
    monkeypatch.setattr(src, "_get_client", lambda: es)

    src.fetch({})
    assert set(es.searched) == {DEFAULT_PIT_KEEP_ALIVE}
    assert DEFAULT_PIT_KEEP_ALIVE != "2m"
