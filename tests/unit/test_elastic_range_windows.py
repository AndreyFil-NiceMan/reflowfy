"""window_mode="range": value-range windows, each job with its own short PIT.

A small fake Elasticsearch (sorted docs, PIT, range + search_after) lets the tests
check the property that matters — every document is read exactly once, including
documents that share a window-boundary value — without a cluster.
"""

import logging
from collections import Counter
from math import floor
from typing import Any, Dict, List, Optional

import pytest

from elastic_transport import ApiResponseMeta, HttpHeaders, NodeConfig
from elasticsearch import ApiError

from reflowfy.core.exceptions import SourceError
from reflowfy.sources import elastic
from reflowfy.sources.elastic import ElasticSource, _first_sort_key, _range_clause


class _FakeEs:
    """Enough of the client for split() and fetch(): count, PIT, sorted search, and the
    field_caps + min/max/histogram/range aggregations range planning asks for.

    ``field_type`` is what ``field_caps`` reports for ``v`` (None: an unmapped field).
    """

    def __init__(self, values: List[Any], order: str = "asc", field_type: Optional[str] = "long"):
        # one doc per entry, "id" is the unique tiebreaker (stands in for _shard_doc)
        self.docs = [{"id": i, "v": v} for i, v in enumerate(values)]
        self.order = order
        self.field_type = field_type
        self.pits: Dict[str, bool] = {}
        self.closed: List[str] = []
        self.opened = 0
        self.fail_open = False
        self.agg_bodies: List[Dict[str, Any]] = []
        self.agg_error: Optional[Exception] = None
        self.asked = 0  # searches, counts and field_caps
        self.max_buckets: Optional[int] = None  # search.max_buckets: refuse past it

    # -- API used by the source
    def count(self, index=None, body=None):
        self.asked += 1
        if body is None:
            return {"count": len(self.docs)}
        return {"count": sum(1 for d in self.docs if self._matches(body["query"], d))}

    def open_point_in_time(self, index=None, keep_alive=None):
        if self.fail_open:
            raise ConnectionError("elasticsearch is down")
        self.opened += 1
        pit = f"pit{self.opened}"
        self.pits[pit] = True
        return {"id": pit}

    def close_point_in_time(self, id=None):
        self.closed.append(id)
        self.pits[id] = False

    def field_caps(self, index=None, fields=None, **extra):
        self.asked += 1
        if self.field_type is None:
            return {"fields": {}}
        return {"fields": {fields: {self.field_type: {"type": self.field_type}}}}

    def search(self, body=None, size=10, index=None, allow_partial_search_results=None):
        assert allow_partial_search_results is False
        self.asked += 1
        if "aggs" in body:
            return self._aggregate(body)
        assert self.pits[body["pit"]["id"]], "search on a closed PIT"
        docs = [d for d in self.docs if self._matches(body["query"], d)]
        rev = self.order == "desc"
        # ES sorts documents without the field last, in either order
        valued = sorted(
            (d for d in docs if d["v"] is not None), key=lambda d: (d["v"], d["id"]), reverse=rev
        )
        docs = valued + sorted((d for d in docs if d["v"] is None), key=lambda d: d["id"])
        total = {"value": len(docs)}
        after = body.get("search_after")
        if after is not None:  # resume after the doc the cursor names (ids are unique)
            at = next(i for i, d in enumerate(docs) if d["id"] == after[1])
            docs = docs[at + 1 :]
        hits = [
            {"_source": {"v": d["v"], "id": d["id"]}, "sort": [d["v"], d["id"]]}
            for d in docs[:size]
        ]
        return {"hits": {"total": total, "hits": hits}}

    def _aggregate(self, body):
        assert body["size"] == 0 and "pit" not in body  # counts only, no PIT
        self.agg_bodies.append(body)
        if self.agg_error is not None:
            raise self.agg_error
        values = [
            d["v"] for d in self.docs if self._matches(body["query"], d) and d["v"] is not None
        ]
        out: Dict[str, Any] = {}
        for name, spec in body["aggs"].items():
            if "value_count" in spec:
                out[name] = {"value": sum(len(v) if isinstance(v, list) else 1 for v in values)}
            elif "min" in spec:
                out[name] = {"value": float(min(values)) if values else None}
            elif "max" in spec:
                out[name] = {"value": float(max(values)) if values else None}
            elif "histogram" in spec:
                out[name] = {"buckets": self._histogram(values, spec["histogram"])}
            else:  # range, each with a histogram inside
                inner = spec["aggs"]["h"]["histogram"]
                ranges = sorted(spec["range"]["ranges"], key=lambda r: r["from"])
                buckets = []
                for r in ranges:
                    inside = [v for v in values if r["from"] <= v < r["to"]]
                    buckets.append(
                        {
                            **r,
                            "doc_count": len(inside),
                            "h": {"buckets": self._histogram(inside, inner)},
                        }
                    )
                out[name] = {"buckets": buckets}
        made = sum(
            len(agg.get("buckets", []))
            + sum(len(b["h"]["buckets"]) for b in agg.get("buckets", []) if "h" in b)
            for agg in out.values()
        )
        if self.max_buckets is not None and made > self.max_buckets:
            raise _api_error()  # too_many_buckets_exception
        return {"hits": {"total": {"value": len(values)}}, "aggregations": out}

    @staticmethod
    def _histogram(values: List[Any], spec: Dict[str, Any]) -> List[Dict[str, Any]]:
        """ES's histogram: key = floor(v / interval) * interval, empty buckets left out."""
        assert spec["min_doc_count"] == 1
        interval = spec["interval"]
        counts = Counter(floor(v / interval) * interval for v in values)
        return [{"key": float(k), "doc_count": n} for k, n in sorted(counts.items())]

    # -- helpers
    def _matches(self, query: Dict[str, Any], doc) -> bool:
        if "match_all" in query:
            return True
        for clause in query["bool"].get("must_not", []):
            if "exists" in clause and doc["v"] is not None:
                return False
        for clause in [*query["bool"].get("must", []), *query["bool"].get("filter", [])]:
            if "exists" in clause and doc["v"] is None:
                return False
            if "bool" in clause or "match_all" in clause:
                if not self._matches(clause, doc):
                    return False
            if "range" in clause:
                bounds = clause["range"]["v"]
                v = doc["v"]
                if v is None:  # a range never matches a document without the field
                    return False
                if "gt" in bounds and not v > bounds["gt"]:
                    return False
                if "lt" in bounds and not v < bounds["lt"]:
                    return False
                if "lte" in bounds and not v <= bounds["lte"]:
                    return False
                if "gte" in bounds and not v >= bounds["gte"]:
                    return False
        return True


def _source(es: _FakeEs, monkeypatch, docs_per_job: int, order: str = "asc", **extra):
    src = ElasticSource(
        url="http://es",
        index="i",
        base_query={"query": {"match_all": {}}, "sort": [{"v": order}]},
        size=4,
        docs_per_job=docs_per_job,
        window_mode="range",
        **extra,
    )
    monkeypatch.setattr(ElasticSource, "_get_client", lambda self: es)
    return src


def _read_all(src: ElasticSource) -> List[int]:
    return [r["data"]["id"] for sub in src.split({}) for r in sub.fetch({})]


@pytest.mark.parametrize("order", ["asc", "desc"])
def test_every_document_read_exactly_once_with_ties_on_boundaries(monkeypatch, order):
    # 7 distinct values, runs of equal values that straddle every window boundary
    values = [1] * 5 + [2] * 6 + [3] * 3 + [4] * 7 + [5] * 2 + [6] * 4 + [7] * 3
    es = _FakeEs(values, order)

    ids = _read_all(_source(es, monkeypatch, docs_per_job=6, order=order))

    assert sorted(ids) == list(range(len(values)))  # none missing, none twice


def test_windows_are_value_ranges_and_cover_the_whole_axis(monkeypatch):
    es = _FakeEs(list(range(1, 41)))
    subs = list(_source(es, monkeypatch, docs_per_job=10).split({}))

    windows = [s.config["window"] for s in subs]
    assert len(windows) == 4
    assert windows[0]["after"] is None and windows[-1]["upto"] is None  # open-ended ends
    for left, right in zip(windows, windows[1:]):
        assert left["upto"] == right["after"]  # adjacent, no gap, no overlap
    assert all(w["mode"] == "range" and w["field"] == "v" for w in windows)
    assert all("pit_id" not in s.config for s in subs)  # nothing shared between jobs


def test_planning_pit_is_closed_and_each_job_closes_its_own(monkeypatch):
    es = _FakeEs(list(range(1, 31)), field_type="keyword")  # planned by the scan
    src = _source(es, monkeypatch, docs_per_job=10)

    subs = list(src.split({}))
    assert es.opened == 1 and es.closed == ["pit1"]  # the plan's PIT is gone

    subs[1].fetch({})
    assert es.opened == 2 and es.closed[-1] == "pit2"


def test_a_numeric_field_is_planned_from_counts_without_a_pit(monkeypatch):
    es = _FakeEs(list(range(1, 31)))
    subs = list(_source(es, monkeypatch, docs_per_job=10).split({}))

    assert es.opened == 0 and len(subs) == 3
    assert len(es.agg_bodies) == 3  # how many values, min/max, then one histogram


def test_a_job_survives_the_planning_pit_being_gone(monkeypatch):
    """The point of the mode: nothing the plan opened is needed to fetch."""
    es = _FakeEs(list(range(1, 31)))
    src = _source(es, monkeypatch, docs_per_job=10)
    subs = list(src.split({}))
    es.pits = {k: False for k in es.pits}  # an ES restart: every PIT destroyed

    assert len(subs[0].fetch({})) > 0  # opens a fresh PIT and reads its window


def test_all_equal_values_collapse_to_few_windows_without_losing_docs(monkeypatch):
    es = _FakeEs([5] * 30)
    ids = _read_all(_source(es, monkeypatch, docs_per_job=10))
    assert sorted(ids) == list(range(30))


def test_fewer_docs_than_docs_per_job_is_a_single_job(monkeypatch):
    es = _FakeEs([1, 2, 3])
    subs = list(_source(es, monkeypatch, docs_per_job=10).split({}))
    assert len(subs) == 1 and es.opened == 0


def test_a_down_cluster_is_a_source_error_not_a_crash(monkeypatch):
    es = _FakeEs(list(range(1, 31)))
    src = _source(es, monkeypatch, docs_per_job=10)
    sub = list(src.split({}))[0]
    es.fail_open = True

    with pytest.raises(Exception) as err:
        sub.fetch({})
    assert "down" in str(err.value) or isinstance(err.value, SourceError)


@pytest.mark.parametrize(
    "sort",
    [None, [], ["_shard_doc"], [{"_doc": "asc"}], ["_score"], [{"a": "asc", "b": "asc"}]],
)
def test_range_mode_needs_a_real_first_sort_field(sort):
    base: Dict[str, Any] = {"query": {"match_all": {}}}
    if sort is not None:
        base["sort"] = sort
    with pytest.raises(SourceError, match="window_mode"):
        _first_sort_key(base)


@pytest.mark.parametrize(
    "sort,expected",
    [
        (["ts"], ("ts", "asc")),
        ([{"ts": "desc"}], ("ts", "desc")),
        ([{"ts": {"order": "desc", "missing": "_last"}}, {"id": "asc"}], ("ts", "desc")),
        ("ts", ("ts", "asc")),
    ],
)
def test_first_sort_key_parsing(sort, expected):
    assert _first_sort_key({"sort": sort})[:2] == expected


def test_range_clause_directions():
    assert _range_clause("v", "asc", 3, 9) == {"range": {"v": {"gt": 3, "lte": 9}}}
    assert _range_clause("v", "desc", 9, 3) == {"range": {"v": {"lt": 9, "gte": 3}}}
    assert _range_clause("v", "asc", None, 9) == {"range": {"v": {"lte": 9}}}
    assert _range_clause("v", "asc", 3, None) == {"range": {"v": {"gt": 3}}}


def test_snapshot_mode_is_unchanged_by_default(monkeypatch):
    es = _FakeEs(list(range(1, 31)))
    src = ElasticSource(
        url="http://es", index="i", base_query={"query": {"match_all": {}}}, docs_per_job=10
    )
    assert src.config.get("window_mode") in (None, "snapshot")
    monkeypatch.setattr(ElasticSource, "_get_client", lambda self: es)
    subs = list(src.split({}))
    assert all("pit_id" in s.config and "mode" not in s.config["window"] for s in subs)


# -- planned from histogram counts ---------------------------------------------------


def _sizes(es: _FakeEs, src: ElasticSource) -> List[int]:
    return [len(sub.fetch({})) for sub in src.split({})]


@pytest.mark.parametrize("order", ["asc", "desc"])
def test_integer_windows_are_exactly_docs_per_job(monkeypatch, order):
    """Integer buckets end on a value (hi - 1), so a window holds exactly its buckets."""
    es = _FakeEs(list(range(1, 101)), order)

    assert _sizes(es, _source(es, monkeypatch, docs_per_job=10, order=order)) == [10] * 10


def test_a_dense_cluster_is_split_again_so_windows_stay_near_docs_per_job(monkeypatch):
    # 1000 docs within 1000 units, 10 spread up to 10^9: the first histogram's buckets
    # are 20 001 wide (ceil((10^9 + 1) / 50 000)), so the cluster is one 1000-doc bucket.
    values = list(range(1000)) + [10**8 * k for k in range(1, 11)]
    es = _FakeEs(values)
    src = _source(es, monkeypatch, docs_per_job=50)

    sizes = _sizes(es, src)

    assert sum(sizes) == len(values)
    assert len(sizes) >= 18 and max(sizes) <= 100  # not one 1000-doc window
    refine = es.agg_bodies[3]["aggs"]["r"]
    assert refine["range"]["ranges"] == [{"from": 0, "to": 20001}]
    assert len(es.agg_bodies) == 4  # how many values, min/max, histogram, one refining round


def test_refining_stops_after_the_last_round(monkeypatch):
    """Decimals can always be split; the rounds are capped, and coverage still holds."""
    values = [1e-9 * k for k in range(200)] + [1e6]
    es = _FakeEs(values, field_type="double")

    ids = _read_all(_source(es, monkeypatch, docs_per_job=5))

    assert sorted(ids) == list(range(len(values)))
    assert len(es.agg_bodies) == 3 + elastic.HISTOGRAM_REFINE_ROUNDS


@pytest.mark.parametrize("order", ["asc", "desc"])
def test_decimal_values_with_ties_are_read_exactly_once(monkeypatch, order):
    values = [round(0.1 * (i % 37), 1) for i in range(300)]
    es = _FakeEs(values, order, field_type="double")

    ids = _read_all(_source(es, monkeypatch, docs_per_job=20, order=order))

    assert sorted(ids) == list(range(300))
    assert es.opened == len(es.closed) == len(es.pits)  # only the jobs' PITs


def test_one_value_everywhere_is_one_window(monkeypatch):
    es = _FakeEs([7] * 40)
    subs = list(_source(es, monkeypatch, docs_per_job=10).split({}))
    assert [(s.config["window"]["after"], s.config["window"]["upto"]) for s in subs] == [
        (None, None)
    ]


def test_max_slices_caps_histogram_windows(monkeypatch):
    es = _FakeEs(list(range(1, 101)))
    subs = list(_source(es, monkeypatch, docs_per_job=1, max_slices=4).split({}))
    assert [len(s.fetch({})) for s in subs] == [25, 25, 25, 25]


def _api_error() -> ApiError:
    meta = ApiResponseMeta(
        status=400,
        http_version="1.1",
        headers=HttpHeaders(),
        duration=0.0,
        node=NodeConfig("http", "es", 9200),
    )
    return ApiError("too_many_buckets_exception", meta=meta, body={})


def _no_values(es: _FakeEs) -> None:
    count = es._aggregate

    def aggregate(body: Any) -> Any:
        if "values" in body["aggs"]:  # how many values the documents hold: not planning
            return count(body)
        return {"aggregations": {"lo": {"value": None}, "hi": {"value": None}}}

    es._aggregate = aggregate


@pytest.mark.parametrize(
    "setup,reason",
    [
        (lambda es: setattr(es, "field_type", "keyword"), "field type keyword"),
        (lambda es: setattr(es, "field_type", None), "field type unknown"),
        (lambda es: setattr(es, "agg_error", _api_error()), "aggregation refused: ApiError"),
        (_no_values, "no values"),
    ],
    ids=["keyword", "unmapped", "refused", "no-values"],
)
def test_falls_back_to_the_scan_and_says_why(monkeypatch, caplog, setup, reason):
    values = [1] * 5 + [2] * 6 + [3] * 3 + [4] * 7 + [5] * 9
    es = _FakeEs(values)
    setup(es)
    caplog.set_level(logging.INFO, logger=elastic.logger.name)

    source = _source(es, monkeypatch, docs_per_job=6)
    jobs = list(source.split({}))
    asked = es.asked
    ids = [r["data"]["id"] for job in jobs for r in job.fetch({})]

    assert sorted(ids) == list(range(len(values)))
    assert es.closed[0] == "pit1"  # the scan's planning PIT, opened and closed
    (planned,) = [r for r in caplog.records if getattr(r, "event", "") == "range_windows_planned"]
    assert planned.method == "scan" and planned.fallback_reason == reason
    assert planned.requests == asked - 1  # but for the count before planning


def test_the_plan_is_logged_with_its_method_and_cost(monkeypatch, caplog):
    es = _FakeEs(list(range(1, 101)))
    caplog.set_level(logging.INFO, logger=elastic.logger.name)

    list(_source(es, monkeypatch, docs_per_job=10).split({}))

    (planned,) = [r for r in caplog.records if getattr(r, "event", "") == "range_windows_planned"]
    assert planned.method == "histogram" and planned.fallback_reason is None
    assert planned.windows == 10 and planned.missing_docs == 0
    assert planned.requests == 5  # type, values each, 2 aggregations, docs without v
    assert "Planned 10 range windows on v by histogram" in planned.getMessage()


# -- documents without the sort field ------------------------------------------------


@pytest.mark.parametrize("field_type", ["long", "keyword"], ids=["histogram", "scan"])
@pytest.mark.parametrize("order", ["asc", "desc"])
def test_documents_without_the_sort_field_get_a_job_of_their_own(monkeypatch, order, field_type):
    values: List[Any] = list(range(1, 41)) + [None] * 7
    es = _FakeEs(values, order, field_type=field_type)
    subs = list(_source(es, monkeypatch, docs_per_job=10, order=order).split({}))

    windows = [s.config["window"] for s in subs]
    assert windows[-1] == {"mode": "range", "field": "v", "order": order, "missing": True}
    assert len(subs) == 5  # 4 windows sized on the 40 docs with v, then the 7 without
    assert sorted(r["data"]["id"] for s in subs for r in s.fetch({})) == list(range(47))
    assert [r["data"]["v"] for r in subs[-1].fetch({})] == [None] * 7


def test_no_document_without_the_field_means_no_extra_job(monkeypatch):
    es = _FakeEs(list(range(1, 41)))
    subs = list(_source(es, monkeypatch, docs_per_job=10).split({}))
    assert len(subs) == 4 and not any(s.config["window"].get("missing") for s in subs)


def test_few_documents_with_the_field_is_one_unwindowed_job(monkeypatch):
    """Too few docs with v to cut windows: one job with no range reads them all."""
    es = _FakeEs([1, 2, 3] + [None] * 30)
    src = _source(es, monkeypatch, docs_per_job=10)
    assert list(src.split({})) == [src] and es.opened == 0


@pytest.mark.parametrize("missing,warned", [(20, False), (21, True)])
def test_many_documents_without_the_field_are_logged(monkeypatch, caplog, missing, warned):
    es = _FakeEs(list(range(1, 41)) + [None] * missing)
    caplog.set_level(logging.INFO, logger=elastic.logger.name)

    list(_source(es, monkeypatch, docs_per_job=10).split({}))

    (planned,) = [r for r in caplog.records if getattr(r, "event", "") == "range_windows_planned"]
    assert planned.missing_docs == missing
    warnings = [r for r in caplog.records if getattr(r, "event", "") == "range_missing_sort_field"]
    assert bool(warnings) is warned  # past 2 x docs_per_job, one job holds them all
    if warned:
        assert warnings[0].getMessage() == (
            "21 documents have no v: one job reads them all (docs_per_job is 10)"
        )


def test_a_job_planned_before_missing_windows_existed_still_reads_its_range(monkeypatch):
    """Payloads already in the database carry no "missing" key: still a plain range."""
    es = _FakeEs(list(range(1, 21)) + [None] * 3)
    src = _source(es, monkeypatch, docs_per_job=10)
    window = {"mode": "range", "field": "v", "order": "asc", "after": None, "upto": 5}
    old = ElasticSource._narrowed(src.config, window=window)
    assert sorted(r["data"]["v"] for r in old.fetch({})) == [1, 2, 3, 4, 5]


@pytest.mark.parametrize("order", ["asc", "desc"])
def test_the_scan_never_takes_an_edge_from_a_document_without_the_field(monkeypatch, order):
    """5 keyword values cut into 4 windows of 2: the scan's last cursor would be the 6th
    document, one without the field (sorted last), whose null edge overlaps windows."""
    es = _FakeEs([1, 2, 3, 4, 5, None, None, None], order, field_type="keyword")
    src = _source(es, monkeypatch, docs_per_job=1, order=order, max_slices=4)

    subs = list(src.split({}))

    assert all(s.config["window"].get("upto", 0) is not None for s in subs[:-2])
    assert sorted(r["data"]["id"] for s in subs for r in s.fetch({})) == list(range(8))


# -- small jobs: buckets coarser than a job ---------------------------------------------


@pytest.mark.parametrize("order", ["asc", "desc"])
def test_a_job_smaller_than_a_bucket_is_cut_inside_it(monkeypatch, order):
    """10 buckets of 100 values for jobs of 30: the edges fall inside buckets, in
    proportion, so every job but the remainder holds exactly 30."""
    monkeypatch.setattr(elastic, "HISTOGRAM_BUCKETS", 10)
    es = _FakeEs(list(range(1000)), order)

    sizes = _sizes(es, _source(es, monkeypatch, docs_per_job=30, order=order))

    expected = [30] * 33 + [10]  # cut from the low end: the remainder is the top window
    assert sizes == (expected if order == "asc" else expected[::-1])


def test_decimal_jobs_smaller_than_a_bucket_are_cut_inside_it(monkeypatch):
    monkeypatch.setattr(elastic, "HISTOGRAM_BUCKETS", 10)
    es = _FakeEs([i / 7 for i in range(700)], field_type="double")

    sizes = _sizes(es, _source(es, monkeypatch, docs_per_job=25))

    assert sum(sizes) == 700 and len(sizes) == 28
    assert all(24 <= n <= 26 for n in sizes), sizes  # decimal edges: within one document


def test_refining_many_heavy_buckets_stays_under_the_bucket_cap(monkeypatch):
    """20 dense clusters far apart: 20 heavy buckets. One request for all of them would
    hold 20 ranges + 2 sub-buckets each = 60 buckets, over a cap of 30, and planning would
    fall back to the scan. Batched, each request stays under it."""
    monkeypatch.setattr(elastic, "HISTOGRAM_BUCKETS", 30)
    values = [k * 10**6 + i for k in range(20) for i in range(50)]
    es = _FakeEs(values)
    es.max_buckets = 30

    subs = list(_source(es, monkeypatch, docs_per_job=10).split({}))

    assert es.opened == 0  # no scan: the plan stayed on histogram counts
    refines = [b["aggs"]["r"]["range"]["ranges"] for b in es.agg_bodies if "r" in b["aggs"]]
    assert len(refines) >= 2 and all(len(r) <= 10 for r in refines)
    assert sorted(r["data"]["id"] for s in subs for r in s.fetch({})) == list(range(1000))


def test_a_decimal_bucket_too_thin_to_cut_inside_is_cut_at_its_end() -> None:
    """Between two adjacent floats there is no value to cut at: the bucket's end is used."""
    from math import nextafter

    thin = elastic._Bucket(1.0, nextafter(1.0, 2.0), 10)
    rest = elastic._Bucket(2.0, 3.0, 10)
    cuts = elastic._cut_buckets([thin, rest], 3, 7, "asc", False)
    assert cuts[0] == thin.hi
    assert cuts == sorted(cuts) and all(c < rest.hi for c in cuts)


# -- round 6: planning errors and empty jobs -------------------------------------------


def test_max_slices_plans_no_empty_job_and_says_it_capped(monkeypatch, caplog):
    # 50 docs capped at 12 windows are 10 windows of 5: the 12-window count planned
    # an empty job at the end, and the cap overrode docs_per_job silently.
    es = _FakeEs(list(range(1, 51)))
    src = ElasticSource(
        url="http://es",
        index="i",
        base_query={"query": {"match_all": {}}},
        docs_per_job=1,
        max_slices=12,
    )
    monkeypatch.setattr(ElasticSource, "_get_client", lambda self: es)
    with caplog.at_level(logging.INFO, logger="reflowfy.sources.elastic"):
        subs = list(src.split({}))
    assert len(subs) == 10 and {s.config["window"]["size"] for s in subs} == {5}
    capped = [r for r in caplog.records if getattr(r, "event", None) == "max_slices_capped"]
    assert capped and getattr(capped[0], "jobs_wanted") == 50 and getattr(capped[0], "jobs") == 10


@pytest.mark.parametrize("bad", [0, -5, True, "0", "ten"])
def test_docs_per_job_below_one_is_refused(bad):
    # 0 and -5 planned one job for the whole query, with no word.
    with pytest.raises(ValueError, match="docs_per_job must be an int >= 1"):
        ElasticSource(url="http://es", index="i", base_query={}, docs_per_job=bad)


@pytest.mark.parametrize("setting", ["size", "max_slices"])
@pytest.mark.parametrize("bad", [0, -1, True, "ten"])
def test_size_and_max_slices_below_one_are_refused(setting: str, bad: object):
    # size=0 read nothing and the run completed with no_data; max_slices=0 planned
    # one job for the whole query, with no word.
    with pytest.raises(ValueError, match=f"{setting} must be an int >= 1"):
        ElasticSource(url="http://es", index="i", base_query={}, **{setting: bad})


def test_a_templated_size_is_checked_once_resolved(monkeypatch):
    src = ElasticSource(
        url="http://es",
        index="i",
        base_query={"query": {"match_all": {}}, "sort": [{"v": "asc"}]},
        size="{{ page }}",
        docs_per_job=5,
        window_mode="range",
    )
    monkeypatch.setattr(ElasticSource, "_get_client", lambda self: _FakeEs(list(range(1, 11))))
    with pytest.raises(ValueError, match="size must be an int >= 1, got '0'"):
        list(src.split({"page": 0}))


def test_a_templated_docs_per_job_is_checked_once_resolved(monkeypatch):
    es = _FakeEs(list(range(1, 11)))
    src = _source(es, monkeypatch, docs_per_job="{{ n }}")
    assert len(list(src.split({"n": 5}))) == 2  # rendered as the text "5"
    with pytest.raises(ValueError, match="docs_per_job must be an int >= 1, got '0'"):
        list(src.split({"n": 0}))


def test_range_on_an_unmapped_sort_field_fails_at_planning(monkeypatch):
    # It planned one job that failed on every worker with "No mapping found".
    es = _FakeEs([None] * 30, field_type=None)
    with pytest.raises(SourceError, match="the sort field 'v' is not mapped in 'i'"):
        list(_source(es, monkeypatch, docs_per_job=10).split({}))


def test_a_mapped_field_no_document_has_is_one_job(monkeypatch):
    es = _FakeEs([None] * 30)
    src = _source(es, monkeypatch, docs_per_job=10)
    assert list(src.split({})) == [src]


def test_the_scan_plans_no_empty_last_window(monkeypatch):
    # Two keyword values: the last edge was the last value, and the window after it
    # was a job with nothing to read.
    es = _FakeEs(["a"] * 20 + ["b"] * 20, field_type="keyword")
    subs = list(_source(es, monkeypatch, docs_per_job=10).split({}))
    assert [(s.config["window"]["after"], s.config["window"]["upto"]) for s in subs] == [
        (None, "a"),
        ("a", None),
    ]
    assert [len(s.fetch({})) for s in subs] == [20, 20]


def test_the_range_sort_error_names_the_rejected_key():
    with pytest.raises(SourceError, match="got '_doc'"):
        _first_sort_key({"sort": ["_doc"]})
    with pytest.raises(SourceError, match="no sort"):
        _first_sort_key({})


# ----- what a range cannot say, or says differently --------------------------------------------


def test_arrays_in_the_sort_field_are_refused(monkeypatch):
    """A range matches a document by any of its values: each window holding one read it."""
    es = _FakeEs([1, [2, 40], *range(3, 50)])
    with pytest.raises(SourceError, match="'v' holds more than one value in some documents"):
        list(_source(es, monkeypatch, docs_per_job=10).split({}))


def test_a_cursor_of_the_query_is_refused(monkeypatch):
    src = _source(_FakeEs(list(range(50))), monkeypatch, docs_per_job=10)
    src.config["base_query"]["search_after"] = [12]
    with pytest.raises(SourceError, match=r'cannot start at base_query\["search_after"\]'):
        list(src.split({}))


def test_a_user_who_may_not_read_the_mapping_is_planned_by_the_scan(monkeypatch):
    es = _FakeEs(list(range(50)))

    def refused(**kwargs: Any) -> Any:
        raise _api_error()

    monkeypatch.setattr(es, "field_caps", refused)
    assert sorted(_read_all(_source(es, monkeypatch, docs_per_job=10))) == list(range(50))
    assert es.opened > 0  # the scan's


def test_min_score_and_runtime_fields_are_counted_with_a_search(monkeypatch):
    """_count takes neither: it counted documents that no job then read, or none at all."""
    asked: List[Dict[str, Any]] = []

    class Client:
        def search(self, **kwargs: Any) -> Dict[str, Any]:
            asked.append(kwargs)
            return {"hits": {"total": {"value": 7}, "hits": []}}

    matching = {"query": {"match_all": {}}, "min_score": 1.5, "runtime_mappings": {"r": {}}}
    assert ElasticSource._count(Client(), {"index": "i"}, matching) == 7
    assert asked[0]["size"] == 0
    assert asked[0]["body"] == {**matching, "track_total_hits": True}


def test_indices_with_both_kinds_of_date_are_sorted_as_one(monkeypatch):
    es = _FakeEs(list(range(50)))
    both = {"fields": {"v": {"date": {"type": "date"}, "date_nanos": {"type": "date_nanos"}}}}
    monkeypatch.setattr(es, "field_caps", lambda **kwargs: both)
    es.agg_error = _api_error()  # dates cut by the scan
    sorts: List[Any] = []
    search = es.search

    def spy(body: Any = None, **kwargs: Any) -> Any:
        sorts.append(body.get("sort"))
        return search(body=body, **kwargs)

    monkeypatch.setattr(es, "search", spy)
    subs = list(_source(es, monkeypatch, docs_per_job=10).split({}))
    first = [sort[0]["v"] for sort in sorts if sort]
    assert first and all(key["numeric_type"] == "date_nanos" for key in first)
    assert all("format" in s.config["window"] for s in subs)


def test_a_bucket_narrower_than_the_fields_precision_is_kept_whole(monkeypatch):
    """A float's range finds none of the documents its histogram counted there."""
    es = _FakeEs([1.0] * 30 + [2.0] * 30 + [900.0] * 5, field_type="float")
    aggregate = es._aggregate

    def nothing_inside(body: Any) -> Any:
        answer = aggregate(body)
        for bucket in answer["aggregations"].get("r", {}).get("buckets", []):
            bucket["doc_count"], bucket["h"] = 0, {"buckets": []}
        return answer

    monkeypatch.setattr(es, "_aggregate", nothing_inside)
    assert sorted(_read_all(_source(es, monkeypatch, docs_per_job=5))) == list(range(65))


def test_fields_that_are_not_whole_numbers_keep_their_edges() -> None:
    assert elastic._fitting_edges([1.5], frozenset({"double"}), "v") == [1.5]


def test_a_range_whose_bounds_are_no_mapping_is_left_alone() -> None:
    assert elastic._fixed_now({"range": {"v": "x"}}, "2026-01-01") == {"range": {"v": "x"}}


def test_a_whole_number_and_a_decimal_index_share_edges_that_fit_both() -> None:
    assert elastic._fitting_edges([7], frozenset({"long", "double"}), "v") == [7]
