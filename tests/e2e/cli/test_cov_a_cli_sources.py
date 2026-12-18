"""`reflowfy test` reading the built-in sources from the real services, case by case.

The preview plans with the source's own ``split()`` and fetches every job with its
``fetch()``, as the manager and the workers do, so each case runs a planning strategy
(sliced scroll, composite pages, range and snapshot windows, id-range windows, per-ID
batches) and the fetch it plans for against Elasticsearch, Postgres or the mock API.
"""

import os
from typing import Dict, List, Optional, Tuple

import pytest

from tests.e2e.cli import cov_a_project as P
from tests.e2e.cli.conftest import live_env
from tests.e2e.cli.cov_a_data import seed_elasticsearch, seed_sql

MOCK_API = os.getenv("E2E_MOCK_API_URL", "http://localhost:8092")


@pytest.fixture(scope="module", autouse=True)
def _data(_stack_is_up_module: None) -> None:
    seed_elasticsearch()
    seed_sql()


@pytest.fixture(scope="module")
def _stack_is_up_module() -> None:
    import httpx

    from tests.e2e.cli.conftest import ELASTICSEARCH

    try:
        httpx.get(f"{ELASTICSEARCH}/_cluster/health", timeout=5).raise_for_status()
    except httpx.HTTPError as exc:
        pytest.skip(f"Elasticsearch not reachable: {exc}")


def preview(project, pipeline: str, case: str, *extra: str, limit: Optional[int] = None):
    """`reflowfy test <pipeline> -p case=<case> --dry-run --json` against the services."""
    args = ["test", pipeline, "--no-input", "--dry-run", "--json", "-p", f"case={case}", *extra]
    if limit is not None:
        args += ["--limit", str(limit)]
    return project.cli(*args, env={**live_env(), "MOCK_API_URL": MOCK_API})


def totals(result) -> Tuple[int, int]:
    """(records fetched, jobs run) over every batch of the report."""
    batches: List[Dict] = result.json["batches"]
    return sum(b["records_fetched"] for b in batches), sum(b["jobs"] for b in batches)


# (case, limit, records fetched, jobs)
ES_OK = [
    ("scroll", None, 60, 1),
    ("scroll", 10, 10, 1),
    ("slices", None, 60, 3),
    ("slices", 5, 5, 1),
    ("search_after", None, 50, 1),
    ("search_after", 5, 5, 1),
    ("composite", None, 3, 1),
    ("composite", 2, 2, 1),
    ("composite_jobs", None, 3, 2),
    ("composite_jobs", 1, 1, 1),
    ("composite_nested", None, 1, 1),
    ("range_asc", None, 60, 3),
    ("range_asc", 5, 5, 1),
    ("range_desc", None, 60, 3),
    ("range_one_window", None, 60, 1),
    ("snapshot", None, 60, 3),
    ("snapshot", 5, 5, 1),
    ("snapshot_one_window", None, 60, 1),
    ("empty", None, 0, 0),
]


@pytest.mark.parametrize("case,limit,fetched,jobs", ES_OK)
def test_elastic_cases(project, case, limit, fetched, jobs):
    project.write_pipeline("cov_a_es", P.ES_SOURCES)
    result = preview(project, "cov_a_es", case, limit=limit)
    assert result.code == 0, str(result)
    assert result.json["ok"], str(result)
    assert totals(result) == (fetched, jobs), str(result)


def test_elastic_range_windows_read_every_doc_once(project):
    """Range windows in both directions cover the index with no doc read twice."""
    project.write_pipeline("cov_a_es", P.ES_SOURCES)
    for case in ("range_asc", "range_desc"):
        result = preview(project, "cov_a_es", case, "-v")
        assert result.code == 0, str(result)
        assert totals(result) == (60, 3), str(result)


ES_ERRORS = [
    ("search_after_no_sort", "'search_after' needs a 'sort'"),
    ("composite_two", "composite aggregations"),
    ("composite_under_terms", "cannot be used with a parent aggregation"),
    ("range_bad_sort", "needs base_query"),
    ("missing_index", "cov_a_no_such_index"),
]


@pytest.mark.parametrize("case,message", ES_ERRORS)
def test_elastic_errors(project, case, message):
    project.write_pipeline("cov_a_es", P.ES_SOURCES)
    result = preview(project, "cov_a_es", case)
    assert result.code == 1, str(result)
    assert not result.json["ok"]
    assert message in " ".join(result.text.split()), str(result)


SQL_OK = [
    ("ident_windows", (), 20, 3),
    ("in_list", (), 3, 1),
    ("in_parens", (), 3, 1),
    ("hand_bind", (), 2, 1),
    ("comments", (), 5, 1),
    ("cast", (), 11, 1),
    ("pool_kwargs", (), 4, 1),
    ("missing_in_comment", (), 1, 1),
    ("nothing", (), 0, 0),
    ("nothing_windowed", (), 0, 0),
    ("ident_windows", ("-p", "kind=b"), 20, 3),
]


@pytest.mark.parametrize("case,extra,fetched,jobs", SQL_OK)
def test_sql_cases(project, case, extra, fetched, jobs):
    project.write_pipeline("cov_a_sql", P.SQL_SOURCES)
    result = preview(project, "cov_a_sql", case, *extra)
    assert result.code == 0, str(result)
    assert totals(result) == (fetched, jobs), str(result)


def test_sql_limit_stops_the_cursor(project):
    project.write_pipeline("cov_a_sql", P.SQL_SOURCES)
    result = preview(project, "cov_a_sql", "ident_windows", limit=4)
    assert result.code == 0, str(result)
    assert totals(result) == (4, 1), str(result)


SQL_ERRORS = [
    ("quoted_value", (), "inside the string literal"),
    ("value_as_table", (), "identifier position"),
    ("value_after_dot", (), "identifier position"),
    ("value_in_dquotes", (), "inside a quoted identifier"),
    ("bad_ident", ("-p", "kind=a b"), "that is not an identifier"),
    ("missing_param", (), "no runtime parameter 'nope'"),
    ("syntax", (), "Invalid template syntax"),
    ("clash", (), "collide"),
    ("bad_id_column", (), "id_column"),
]


@pytest.mark.parametrize("case,extra,message", SQL_ERRORS)
def test_sql_template_errors(project, case, extra, message):
    project.write_pipeline("cov_a_sql", P.SQL_SOURCES)
    result = preview(project, "cov_a_sql", case, *extra)
    assert result.code == 1, str(result)
    assert message in " ".join(result.text.split()), str(result)


API_OK = [
    ("per_id", 3, 2),
    ("per_id_post", 2, 1),
    ("per_id_raw_body", 1, 1),
    ("per_id_get_ignores_body", 1, 1),
    ("batch_get", 5, 1),
    ("batch_post", 3, 1),
    ("batch_raw_body", 2, 1),
    ("batch_scalar_key", 1, 1),
]


@pytest.mark.parametrize("case,fetched,jobs", API_OK)
def test_api_cases(project, case, fetched, jobs):
    project.write_pipeline("cov_a_api", P.API_SOURCES)
    result = preview(project, "cov_a_api", case)
    assert result.code == 0, str(result)
    assert totals(result) == (fetched, jobs), str(result)


API_ERRORS = [
    ("per_id_500", "HTTP 500"),
    ("per_id_unreachable", "Request failed for id 1"),
    ("batch_422", "HTTP 422"),
    ("batch_unreachable", "Request failed"),
    # A JSON object with no response_key, or a response_key path that is not there, is a
    # SourceContractError: both used to give 0 records and a job that completed empty.
    ("batch_whole_response", "the response is a JSON object, not a list; set response_key"),
    ("batch_key_not_found", "response_key 'data.deeper': data is list, not a JSON object"),
]


@pytest.mark.parametrize("case,message", API_ERRORS)
def test_api_errors(project, case, message):
    project.write_pipeline("cov_a_api", P.API_SOURCES)
    result = preview(project, "cov_a_api", case)
    assert result.code == 1, str(result)
    assert message in " ".join(result.text.split()), str(result)


def test_source_health_checks(project):
    """Each built-in source's health check: up against the service, down on a dead port."""
    project.write_pipeline("cov_a_health", P.HEALTH)
    result = project.cli(
        "test", "cov_a_health", "--no-input", env={**live_env(), "MOCK_API_URL": MOCK_API}
    )
    assert result.code == 0, str(result)
    out = " ".join(result.out.split())
    for name, healthy in [
        ("es_up", True),
        ("es_down", False),
        ("es_https", False),
        ("sql_up", True),
        ("sql_down", False),
        ("api_up", True),
        ("api_down", False),
        ("api_off", True),
    ]:
        assert f'"source": "{name}", "healthy": {str(healthy).lower()}' in out, out


def test_query_templates_from_the_queries_folder(project):
    """`load_query` finds a template in a subfolder of queries/, parses .json, and says
    which name is missing or ambiguous; the module-level loader reads <cwd>/queries."""
    project.write_pipeline("cov_a_queries", P.QUERIES)
    project.write(
        "src/queries/cov_a/cov_a_by_kind.sql",
        "SELECT * FROM cov_a_events WHERE kind = 'b' AND id <= 10",
    )
    project.write("src/queries/cov_a/cov_a_body.json", '{"query": {"match_all": {}}}')
    project.write("src/queries/one/cov_a_twice.sql", "SELECT 1")
    project.write("src/queries/two/cov_a_twice.sql", "SELECT 2")
    project.write("queries/cov_a_root.sql", "SELECT 3")
    result = project.cli("test", "cov_a_queries", "--no-input", env=live_env())
    assert result.code == 0, str(result)
    out = " ".join(result.out.split())
    for expected in (
        '"json": "dict"',
        '"json_text": "str"',
        '"again": "str"',
        '"missing": "FileNotFoundError',
        '"ambiguous": "ValueError',
        '"global": "str"',
        '"global_text": "str"',
        '"rows": 5',
    ):
        assert expected in out, out
