"""E2E pipelines for review-32 finding group C (``tests/e2e/test_review32_c.py``).

Each sends to the mock API (``tests/e2e/destinations/mock_api_server.py``) under a
per-test ``run`` key, so tests never see each other's requests.

- ``e2e_r32c_sql_time_column``: ``sql_source`` over ``test_events`` with
  ``time_column=<time_col>``, a name the test makes unique per run: the warning
  ``sql_time_column_unused`` is logged once per process and column, so a fresh column
  name is logged by this run's planning.
- ``e2e_r32c_elastic``: ``elastic_source`` over ``index``. ``scenario="max_slices"``
  passes ``max_slices`` as given (0 is refused at planning); ``scenario="scan"`` sorts a
  ``window_mode="range"`` run by the keyword field ``k`` (no histogram: the scan plans
  the windows) with ``docs_per_job=10``.
"""

import os
from typing import Any, List

from typing_extensions import Annotated, NotRequired

from reflowfy import AbstractPipeline, Param, RuntimeParams, elastic_source, sql_source
from tests.e2e.test_pipelines.framework_gaps_pipelines import SQL_URL, gap_destination

ELASTICSEARCH_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9201")


class R32cParams(RuntimeParams, total=False):
    run: str
    scenario: Annotated[NotRequired[str], Param(default="ok")]


# ---------------------------------------------------------------------------
# sql_source: an unused time_column is logged
# ---------------------------------------------------------------------------


class R32cSqlParams(R32cParams, total=False):
    time_col: Annotated[NotRequired[str], Param(default="created_at")]


class R32cSqlTimeColumn(AbstractPipeline[R32cSqlParams]):
    name = "e2e_r32c_sql_time_column"

    def define_source(self, runtime_params: R32cSqlParams) -> Any:
        return sql_source(
            connection_url=SQL_URL,
            query="SELECT id, status FROM test_events ORDER BY id LIMIT 3",
            time_column=runtime_params.get("time_col", "created_at"),
        )

    def define_transformations(self, records: List[Any], runtime_params: R32cSqlParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32cSqlParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "sqltime")


# ---------------------------------------------------------------------------
# elastic_source: max_slices below 1; the scan plans no empty last window
# ---------------------------------------------------------------------------


class R32cElasticParams(R32cParams, total=False):
    index: Annotated[NotRequired[str], Param(default="e2e-test-events")]
    max_slices: Annotated[NotRequired[int], Param(default=1024)]


class R32cElastic(AbstractPipeline[R32cElasticParams]):
    name = "e2e_r32c_elastic"

    def define_source(self, runtime_params: R32cElasticParams) -> Any:
        index = runtime_params.get("index", "e2e-test-events")
        if runtime_params.get("scenario") == "scan":
            return elastic_source(
                url=ELASTICSEARCH_URL,
                index=index,
                base_query={"query": {"match_all": {}}, "sort": [{"k": "asc"}]},
                docs_per_job=10,
                window_mode="range",
            )
        return elastic_source(
            url=ELASTICSEARCH_URL,
            index=index,
            base_query={"query": {"match_all": {}}, "sort": [{"n": "asc"}]},
            docs_per_job=10,
            max_slices=runtime_params.get("max_slices", 1024),
        )

    def define_transformations(self, records: List[Any], runtime_params: R32cElasticParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32cElasticParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "es")
