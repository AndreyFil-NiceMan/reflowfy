"""E2E pipelines for the round-6 fixes (``tests/e2e/test_round6_fixes.py``).

Each sends to the mock HTTP server (``tests/e2e/destinations/mock_api_server.py``) under a
per-test ``run`` key (``/gaps/{run}/{name}``), so tests never see each other's requests.

- ``e2e_r6_template``: a source config holding ``{{ r6_env }}``, a parameter declared with
  no default. ``scenario="elastic"``: an ``elastic_source`` query (rendered at planning, on
  the manager), ``index`` the test's own index, ``tag`` = ``r6_env``. ``scenario="api"``:
  an ``id_based_api_source`` query parameter (rendered when the job fetches).
- ``e2e_r6_elastic``: ``elastic_source`` over the test's own index (``n`` = 0..N-1, long),
  ``docs_per_job`` and ``max_slices`` from the params. ``scenario="unmapped"`` sorts a
  ``window_mode="range"`` run by a field the index does not map. Every job POSTs one
  request ``{"n": <records>, "ids": [...]}``.
- ``e2e_r6_slow``: ``job_count`` jobs of one record, each sleeping ``slow_s`` in a step.
- ``e2e_r6_dlq``: a required ``run`` and an int ``size``; scheduled through the DLQ only.
- ``e2e_r6_kafka``: a ``kafka_destination`` to ``topic`` (a name Kafka refuses, from the
  test); the destination is built in ``define_destination``, on the job.
- ``e2e_r6_chain``: one job; ``on_execution_complete`` runs the pipeline again with
  ``run_pipeline``, so the chain ends only at ``PIPELINE_START_MAX_DEPTH``.
"""

import os
import time
from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    ExecutionSummary,
    Param,
    RuntimeParams,
    api_destination,
    elastic_source,
    id_based_api_source,
    job,
    kafka_destination,
    run_pipeline,
    transformation,
)
from tests.e2e.test_pipelines.framework_gaps_pipelines import (
    FAST_RETRY,
    gap_destination,
    gap_url,
)

MOCK_API_URL = os.getenv("MOCK_API_URL", "http://reflofy-e2e-mock-api:8092")
ELASTICSEARCH_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9201")
KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", os.getenv("E2E_KAFKA_SERVERS", "127.0.0.1:9095")
)


class R6Params(RuntimeParams, total=False):
    run: str
    scenario: Annotated[NotRequired[str], Param(default="ok")]


# ---------------------------------------------------------------------------
# A source template naming a parameter the run lacks
# ---------------------------------------------------------------------------


class R6TemplateParams(R6Params, total=False):
    #: Declared with no default: a run may leave it out, and the template then names it.
    r6_env: NotRequired[str]
    index: Annotated[NotRequired[str], Param(default="e2e-test-events")]


class R6Template(AbstractPipeline[R6TemplateParams]):
    name = "e2e_r6_template"

    def define_source(self, runtime_params: R6TemplateParams) -> Any:
        if runtime_params.get("scenario") == "elastic":
            return elastic_source(
                url=ELASTICSEARCH_URL,
                index=runtime_params.get("index", "e2e-test-events"),
                base_query={"query": {"term": {"tag": "{{ r6_env }}"}}, "sort": [{"n": "asc"}]},
                size=50,
                docs_per_job=10,
            )
        return id_based_api_source(
            base_url=MOCK_API_URL,
            endpoint_template="/users/{id}",
            ids=[1],
            params={"env": "{{ r6_env }}"},
            health_check_enabled=False,
        )

    def define_transformations(self, records: List[Any], runtime_params: R6TemplateParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R6TemplateParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "template")


# ---------------------------------------------------------------------------
# elastic_source planning: docs_per_job, max_slices, an unmapped range sort field
# ---------------------------------------------------------------------------


class R6ElasticParams(R6Params, total=False):
    index: Annotated[NotRequired[str], Param(default="e2e-test-events")]
    docs_per_job: Annotated[NotRequired[int], Param(default=1)]
    max_slices: Annotated[NotRequired[int], Param(default=1024)]


class R6Elastic(AbstractPipeline[R6ElasticParams]):
    name = "e2e_r6_elastic"

    def define_source(self, runtime_params: R6ElasticParams) -> Any:
        unmapped = runtime_params.get("scenario") == "unmapped"
        sort_field = "e2e_r6_unmapped" if unmapped else "n"
        return elastic_source(
            url=ELASTICSEARCH_URL,
            index=runtime_params.get("index", "e2e-test-events"),
            base_query={"query": {"match_all": {}}, "sort": [{sort_field: "asc"}]},
            size=50,
            docs_per_job=runtime_params.get("docs_per_job", 1),
            max_slices=runtime_params.get("max_slices", 1024),
            window_mode="range" if unmapped else "snapshot",
        )

    def define_transformations(self, records: List[Any], runtime_params: R6ElasticParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R6ElasticParams) -> Any:
        ids = [r["data"]["n"] for r in records]
        return api_destination(
            url=gap_url(runtime_params.get("run", "x"), "es"),
            body={"n": len(ids), "ids": ids},
            health_check_enabled=False,
            retry_config=FAST_RETRY,
        )


# ---------------------------------------------------------------------------
# A slow run, force-failed while jobs are still waiting
# ---------------------------------------------------------------------------


class R6SlowParams(R6Params, total=False):
    job_count: Annotated[NotRequired[int], Param(default=30)]
    slow_s: Annotated[NotRequired[float], Param(default=0.5)]


@transformation("e2e_r6_sleep")
def e2e_r6_sleep(records: List[Dict[str, Any]], runtime_params: R6SlowParams) -> List[Any]:
    time.sleep(float(runtime_params.get("slow_s", 0.5)))
    return records


class R6Slow(AbstractPipeline[R6SlowParams]):
    name = "e2e_r6_slow"

    def define_jobs(self, runtime_params: R6SlowParams) -> Any:
        for i in range(runtime_params.get("job_count", 30)):
            yield job([{"id": i}])

    def define_transformations(self, records: List[Any], runtime_params: R6SlowParams) -> Any:
        return [e2e_r6_sleep]

    def define_destination(self, records: List[Any], runtime_params: R6SlowParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "slow")


# ---------------------------------------------------------------------------
# DLQ scheduling: params the pipeline refuses
# ---------------------------------------------------------------------------


class R6DlqParams(RuntimeParams, total=False):
    run: Required[str]
    size: Annotated[NotRequired[int], Param(default=1)]


class R6Dlq(AbstractPipeline[R6DlqParams]):
    name = "e2e_r6_dlq"

    def define_jobs(self, runtime_params: R6DlqParams) -> Any:
        yield job([{"id": i} for i in range(runtime_params.get("size", 1))])

    def define_transformations(self, records: List[Any], runtime_params: R6DlqParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R6DlqParams) -> Any:
        return gap_destination(runtime_params["run"], "dlq")


# ---------------------------------------------------------------------------
# A Kafka topic name Kafka refuses
# ---------------------------------------------------------------------------


class R6KafkaParams(R6Params, total=False):
    topic: Annotated[NotRequired[str], Param(default="e2e-r6-kafka")]


class R6Kafka(AbstractPipeline[R6KafkaParams]):
    name = "e2e_r6_kafka"

    def define_jobs(self, runtime_params: R6KafkaParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R6KafkaParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R6KafkaParams) -> Any:
        return kafka_destination(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            topic=runtime_params.get("topic", "e2e-r6-kafka"),
        )


# ---------------------------------------------------------------------------
# A hook that runs its own pipeline again
# ---------------------------------------------------------------------------


class R6Chain(AbstractPipeline[R6Params]):
    name = "e2e_r6_chain"

    def define_jobs(self, runtime_params: R6Params) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R6Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R6Params) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "chain")

    def on_execution_complete(self, summary: ExecutionSummary, runtime_params: R6Params) -> None:
        # Never ends by itself: run_pipeline refuses once the chain is too deep.
        run_pipeline(self.name, {"run": runtime_params.get("run", "x")})
