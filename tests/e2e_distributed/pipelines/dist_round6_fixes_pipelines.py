"""Pipelines for the round-6 fixes over Kafka and real workers (``test_round6_fixes.py``).

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the workers see it, ``es_url`` Elasticsearch as the manager and workers see it
(index ``docs``, ``seq`` = 1..N).

    dist_r6_template     a source config holding ``{{ r6_env }}``, a parameter declared
                         with no default: an ``id_based_api_source`` query parameter
                         (``scenario="api"``, rendered when the worker fetches) or the upper
                         bound of an ``elastic_source`` range (``scenario="elastic"``,
                         rendered at planning on the manager)
    dist_r6_elastic      ``elastic_source`` over ``seq`` 1..``max_seq`` with ``docs_per_job``
                         and ``max_slices`` from the params; ``scenario="unmapped"`` sorts a
                         ``window_mode="range"`` run by a field the index does not map
    dist_r6_slow         ``job_count`` jobs of one record, each sleeping ``slow_s``
    dist_r6_dlq          a required ``run`` and an int ``size``; scheduled through the DLQ
    dist_r6_health       an ``api_destination`` whose URL's HEAD answers ``head_status``
                         (the sink reads it from the query)
    dist_r6_kafka        a ``kafka_destination`` to ``topic``, built on the worker
    dist_r6_chain        one job; ``on_execution_complete`` runs the pipeline again with
                         ``run_pipeline``, so the chain ends only at
                         ``PIPELINE_START_MAX_DEPTH``

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

import os
import time
from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    ExecutionSummary,
    Param,
    RetryConfig,
    RuntimeParams,
    api_destination,
    elastic_source,
    id_based_api_source,
    job,
    kafka_destination,
    run_pipeline,
    transformation,
)

SINK = "http://e2e-sink:8080"
ES = "http://es:9200"
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
FAST_RETRY = RetryConfig(max_attempts=3, min_wait_seconds=0.1, max_wait_seconds=1, multiplier=1)


def _sink(params: Any) -> str:
    return str(params.get("sink_url", SINK))


def _ingest(params: Any, ids: List[Any], **extra: Any) -> Any:
    url = f"{_sink(params)}/ingest/{params['run']}"
    return api_destination(
        url=url,
        body={"records": [{"id": i} for i in ids], **extra},
        dedup_identity={"url": url},
    )


class DistR6Params(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    scenario: Annotated[NotRequired[str], Param("What to exercise", default="ok")]


# --------------------------------------------------------------------------------
# A source template naming a parameter the run lacks
# --------------------------------------------------------------------------------


class DistR6TemplateParams(DistR6Params, total=False):
    #: Declared with no default: a run may leave it out, and the template then names it.
    r6_env: NotRequired[str]
    es_url: Annotated[NotRequired[str], Param("Elasticsearch as the services see it", default=ES)]


class DistR6Template(AbstractPipeline[DistR6TemplateParams]):
    name = "dist_r6_template"

    def define_source(self, runtime_params: DistR6TemplateParams) -> Any:
        if runtime_params.get("scenario") == "elastic":
            return elastic_source(
                url=runtime_params.get("es_url", ES),
                index="docs",
                base_query={
                    "query": {"range": {"seq": {"gte": 1, "lte": "{{ r6_env }}"}}},
                    "sort": [{"seq": "asc"}],
                },
                size=50,
                docs_per_job=10,
            )
        return id_based_api_source(
            base_url=f"{_sink(runtime_params)}/api/{runtime_params['run']}",
            endpoint_template="/users/{id}",
            ids=[1],
            params={"env": "{{ r6_env }}"},
            health_check_enabled=False,
        )

    def define_transformations(
        self, records: List[Any], runtime_params: DistR6TemplateParams
    ) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR6TemplateParams) -> Any:
        data = [r["data"] for r in records]
        return _ingest(runtime_params, [d.get("seq", d.get("id")) for d in data])


# --------------------------------------------------------------------------------
# elastic_source planning: docs_per_job, max_slices, an unmapped range sort field
# --------------------------------------------------------------------------------


class DistR6ElasticParams(DistR6Params, total=False):
    es_url: Annotated[NotRequired[str], Param("Elasticsearch as the services see it", default=ES)]
    max_seq: Annotated[NotRequired[int], Param("Last seq read", default=100)]
    docs_per_job: Annotated[NotRequired[int], Param("Target docs per job", default=1)]
    max_slices: Annotated[NotRequired[int], Param("Most jobs planned", default=1024)]


class DistR6Elastic(AbstractPipeline[DistR6ElasticParams]):
    name = "dist_r6_elastic"

    def define_source(self, runtime_params: DistR6ElasticParams) -> Any:
        unmapped = runtime_params.get("scenario") == "unmapped"
        sort_field = "dist_r6_unmapped" if unmapped else "seq"
        return elastic_source(
            url=runtime_params.get("es_url", ES),
            index="docs",
            base_query={
                "query": {"range": {"seq": {"gte": 1, "lte": runtime_params.get("max_seq", 100)}}},
                "sort": [{sort_field: "asc"}],
            },
            size=50,
            docs_per_job=runtime_params.get("docs_per_job", 1),
            max_slices=runtime_params.get("max_slices", 1024),
            window_mode="range" if unmapped else "snapshot",
        )

    def define_transformations(
        self, records: List[Any], runtime_params: DistR6ElasticParams
    ) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR6ElasticParams) -> Any:
        return _ingest(runtime_params, [r["data"]["seq"] for r in records])


# --------------------------------------------------------------------------------
# A slow run, force-failed while jobs are still waiting
# --------------------------------------------------------------------------------


class DistR6SlowParams(DistR6Params, total=False):
    job_count: Annotated[NotRequired[int], Param("Jobs of one record", default=30)]
    slow_s: Annotated[NotRequired[float], Param("Sleep per job", default=0.5)]


@transformation("dist_r6_sleep")
def dist_r6_sleep(records: List[Dict[str, Any]], runtime_params: DistR6SlowParams) -> List[Any]:
    time.sleep(float(runtime_params.get("slow_s", 0.5)))
    return records


class DistR6Slow(AbstractPipeline[DistR6SlowParams]):
    name = "dist_r6_slow"

    def define_jobs(self, runtime_params: DistR6SlowParams) -> Any:
        for i in range(1, runtime_params.get("job_count", 30) + 1):
            yield job([{"id": i}])

    def define_transformations(self, records: List[Any], runtime_params: DistR6SlowParams) -> Any:
        return [dist_r6_sleep]

    def define_destination(self, records: List[Any], runtime_params: DistR6SlowParams) -> Any:
        return _ingest(runtime_params, [r["id"] for r in records])


# --------------------------------------------------------------------------------
# DLQ scheduling: params the pipeline refuses
# --------------------------------------------------------------------------------


class DistR6DlqParams(DistR6Params, total=False):
    size: Annotated[NotRequired[int], Param("Records in the one job", default=1)]


class DistR6Dlq(AbstractPipeline[DistR6DlqParams]):
    name = "dist_r6_dlq"

    def define_jobs(self, runtime_params: DistR6DlqParams) -> Any:
        yield job([{"id": i} for i in range(1, runtime_params.get("size", 1) + 1)])

    def define_transformations(self, records: List[Any], runtime_params: DistR6DlqParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR6DlqParams) -> Any:
        return _ingest(runtime_params, [r["id"] for r in records])


# --------------------------------------------------------------------------------
# The destination's health probe answers head_status
# --------------------------------------------------------------------------------


class DistR6HealthParams(DistR6Params, total=False):
    head_status: Annotated[NotRequired[int], Param("What the sink answers HEAD", default=200)]


class DistR6Health(AbstractPipeline[DistR6HealthParams]):
    name = "dist_r6_health"

    def define_jobs(self, runtime_params: DistR6HealthParams) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: DistR6HealthParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR6HealthParams) -> Any:
        run = runtime_params["run"]
        status = runtime_params.get("head_status", 200)
        return api_destination(
            url=f"{_sink(runtime_params)}/ingest/{run}?head_status={status}",
            body={"records": [{"id": r["id"]} for r in records]},
            headers={"X-R6-Run": run},  # a client of its own: a health result of its own
            retry_config=FAST_RETRY,
        )


# --------------------------------------------------------------------------------
# A Kafka topic name Kafka refuses
# --------------------------------------------------------------------------------


class DistR6KafkaParams(DistR6Params, total=False):
    topic: Annotated[NotRequired[str], Param("Topic to write", default="dist-r6-kafka")]


class DistR6Kafka(AbstractPipeline[DistR6KafkaParams]):
    name = "dist_r6_kafka"

    def define_jobs(self, runtime_params: DistR6KafkaParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistR6KafkaParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR6KafkaParams) -> Any:
        return kafka_destination(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            topic=runtime_params.get("topic", "dist-r6-kafka"),
        )


# --------------------------------------------------------------------------------
# A hook that runs its own pipeline again
# --------------------------------------------------------------------------------


class DistR6Chain(AbstractPipeline[DistR6Params]):
    name = "dist_r6_chain"

    def define_jobs(self, runtime_params: DistR6Params) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistR6Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR6Params) -> Any:
        # One delivery per run: no dedup identity shared across them (no content dedup).
        return _ingest(runtime_params, [r["id"] for r in records])

    def on_execution_complete(
        self, summary: ExecutionSummary, runtime_params: DistR6Params
    ) -> None:
        # Never ends by itself: run_pipeline refuses once the chain is too deep.
        run_pipeline(self.name, {"run": runtime_params["run"], "sink_url": _sink(runtime_params)})
