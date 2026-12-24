"""Distributed E2E pipelines for Archaeologist (``test_archaeologist.py``).

``dist_arch_reads`` reads Elasticsearch, so its address is offered to a search.
``dist_arch_push`` gets the records found, 100 to a job, and delivers them to the sink channel
``run``.
"""

import os
from typing import Any, List

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    BaseSource,
    Param,
    PushPipeline,
    RuntimeParams,
    api_destination,
    console_destination,
    elastic_source,
)

SINK = "http://e2e-sink:8080"
ES_URL = os.getenv("ELASTICSEARCH_URL", "http://reflofy-e2e-elasticsearch:9200")


class DistArchReads(AbstractPipeline[RuntimeParams]):
    name = "dist_arch_reads"

    def define_source(self, runtime_params: RuntimeParams) -> BaseSource:
        return elastic_source(url=ES_URL, index="dist-arch", base_query={})

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()


class DistArchParams(RuntimeParams, total=False):
    run: Annotated[NotRequired[str], Param("The sink's channel", default="x")]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]


class DistArchPush(PushPipeline[DistArchParams]):
    name = "dist_arch_push"

    def define_transformations(self, records: List[Any], runtime_params: DistArchParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistArchParams) -> Any:
        sink = runtime_params.get("sink_url", SINK)
        body = {"records": [{"id": r["order.id"]} for r in records]}
        return api_destination(url=f"{sink}/ingest/{runtime_params.get('run', 'x')}", body=body)
