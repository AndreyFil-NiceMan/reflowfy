"""E2E pipelines for Archaeologist (``tests/e2e/test_archaeologist.py``).

- ``e2e_arch_push``: sends the pushed records, as they were pushed, to the mock's
  ``/gaps/{run}/dest`` log.
- ``e2e_arch_reads``: reads Elasticsearch with a source of its own, so it is not offered.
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
from tests.e2e.test_pipelines.each_record import each_record

ES_URL = os.getenv("ELASTICSEARCH_URL", "http://reflofy-e2e-elasticsearch:9200")
MOCK_BASE = os.getenv("MOCK_HTTP_URL", "http://reflofy-e2e-mock-http:8091/webhook").rsplit(
    "/webhook", 1
)[0]


class ArchParams(RuntimeParams, total=False):
    run: Annotated[NotRequired[str], Param(default="x")]


class E2EArchPush(PushPipeline[ArchParams]):
    name = "e2e_arch_push"

    def define_transformations(self, records: List[Any], runtime_params: ArchParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: ArchParams) -> Any:
        run = runtime_params.get("run", "x")
        return each_record(api_destination(f"{MOCK_BASE}/gaps/{run}/dest"))


class E2EArchReads(AbstractPipeline[RuntimeParams]):
    name = "e2e_arch_reads"

    def define_source(self, runtime_params: RuntimeParams) -> BaseSource:
        return elastic_source(url=ES_URL, index="e2e-arch", base_query={})

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
