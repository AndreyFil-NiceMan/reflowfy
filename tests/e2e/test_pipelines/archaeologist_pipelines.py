"""E2E pipelines for Archaeologist (``tests/e2e/test_archaeologist.py``).

- ``e2e_arch_push``: sends the pushed records, as they were pushed, to the mock's
  ``/gaps/{run}/dest`` log.
- ``e2e_arch_reads``: reads Elasticsearch, so its address and login can be searched.
- ``e2e_arch_down``: the same, at an address nobody answers.
- ``e2e_arch_not_es``: at an address that answers, but is no Elasticsearch.
- ``e2e_arch_needs_run``: its address is a parameter with no default, so it is not offered.
"""

import os
from typing import Any, List

from typing_extensions import Annotated, NotRequired, Required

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
        return api_destination(f"{MOCK_BASE}/gaps/{run}/dest", per_record=True)


class E2EArchReads(AbstractPipeline[RuntimeParams]):
    name = "e2e_arch_reads"
    url = ES_URL

    def define_source(self, runtime_params: RuntimeParams) -> BaseSource:
        return elastic_source(url=self.url, index="e2e-arch", base_query={})

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()


class E2EArchDown(E2EArchReads):
    name = "e2e_arch_down"
    url = "http://127.0.0.1:9"


class E2EArchNotElastic(E2EArchReads):
    name = "e2e_arch_not_es"
    url = MOCK_BASE


class ArchClusterParams(RuntimeParams, total=False):
    cluster: Required[str]


class E2EArchNeedsRun(AbstractPipeline[ArchClusterParams]):
    name = "e2e_arch_needs_run"

    def define_source(self, runtime_params: ArchClusterParams) -> BaseSource:
        return elastic_source(url="http://{{ cluster }}:9200", index="x", base_query={})

    def define_transformations(self, records: List[Any], runtime_params: ArchClusterParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: ArchClusterParams) -> Any:
        return console_destination()
