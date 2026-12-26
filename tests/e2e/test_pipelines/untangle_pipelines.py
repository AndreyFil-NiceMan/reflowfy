"""Behaviour that the untangling of the framework fixed on its way, end to end (local mode in
``tests/e2e/test_untangle.py``, over Kafka in ``tests/e2e_distributed/test_untangle.py``).

- ``e2e_untangle_sources``: a project's own subclass of a built-in source, with a setting of
  its own kept in ``config``, cut into jobs; its page size is a template.
- ``e2e_untangle_parked``: one job sent in slices at a record rate, whose optional second
  destination refuses the first slice only.
- ``e2e_untangle_ends``: a job dropped without a reason, and an end-of-run hook that fails
  with an error quoting a database URL.
"""

import os
from typing import Any

from typing_extensions import Annotated, Literal, NotRequired, Required, override

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    BaseSource,
    Destinations,
    ExecutionSummary,
    Param,
    Records,
    RetryConfig,
    RuntimeParams,
    SkipJob,
    api_destination,
    console_destination,
    fan_out,
    mock_source,
)
from reflowfy.sources.elastic import ElasticSource
from reflowfy.sources.mock import MockSource

MOCK_BASE_URL = os.getenv("MOCK_HTTP_URL", "http://localhost:8091/webhook").removesuffix("/webhook")


class TenantElastic(ElasticSource):
    def __init__(self, tenant: str, **settings: Any) -> None:
        super().__init__(**settings)
        self.config["tenant"] = tenant


class TaggedMock(MockSource):
    def __init__(self, data: Any, batch_size: int, tag: str) -> None:
        super().__init__(data, batch_size)
        self.config["tag"] = tag


class SourcesParams(RuntimeParams, total=False):
    kind: Annotated[NotRequired[Literal["elastic", "mock"]], Param(default="elastic")]
    page: Annotated[NotRequired[int], Param("Documents per search page", default=40)]


class UntangleSources(AbstractPipeline[SourcesParams]):
    name = "e2e_untangle_sources"

    @override
    def define_source(self, runtime_params: SourcesParams) -> BaseSource:
        if runtime_params.get("kind") == "mock":
            return TaggedMock([{"id": i} for i in range(25)], batch_size=10, tag="t")
        return TenantElastic(
            tenant="acme",
            url=os.getenv("ELASTICSEARCH_URL", "http://localhost:9201"),
            index="e2e-test-events",
            base_query={"query": {"match_all": {}}},
            size="{{ page }}",
            docs_per_job=100,
        )

    @override
    def define_destination(self, records: Records, runtime_params: SourcesParams) -> Destinations:
        return console_destination(max_records_display=1)


class ParkedParams(RuntimeParams, total=False):
    run: Annotated[Required[str], Param("Key the records are filed under")]


def _items(path: str) -> BaseDestination:
    return api_destination(
        url=f"{MOCK_BASE_URL}{path}",
        method="PUT",
        auth_type="bearer",
        auth_token="test-webhook-token",
        per_record=True,
        retry_config=RetryConfig(max_attempts=1),
    )


class UntangleParked(AbstractPipeline[ParkedParams]):
    name = "e2e_untangle_parked"
    record_rate_limit = 120  # two tokens a second: a slice of 10 s is 10 records, twice

    @override
    def define_source(self, runtime_params: ParkedParams) -> BaseSource:
        return mock_source([{"id": i} for i in range(1, 15)], batch_size=14)

    @override
    def define_destination(self, records: Records, runtime_params: ParkedParams) -> Destinations:
        run = runtime_params["run"]
        first_slice = any(record["data"]["id"] == 1 for record in records)
        copy = _items(
            f"/no-such-route/{run}/{{data.id}}" if first_slice else f"/items/{run}-copy/{{data.id}}"
        )
        return fan_out(_items(f"/items/{run}/{{data.id}}"), copy, optional=[copy])


class UntangleEnds(AbstractPipeline[RuntimeParams]):
    name = "e2e_untangle_ends"

    @override
    def define_source(self, runtime_params: RuntimeParams) -> BaseSource:
        return mock_source([{"id": 1}], batch_size=1)

    @override
    def define_destination(self, records: Records, runtime_params: RuntimeParams) -> Destinations:
        raise SkipJob("")

    @override
    def on_execution_complete(
        self, summary: ExecutionSummary, runtime_params: RuntimeParams
    ) -> None:
        # In two parts: a traceback quotes this line.
        raise ConnectionError("no route to postgresql://hooks:" + "hunter2" + "-hook@db.invalid/x")
