"""Behaviour that the untangling of the framework fixed on its way, end to end (local mode in
``tests/e2e/test_untangle.py``, over Kafka in ``tests/e2e_distributed/test_untangle.py``).

- ``e2e_untangle_sources``: a project's own subclass of a built-in source, with a setting of
  its own kept in ``config``, cut into jobs; its page size is a template. ``twin``: one of two
  sources of one name; ``forgetful``: a step reads one whose ``resolve_parameters`` returns nothing.
- ``e2e_untangle_parked``: one job sent in slices at a record rate, whose optional second
  destination refuses the first slice only.
- ``e2e_untangle_ends``: a job dropped without a reason, and an end-of-run hook that fails
  with an error quoting a database URL.
- ``e2e_untangle_mistakes``: a mistake of the author's that only the running job can tell
  (``how``): an ``on_record_sent`` that raises, exits or hangs, headers that are not text, a chain
  of steps with no end, a Kafka message that only the broker can tell is too large.
- ``e2e_untangle_overlap``: runs that share records under duplicate protection (``how``): the
  destination is another one for the records left, or the run is cancelled while its job is in a
  step (``late``, ``retry``) or a send. ``cut``: its lookup fails once and asks for four seconds.
- ``e2e_untangle_slow_park``: one record every ten seconds, each send held for three: cancelled
  there, the job is not parked again.
"""

import asyncio
import os
import time
from typing import Any, Dict, List, Optional

from typing_extensions import Annotated, Literal, NotRequired, Required, override

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    BaseSource,
    Destinations,
    ExecutionSummary,
    JobRetryConfig,
    Param,
    Records,
    RetryConfig,
    RuntimeParams,
    SkipJob,
    SkipRecord,
    Transformations,
    api_destination,
    console_destination,
    destination,
    fan_out,
    kafka_destination,
    mock_source,
    transformation,
)
from reflowfy.destinations.api import ApiDestination
from reflowfy.sources.elastic import ElasticSource
from reflowfy.sources.mock import MockSource
from tests.e2e.test_pipelines.each_record import each_record

MOCK_BASE_URL = os.getenv("MOCK_HTTP_URL", "http://localhost:8091/webhook").removesuffix("/webhook")


class TenantElastic(ElasticSource):
    def __init__(self, tenant: str, **settings: Any) -> None:
        super().__init__(**settings)
        self.config["tenant"] = tenant


class TaggedMock(MockSource):
    def __init__(self, data: Any, batch_size: int, tag: str) -> None:
        super().__init__(data, batch_size)
        self.config["tag"] = tag


class ForgetfulElastic(ElasticSource):
    """Its author forgot the ``return``."""

    @override
    def resolve_parameters(self, runtime_params: Any) -> Any:
        super().resolve_parameters(runtime_params)


class Old:
    class TwinMock(MockSource):
        """The project's other source of this name: a warning in the log, not an error."""


class New:
    class TwinMock(MockSource):
        """The one the pipeline uses."""


class SourcesParams(RuntimeParams, total=False):
    kind: Annotated[
        NotRequired[Literal["elastic", "mock", "twin", "forgetful"]], Param(default="elastic")
    ]
    page: Annotated[NotRequired[int], Param("Documents per search page", default=40)]


@transformation
def untangle_forgetful_lookup(records: Records, runtime_params: SourcesParams) -> Records:
    lookup = ForgetfulElastic(
        url=os.getenv("ELASTICSEARCH_URL", "http://localhost:9201"),
        index="e2e-test-events",
        base_query={"query": {"match_all": {}}},
    )
    return lookup.fetch(runtime_params)


class UntangleSources(AbstractPipeline[SourcesParams]):
    name = "e2e_untangle_sources"

    @override
    def define_source(self, runtime_params: SourcesParams) -> BaseSource:
        if runtime_params.get("kind") == "mock":
            return TaggedMock([{"id": i} for i in range(25)], batch_size=10, tag="t")
        if runtime_params.get("kind") == "twin":
            return New.TwinMock([{"id": i} for i in range(25)], batch_size=10)
        if runtime_params.get("kind") == "forgetful":
            return mock_source([{"id": 1}])
        return TenantElastic(
            tenant="acme",
            url=os.getenv("ELASTICSEARCH_URL", "http://localhost:9201"),
            index="e2e-test-events",
            base_query={"query": {"match_all": {}}},
            size="{{ page }}",
            docs_per_job=100,
        )

    @override
    def define_transformations(
        self, records: Records, runtime_params: SourcesParams
    ) -> Transformations:
        return [untangle_forgetful_lookup] if runtime_params.get("kind") == "forgetful" else []

    @override
    def define_destination(self, records: Records, runtime_params: SourcesParams) -> Destinations:
        return console_destination(max_records_display=1)


class ParkedParams(RuntimeParams, total=False):
    run: Annotated[Required[str], Param("Key the records are filed under")]


def _item_request(path: str, headers: Any = None) -> BaseDestination:
    return api_destination(
        url=f"{MOCK_BASE_URL}{path}",
        method="PUT",
        auth_type="bearer",
        auth_token="test-webhook-token",
        headers=headers,
        retry_config=RetryConfig(max_attempts=1),
    )


def _items(path: str, headers: Any = None) -> BaseDestination:
    return each_record(_item_request(path, headers))


class UntangleParked(AbstractPipeline[ParkedParams]):
    name = "e2e_untangle_parked"
    record_rate_limit = 120  # two tokens a second: a slice of 10 s is 10 records, twice

    @override
    def define_source(self, runtime_params: ParkedParams) -> BaseSource:
        return mock_source([{"id": i} for i in range(1, 15)], batch_size=14)

    @override
    def define_transformations(
        self, records: Records, runtime_params: ParkedParams
    ) -> Transformations:
        return []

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
    def define_transformations(
        self, records: Records, runtime_params: RuntimeParams
    ) -> Transformations:
        return []

    @override
    def define_destination(self, records: Records, runtime_params: RuntimeParams) -> Destinations:
        raise SkipJob("")

    @override
    def on_execution_complete(
        self, summary: ExecutionSummary, runtime_params: RuntimeParams
    ) -> None:
        # In two parts: a traceback quotes this line.
        raise ConnectionError("no route to postgresql://hooks:" + "hunter2" + "-hook@db.invalid/x")


class MistakesParams(RuntimeParams, total=False):
    run: Annotated[Required[str], Param("Key the records are filed under")]
    how: Literal[
        "hook_raises",
        "hook_exits",
        "hook_hangs",
        "headers",
        "endless",
        "kafka",
    ]
    chain: NotRequired[int]


@transformation("untangle_again")
def untangle_again(records: Records, runtime_params: MistakesParams) -> Records:
    runtime_params["chain"] = runtime_params.get("chain", 1) + 1
    return records


class UntangleMistakes(AbstractPipeline[MistakesParams]):
    name = "e2e_untangle_mistakes"

    @override
    def define_source(self, runtime_params: MistakesParams) -> BaseSource:
        return mock_source([{"id": i} for i in range(1, 4)], batch_size=3)

    @override
    def define_transformations(
        self, records: Records, runtime_params: MistakesParams
    ) -> Transformations:
        endless = runtime_params.get("how") == "endless"
        return [untangle_again] * runtime_params.get("chain", 1) if endless else []

    @override
    def define_destination(self, records: Records, runtime_params: MistakesParams) -> Destinations:
        def number_header(record: Any) -> Any:
            return {"X-Id": record["data"]["id"]}

        how = runtime_params.get("how")
        if how == "kafka":
            return kafka_destination(
                bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
                topic="e2e-untangle",
                # Over the broker's 1 MB; the client counts no headers.
                headers={"note": "x" * 2_000_000},
                compression_type=None,
                retry_config=RetryConfig(max_attempts=1),
            )
        return _items(
            f"/items/{runtime_params.get('run')}/{{data.id}}",
            number_header if how == "headers" else None,
        )

    @override
    def on_record_sent(self, record: Any, destination: str, runtime_params: MistakesParams) -> None:
        if runtime_params.get("how") == "hook_raises":
            raise KeyError("no such counter")
        if runtime_params.get("how") == "hook_exits":
            raise SystemExit(3)
        if runtime_params.get("how") == "hook_hangs":
            time.sleep(6)  # it has five seconds


class HeldItems(ApiDestination):
    """The mock's items; the send goes on for ``hold`` seconds after they have arrived."""

    def __init__(self, path: str, hold: float) -> None:
        super().__init__(
            url=f"{MOCK_BASE_URL}{path}",
            method="PUT",
            auth_type="bearer",
            auth_token="test-webhook-token",
            retry_config=RetryConfig(max_attempts=1),
        )
        self.hold = hold

    @override
    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        await super().send(records, metadata)
        await asyncio.sleep(self.hold)


class OverlapParams(RuntimeParams, total=False):
    run: Annotated[Required[str], Param("Key the records are filed under")]
    how: Annotated[
        NotRequired[Literal["plain", "hold", "late", "retry", "cut"]], Param("What the run is for")
    ]
    last: Annotated[NotRequired[int], Param("The records are 1 to this", default=3)]


class Lookup:
    """A client of the author's, with its error inside, as many libraries have it."""

    class Cut(Exception):
        retry_after = 4


def _local_error() -> type[Exception]:
    class Local(Exception):
        """No import path leads here: a job's message cannot name it, so it is left out."""

    return Local


@transformation
def untangle_slow(records: Records, runtime_params: OverlapParams) -> Records:
    how = runtime_params.get("how")
    if how in ("late", "retry"):
        time.sleep(4)
    if how == "retry":
        raise ConnectionError("the lookup was cut off")
    if how == "cut" and not runtime_params.get("is_retry"):
        raise Lookup.Cut("too many lookups")
    return records


@destination(per_record=True)
def untangle_leftovers(record: Any, runtime_params: OverlapParams) -> BaseDestination:
    if record["data"]["id"] == 5:
        raise SkipRecord("not wanted here")
    return _item_request(f"/items/{runtime_params.get('run')}-left/{{data.id}}")


class UntangleOverlap(AbstractPipeline[OverlapParams]):
    name = "e2e_untangle_overlap"
    enable_duplicate_records = False
    job_retry = JobRetryConfig(
        max_retries=3, backoff_seconds=1, retry_on=(ConnectionError, Lookup.Cut, _local_error())
    )

    @override
    def define_source(self, runtime_params: OverlapParams) -> BaseSource:
        ids = range(1, runtime_params.get("last", 3) + 1)
        return mock_source([{"id": i} for i in ids], batch_size=len(ids))

    @override
    def define_transformations(
        self, records: Records, runtime_params: OverlapParams
    ) -> Transformations:
        return [untangle_slow]

    @override
    def define_destination(self, records: Records, runtime_params: OverlapParams) -> Destinations:
        if records and all(record["data"]["id"] > 3 for record in records):
            return untangle_leftovers
        hold = 10 if runtime_params.get("how") == "hold" else 0
        # Not a decorated one: for that the hook is not asked again after duplicates were dropped.
        return HeldItems(f"/items/{runtime_params.get('run')}/{{data.id}}", hold).for_each_record()


class UntangleSlowPark(AbstractPipeline[ParkedParams]):
    name = "e2e_untangle_slow_park"
    record_rate_limit = 6

    @override
    def define_source(self, runtime_params: ParkedParams) -> BaseSource:
        return mock_source([{"id": i} for i in range(1, 9)], batch_size=8)

    @override
    def define_transformations(
        self, records: Records, runtime_params: ParkedParams
    ) -> Transformations:
        return []

    @override
    def define_destination(self, records: Records, runtime_params: ParkedParams) -> Destinations:
        return each_record(HeldItems(f"/items/{runtime_params.get('run')}/{{data.id}}", 3))
