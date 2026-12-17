"""Pipelines for ``test_review32_a.py``: `reflowfy test` and ``reflowfy.testing`` claims checked
in a project that holds this file next to the deployment, and the same pipelines run on the
workers.

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the caller sees it (the workers' view by default). Each job POSTs its ids to
``/ingest/<run>``, with ``pushed`` (the job's share of ``pushed_records``) beside them.

    dist_r32a_params      credential-named parameters (api_token, dsn, token_id) and a list;
                          one job of ids 1..count
    dist_r32a_push        a PushPipeline, two records per job
    dist_r32a_keyed       a PushPipeline whose define_source reads each job's
                          ``pushed_records``
    dist_r32a_optional    a PushPipeline to ``<run>`` and, optional, ``<run>-opt``
    dist_r32a_jobs        a define_jobs generator: ids 1 and 2, each job with a ``contact``
                          param of its own
    dist_r32a_sources     ``kind=literal``: a custom source holding a literal token (ids 1, 2);
                          ``kind=rebuild``: a custom source a worker cannot rebuild
    dist_r32a_kafka       one job of ids 1 and 2 to Kafka keyed by ``{tenant}`` (id 2 has one
                          only with ``complete=yes``), at ``bootstrap`` (default
                          ``127.0.0.1:1``: nothing listens); its health probe always passes
    dist_r32a_swallows    one job of ids 1 and 2, each looked up at the sink's users API by a
                          step that raises (``how=plain``), swallows the error itself
                          (``how=try``) or skips the record (``how=skip``)

The credential-looking values here are fake canaries a test looks for in what is printed
or saved. Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

from typing import Any, Dict, List, Optional

import httpx
from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseSource,
    Param,
    PushPipeline,
    RetryConfig,
    RuntimeParams,
    api_destination,
    fan_out,
    job,
    mock_source,
    transformation,
)
from reflowfy.destinations.kafka import KafkaDestination

SINK = "http://e2e-sink:8080"
NO_RETRY = RetryConfig(max_attempts=1)
#: A literal token in a source's config: printed or saved, it is a leak.
LITERAL_TOKEN = "dist-r32a-literal-tok"


class R32aParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[NotRequired[str], Param("The sink as the caller sees it", default=SINK)]


def _sink(params: Any) -> str:
    return str(params.get("sink_url") or SINK)


def _id(record: Any) -> Any:
    row: Dict[str, Any] = record
    return row["id"] if "id" in row else row["data"]["id"]


def _ingest(params: Any, records: List[Any], channel: str = "", **options: Any) -> Any:
    """One POST of the job's ids (and its share of the pushed records) to the sink."""
    shares: List[Any] = params.get("pushed_records") or []
    pushed = [_id(r) for r in shares]
    return api_destination(
        url=f"{_sink(params)}/ingest/{channel or params['run']}",
        body={"records": [{"id": _id(r)} for r in records], "pushed": pushed},
        retry_config=NO_RETRY,
        **options,
    )


# --------------------------------------------------------------------------------
# Parameters
# --------------------------------------------------------------------------------


class R32aCredParams(R32aParams, total=False):
    api_token: NotRequired[str]
    dsn: NotRequired[str]
    token_id: Annotated[NotRequired[int], Param(default=1)]
    count: Annotated[NotRequired[int], Param(default=2)]
    tags: NotRequired[List[str]]


class DistR32aParams(AbstractPipeline[R32aCredParams]):
    name = "dist_r32a_params"

    def define_jobs(self, runtime_params: R32aCredParams) -> Any:
        yield job([{"id": i} for i in range(1, int(runtime_params.get("count", 2)) + 1)])

    def define_transformations(self, records: List[Any], runtime_params: R32aCredParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32aCredParams) -> Any:
        return _ingest(runtime_params, records)


# --------------------------------------------------------------------------------
# PushPipelines
# --------------------------------------------------------------------------------


class DistR32aPush(PushPipeline[R32aParams]):
    name = "dist_r32a_push"
    records_per_job = 2

    def define_transformations(self, records: List[Any], runtime_params: R32aParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32aParams) -> Any:
        return _ingest(runtime_params, records)


class DistR32aKeyed(PushPipeline[R32aParams]):
    name = "dist_r32a_keyed"
    records_per_job = 2

    def define_source(self, runtime_params: R32aParams) -> Any:
        return mock_source([{"id": _id(r)} for r in runtime_params.get("pushed_records", [])])

    def define_transformations(self, records: List[Any], runtime_params: R32aParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32aParams) -> Any:
        return _ingest(runtime_params, records)


class DistR32aOptional(PushPipeline[R32aParams]):
    name = "dist_r32a_optional"

    def define_transformations(self, records: List[Any], runtime_params: R32aParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32aParams) -> Any:
        kept = _ingest(runtime_params, records)
        refused = _ingest(runtime_params, records, channel=f"{runtime_params['run']}-opt")
        return fan_out(kept, refused, optional=[refused])


# --------------------------------------------------------------------------------
# A define_jobs generator with per-job params
# --------------------------------------------------------------------------------


class DistR32aJobs(AbstractPipeline[R32aParams]):
    name = "dist_r32a_jobs"

    def define_jobs(self, runtime_params: R32aParams) -> Any:
        yield job([{"id": 1}], contact="ops@dist-r32a-secret.io")
        yield job([{"id": 2}], contact="dev@dist-r32a-secret.io")

    def define_transformations(self, records: List[Any], runtime_params: R32aParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32aParams) -> Any:
        return _ingest(runtime_params, records)


# --------------------------------------------------------------------------------
# Custom sources: a literal credential, and one a worker cannot rebuild
# --------------------------------------------------------------------------------


class DistR32aTokenSource(BaseSource):
    secret_fields = ("token",)

    def __init__(self, token: str, rows: int = 1) -> None:
        super().__init__({"token": token, "rows": rows})

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> Any:
        return [{"id": i} for i in range(1, int(self.config["rows"]) + 1)]

    def health_check(self) -> bool:
        return True


class DistR32aCannotRebuild(BaseSource):
    """``__init__`` takes ``endpoint`` but the config says ``url``."""

    def __init__(self, endpoint: str) -> None:
        super().__init__({"url": endpoint})

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> Any:
        return [{"id": 1}]

    def health_check(self) -> bool:
        return True


class R32aSourceParams(R32aParams, total=False):
    kind: Annotated[NotRequired[str], Param(default="literal")]


class DistR32aSources(AbstractPipeline[R32aSourceParams]):
    name = "dist_r32a_sources"

    def define_source(self, runtime_params: R32aSourceParams) -> Any:
        if runtime_params.get("kind") == "rebuild":
            return DistR32aCannotRebuild("http://dist-r32a.invalid")
        return DistR32aTokenSource(LITERAL_TOKEN, rows=2)

    def define_transformations(self, records: List[Any], runtime_params: R32aSourceParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32aSourceParams) -> Any:
        return _ingest(runtime_params, records)


# --------------------------------------------------------------------------------
# Kafka keyed per record
# --------------------------------------------------------------------------------


class DistR32aUnprobedKafka(KafkaDestination):
    """A ``kafka_destination`` whose health probe passes, so the send itself runs."""

    async def health_check(self) -> bool:
        return True


class R32aKafkaParams(R32aParams, total=False):
    complete: Annotated[NotRequired[str], Param(default="yes")]
    bootstrap: Annotated[NotRequired[str], Param(default="127.0.0.1:1")]


class DistR32aKafka(AbstractPipeline[R32aKafkaParams]):
    name = "dist_r32a_kafka"

    def define_jobs(self, runtime_params: R32aKafkaParams) -> Any:
        second: Dict[str, Any] = {"id": 2, "run": runtime_params["run"]}
        if runtime_params.get("complete") == "yes":
            second["tenant"] = "b"
        yield job([{"id": 1, "run": runtime_params["run"], "tenant": "a"}, second])

    def define_transformations(self, records: List[Any], runtime_params: R32aKafkaParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32aKafkaParams) -> Any:
        return DistR32aUnprobedKafka(
            bootstrap_servers=runtime_params.get("bootstrap") or "127.0.0.1:1",
            topic="dist-r32a",
            key="{tenant}",
            retry_config=NO_RETRY,
        )


# --------------------------------------------------------------------------------
# Steps that call the sink's users API
# --------------------------------------------------------------------------------


def _user_url(params: Any, record: Any) -> str:
    return f"{_sink(params)}/api/{params['run']}/users/{_id(record)}"


@transformation("dist_r32a_lookup")
def dist_r32a_lookup(records: List[Dict[str, Any]], runtime_params: R32aParams) -> List[Any]:
    with httpx.Client(timeout=10) as client:
        for record in records:
            client.get(_user_url(runtime_params, record))
    return records


@transformation("dist_r32a_lookup_or_skip", per_record=True, on_error="skip")
def dist_r32a_lookup_or_skip(record: Dict[str, Any], runtime_params: R32aParams) -> Any:
    httpx.get(_user_url(runtime_params, record), timeout=10)
    return record


@transformation("dist_r32a_lookup_quietly")
def dist_r32a_lookup_quietly(
    records: List[Dict[str, Any]], runtime_params: R32aParams
) -> List[Any]:
    for record in records:
        try:
            httpx.get(_user_url(runtime_params, record), timeout=10)
        except Exception:  # the pipeline swallows its own failure
            pass
    return records


class R32aSwallowParams(R32aParams, total=False):
    how: Annotated[NotRequired[str], Param(default="try")]


class DistR32aSwallows(AbstractPipeline[R32aSwallowParams]):
    name = "dist_r32a_swallows"

    def define_jobs(self, runtime_params: R32aSwallowParams) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: R32aSwallowParams) -> Any:
        how = runtime_params.get("how")
        if how == "skip":
            return [dist_r32a_lookup_or_skip]
        if how == "plain":
            return [dist_r32a_lookup]
        return [dist_r32a_lookup_quietly]

    def define_destination(self, records: List[Any], runtime_params: R32aSwallowParams) -> Any:
        return _ingest(runtime_params, records)
