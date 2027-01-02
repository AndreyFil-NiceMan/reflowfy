"""Pipelines for review 32 F over Kafka and real workers (``test_review32_f.py``).

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the workers see it (the tests also run some of them with `reflowfy test` in a
project, passing the sink as the test machine sees it).

    dist_r32f_reused_fan_out  ``jobs`` one-record jobs; ``define_destination`` returns the
                              same ``fan_out`` instance for every job of a run in a process
                              (kept in a module dict): a required ``PUT /record/<run>/<id>``
                              carrying ``?host=<hostname:pid>`` (a step stamps it) and an
                              optional ``DistR32fFirstJobFails``, which refuses the first job
                              this process sends it for the run and takes every later one
    dist_r32f_unhealthy_dedup ``enable_duplicate_records = False``; one job of three records
                              to ``PUT /record/<run>/<id>`` and an optional
                              ``POST /ingest/<run>.opt``; with ``opt_down`` its URL carries
                              ``?head_status=503`` (its health probe fails: not sent to).
                              Its ``dedup_identity`` names the run only, and a header unique
                              to the run gives it a health result of its own
    dist_r32f_long_source     30 records from ``mock_source``, each with a ``tail`` marker a
                              step drops: only the source's config (the ``🔌 Source:`` line
                              of `reflowfy test`) holds it
    dist_r32f_skips           ids 1..6: a per-record step skips the odd ones, a batch step
                              none, a ``@destination(per_record=True)`` route skips 6; 2 and
                              4 are sent

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

import os
import socket
from typing import Any, ClassVar, Dict, FrozenSet, List, Optional, Tuple

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    PermanentDestinationError,
    RecordDestination,
    RetryConfig,
    RuntimeParams,
    SkipRecord,
    api_destination,
    destination,
    fan_out,
    job,
    mock_source,
    transformation,
)


@destination("each_review32_f", per_record=True)
def _to_one(record: Any, runtime_params: Any, *, one: BaseDestination) -> BaseDestination:
    return one


def each_record(one: BaseDestination) -> RecordDestination:
    """As tests/e2e/test_pipelines/each_record.py, which the project this file is copied to lacks."""
    return _to_one(one=one)


SINK = "http://e2e-sink:8080"
NO_RETRY = RetryConfig(max_attempts=1)


def _sink(params: Any) -> str:
    return str(params.get("sink_url", SINK))


def _record_request(runtime_params: Any, **options: Any) -> Any:
    """One ``PUT /record/<run>/<id>`` per record, the record as the body."""
    return api_destination(
        url=f"{_sink(runtime_params)}/record/{runtime_params['run']}/{{id}}",
        method="PUT",
        **options,
    )


def _per_record(runtime_params: Any, **options: Any) -> Any:
    return each_record(_record_request(runtime_params, **options))


class DistR32fParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    jobs: Annotated[NotRequired[int], Param("One-record jobs", default=12)]
    opt_down: Annotated[NotRequired[bool], Param("The optional one is unhealthy", default=False)]


# --------------------------------------------------------------------------------
# One fan_out instance returned for every job of a run
# --------------------------------------------------------------------------------


class DistR32fFirstJobFails(BaseDestination):
    """Refuses the first job (by its records' ids) this process sends it for a run, on
    every attempt; takes the records of every later job (and writes them nowhere)."""

    first: ClassVar[Dict[Tuple[int, str], FrozenSet[Any]]] = {}

    def __init__(self, run: str):
        super().__init__({"run": run}, NO_RETRY)

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        ids = frozenset(r["id"] for r in records)
        key = (os.getpid(), str(self.config["run"]))
        if DistR32fFirstJobFails.first.setdefault(key, ids) == ids:
            raise PermanentDestinationError("dist_r32f_first_job_fails", "refuses this job")

    async def health_check(self) -> bool:
        return True


_FAN_OUTS: Dict[str, Any] = {}


@transformation("dist_r32f_stamp_host")
def dist_r32f_stamp_host(
    records: List[Dict[str, Any]], runtime_params: DistR32fParams
) -> List[Any]:
    host = f"{socket.gethostname()}:{os.getpid()}"
    return [{**record, "host": host} for record in records]


class DistR32fReusedFanOut(AbstractPipeline[DistR32fParams]):
    name = "dist_r32f_reused_fan_out"

    def define_jobs(self, runtime_params: DistR32fParams) -> Any:
        for i in range(1, runtime_params.get("jobs", 12) + 1):
            yield job([{"id": i}])

    def define_transformations(self, records: List[Any], runtime_params: DistR32fParams) -> Any:
        return [dist_r32f_stamp_host]

    def define_destination(self, records: List[Any], runtime_params: DistR32fParams) -> Any:
        run = runtime_params["run"]
        if run not in _FAN_OUTS:
            flaky = DistR32fFirstJobFails(run)
            required = _per_record(runtime_params, params={"host": "{host}"})
            _FAN_OUTS[run] = fan_out(required, flaky, optional=[flaky])
        return _FAN_OUTS[run]


# --------------------------------------------------------------------------------
# Content dedup: an optional destination skipped as unhealthy gives back its claims
# --------------------------------------------------------------------------------


class DistR32fUnhealthyDedup(AbstractPipeline[DistR32fParams]):
    name = "dist_r32f_unhealthy_dedup"
    enable_duplicate_records = False

    def define_jobs(self, runtime_params: DistR32fParams) -> Any:
        yield job([{"id": 1}, {"id": 2}, {"id": 3}])

    def define_transformations(self, records: List[Any], runtime_params: DistR32fParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR32fParams) -> Any:
        run = runtime_params["run"]
        url = f"{_sink(runtime_params)}/ingest/{run}.opt"
        if runtime_params.get("opt_down"):
            url += "?head_status=503"
        optional = api_destination(
            url=url,
            body={"records": records},
            headers={"X-R32F-Run": run},  # a client of its own: a health result of its own
            retry_config=NO_RETRY,
            # Where it writes, whatever the URL's ?head_status: one identity in both runs.
            dedup_identity={"dist_r32f_unhealthy_dedup": run},
        )
        return fan_out(_per_record(runtime_params), optional, optional=[optional])


# --------------------------------------------------------------------------------
# reflowfy test: a long source line; the skip summary
# --------------------------------------------------------------------------------


@transformation("dist_r32f_drop_tail")
def dist_r32f_drop_tail(records: List[Dict[str, Any]], runtime_params: DistR32fParams) -> List[Any]:
    return [{k: v for k, v in r["data"].items() if k != "tail"} for r in records]


class DistR32fLongSource(AbstractPipeline[DistR32fParams]):
    name = "dist_r32f_long_source"

    def define_source(self, runtime_params: DistR32fParams) -> Any:
        return mock_source([{"id": i, "tail": f"tail-{i}"} for i in range(1, 31)])

    def define_transformations(self, records: List[Any], runtime_params: DistR32fParams) -> Any:
        return [dist_r32f_drop_tail]

    def define_destination(self, records: List[Any], runtime_params: DistR32fParams) -> Any:
        return _per_record(runtime_params)


@transformation("dist_r32f_skip_odd", per_record=True)
def dist_r32f_skip_odd(record: Dict[str, Any], runtime_params: DistR32fParams) -> Dict[str, Any]:
    if record["data"]["id"] % 2:
        raise SkipRecord("odd id")
    return record["data"]  # mock_source wraps each record in "data"


@transformation("dist_r32f_keep_all")
def dist_r32f_keep_all(records: List[Dict[str, Any]], runtime_params: DistR32fParams) -> List[Any]:
    return records


@destination(name="dist_r32f_route", per_record=True)
def dist_r32f_route(record: Dict[str, Any], runtime_params: DistR32fParams) -> Any:
    if record["id"] == 6:
        raise SkipRecord("no route for six")
    return _record_request(runtime_params)


class DistR32fSkips(AbstractPipeline[DistR32fParams]):
    name = "dist_r32f_skips"

    def define_source(self, runtime_params: DistR32fParams) -> Any:
        return mock_source([{"id": i} for i in range(1, 7)])

    def define_transformations(self, records: List[Any], runtime_params: DistR32fParams) -> Any:
        return [dist_r32f_skip_odd, dist_r32f_keep_all]

    def define_destination(self, records: List[Any], runtime_params: DistR32fParams) -> Any:
        return dist_r32f_route
