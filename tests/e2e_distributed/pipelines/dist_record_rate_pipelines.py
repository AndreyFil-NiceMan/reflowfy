"""Pipelines for the record rate limit tests (``test_record_rate_limit.py``).

dist_record_rate    ``total`` generated records in jobs of ``per_job``, every record in its own
                    ``PUT <sink>/record/<run>/<id>`` (``api_destination`` per record), at
                    ``record_rate_limit`` = 1200 a minute (20 a second) for every worker
                    together, after one pass-through step. The sink stamps when each
                    request arrived.

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

from datetime import date, timedelta
from typing import Any, Iterator

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    Record,
    Records,
    RuntimeParams,
    Transformations,
    chunk,
    job,
    transformation,
)
from reflowfy.destinations.api import api_destination
from reflowfy.destinations.base import RetryConfig
from tests.e2e.test_pipelines.each_record import each_record

SINK = "http://e2e-sink:8080"


class DistRecordRateParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    total: Annotated[NotRequired[int], Param("Records to generate", default=240)]
    per_job: Annotated[NotRequired[int], Param("Records per job", default=20)]
    pad: Annotated[NotRequired[int], Param("Extra characters in every record", default=0)]
    day: date
    grow: Annotated[
        NotRequired[int], Param("Characters a per-record transformation adds", default=0)
    ]


@transformation("dist_record_rate_grow", per_record=True)
def dist_record_rate_grow(record: Record, runtime_params: DistRecordRateParams) -> Record:
    grown = {**record, "body": "x" * runtime_params.get("grow", 0)}
    if "day" in runtime_params:  # a date in every slice, not the text the job's row keeps
        grown["before"] = str(runtime_params["day"] - timedelta(days=1))
    return grown


@transformation("dist_record_rate_pass")
def dist_record_rate_pass(records: Records, runtime_params: DistRecordRateParams) -> Records:
    """Sends the records as they are: a step for the job's stats to report (a parked job
    must keep it after its resumed deliveries, which transform nothing)."""
    return records


class DistRecordRate(AbstractPipeline[DistRecordRateParams]):
    """Generated records, one request each, 1200 a minute across the worker pool."""

    name = "dist_record_rate"
    description = "Distributed E2E: generated records -> one request per record, rate-limited"
    record_rate_limit = 1200  # records per minute, all workers together: 20 a second

    def define_jobs(self, runtime_params: DistRecordRateParams) -> Iterator[Any]:
        records = [
            {"id": i, "run": runtime_params["run"], "pad": "x" * runtime_params.get("pad", 0)}
            for i in range(1, runtime_params.get("total", 240) + 1)
        ]
        for part in chunk(records, runtime_params.get("per_job", 20)):
            yield job(part)

    def define_transformations(
        self, records: Records, runtime_params: DistRecordRateParams
    ) -> Transformations:
        if runtime_params.get("grow"):
            return [dist_record_rate_grow]
        return [dist_record_rate_pass]

    def define_destination(
        self, records: Records, runtime_params: DistRecordRateParams
    ) -> BaseDestination:
        sink = runtime_params.get("sink_url", SINK)
        return each_record(
            api_destination(
                url=f"{sink}/record/{runtime_params['run']}/{{id}}",
                method="PUT",
                retry_config=RetryConfig(max_attempts=1),
            )
        )
