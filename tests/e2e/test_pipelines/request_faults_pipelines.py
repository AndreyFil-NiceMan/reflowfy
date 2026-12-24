"""Pipelines for the faults of the 2026-12-23 bug hunt in what a request asks for and in the
run it starts (``tests/e2e/test_request_faults.py``, and over Kafka
``tests/e2e_distributed/test_request_faults.py``).

``e2e_request_ratio``         a parameter whose choices are numbers with a fraction
``e2e_request_parked_retry``  jobs long enough to park, the first two of which fail and wait a
                              minute for their retry
"""

from typing import Any, Dict, List

from typing_extensions import NotRequired

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    RuntimeParams,
    console_destination,
    job,
    mock_source,
)
from reflowfy.core.abstract_pipeline import PipelineParameter
from reflowfy.core.job_retry import JobRetryConfig


class RatioParams(RuntimeParams, total=False):
    ratio: NotRequired[float]


class E2ERequestRatio(AbstractPipeline[RatioParams]):
    name = "e2e_request_ratio"

    def define_parameters(self) -> List[PipelineParameter]:
        return [PipelineParameter(name="ratio", param_type=float, choices=[0.5, 1.0], default=0.5)]

    def define_source(self, runtime_params: RatioParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RatioParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RatioParams) -> Any:
        return console_destination()


class _Down(BaseDestination):
    """A destination of the user's own that is not there."""

    async def send(self, records: List[Any], metadata: Dict[str, Any] | None = None) -> None:
        raise ConnectionError("nobody answers")

    async def health_check(self) -> bool:
        return True


class ParkedRetryParams(RuntimeParams, total=False):
    broken: NotRequired[bool]


class E2ERequestParkedRetry(AbstractPipeline[ParkedRetryParams]):
    name = "e2e_request_parked_retry"
    #: Ten records a second, and 101 of them a job: over the 10 s from which a job parks.
    record_rate_limit = 600
    job_retry = JobRetryConfig(max_retries=1, backoff_seconds=60)

    def define_jobs(self, runtime_params: ParkedRetryParams) -> Any:
        for number in range(3):
            records = [{"id": f"{number}-{i}"} for i in range(101)]
            yield job(records, broken=number < 2)

    def define_transformations(self, records: List[Any], runtime_params: ParkedRetryParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: ParkedRetryParams) -> Any:
        return _Down({}) if runtime_params.get("broken") else console_destination()
