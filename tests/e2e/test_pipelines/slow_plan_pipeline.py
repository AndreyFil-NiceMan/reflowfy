"""A pipeline that is slow to plan, for ``tests/e2e/test_database_trouble.py``.

Each job sends its one record to the mock server (``/gaps/<run>/records``), so a test counts
how often each was written.
"""

import time
from typing import Any, Dict, Iterator, List, Optional

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    BaseSource,
    Param,
    Records,
    RuntimeParams,
    Transformations,
)
from tests.e2e.test_pipelines.framework_gaps_pipelines import gap_destination


class E2ESlowPlanSource(BaseSource):
    """``slices`` jobs of one record, ``id`` 1..n. Planning sleeps ``slice_seconds`` before
    each (a slow index or table being enumerated) and raises after ``fail_after`` of them;
    ``job_seconds`` is how long a job's fetch takes."""

    def __init__(
        self,
        slices: int,
        slice_seconds: float = 0.0,
        fail_after: int = 0,
        job_seconds: float = 0.0,
        record: int = 0,
    ):
        super().__init__(
            {
                "slices": slices,
                "slice_seconds": slice_seconds,
                "fail_after": fail_after,
                "job_seconds": job_seconds,
                "record": record,
            }
        )

    def split(self, runtime_params: Dict[str, Any]) -> Iterator["E2ESlowPlanSource"]:
        for record in range(1, self.config["slices"] + 1):
            time.sleep(self.config["slice_seconds"])
            if self.config["fail_after"] and record > self.config["fail_after"]:
                raise RuntimeError("the source went away while it was enumerated")
            yield E2ESlowPlanSource(**{**self.config, "record": record})

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> List[Any]:
        time.sleep(self.config["job_seconds"])
        return [{"id": self.config["record"]}]

    def health_check(self) -> bool:
        return True


class SlowPlanParams(RuntimeParams, total=False):
    run: Required[str]
    slices: Annotated[NotRequired[int], Param("Jobs to plan", default=3)]
    slice_seconds: Annotated[NotRequired[float], Param("Planning time per job", default=0.0)]
    fail_after: Annotated[NotRequired[int], Param("Planning raises after n jobs", default=0)]
    job_seconds: Annotated[NotRequired[float], Param("Fetch time per job", default=0.0)]


class E2ESlowPlanPipeline(AbstractPipeline[SlowPlanParams]):
    name = "e2e_slow_plan"

    def define_source(self, runtime_params: SlowPlanParams) -> BaseSource:
        return E2ESlowPlanSource(
            slices=runtime_params.get("slices", 3),
            slice_seconds=runtime_params.get("slice_seconds", 0.0),
            fail_after=runtime_params.get("fail_after", 0),
            job_seconds=runtime_params.get("job_seconds", 0.0),
        )

    def define_transformations(
        self, records: Records, runtime_params: SlowPlanParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: Records, runtime_params: SlowPlanParams
    ) -> BaseDestination:
        destination: BaseDestination = gap_destination(runtime_params["run"], "records")
        return destination
