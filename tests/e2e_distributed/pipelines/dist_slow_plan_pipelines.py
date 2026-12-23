"""A pipeline that is slow to plan (``test_database_trouble.py``).

dist_slow_plan   ``slices`` jobs of one record each, ``slice_seconds`` of planning before
                 each; delivered to the sink channel ``run`` with ids ``<tag>-<n>``.

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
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
from reflowfy.destinations.api import api_destination

SINK = "http://e2e-sink:8080"


class DistSlowPlanSource(BaseSource):
    """``slices`` jobs; planning sleeps ``slice_seconds`` before each, as a slow index or
    table being enumerated does."""

    def __init__(self, slices: int, slice_seconds: float = 0.0, record: int = 0):
        super().__init__({"slices": slices, "slice_seconds": slice_seconds, "record": record})

    def split(self, runtime_params: Dict[str, Any]) -> Iterator["DistSlowPlanSource"]:
        for record in range(1, self.config["slices"] + 1):
            time.sleep(self.config["slice_seconds"])
            yield DistSlowPlanSource(**{**self.config, "record": record})

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> List[Any]:
        return [{"n": self.config["record"]}]

    def health_check(self) -> bool:
        return True


class DistSlowPlanParams(RuntimeParams, total=False):
    run: Required[str]
    tag: Annotated[NotRequired[str], Param("Prefix of the delivered ids", default="r")]
    slices: Annotated[NotRequired[int], Param("Jobs to plan", default=3)]
    slice_seconds: Annotated[NotRequired[float], Param("Planning time per job", default=0.0)]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]


class DistSlowPlan(AbstractPipeline[DistSlowPlanParams]):
    name = "dist_slow_plan"
    description = "Distributed E2E: planning that takes long"

    def define_source(self, runtime_params: DistSlowPlanParams) -> BaseSource:
        return DistSlowPlanSource(
            runtime_params.get("slices", 3), runtime_params.get("slice_seconds", 0.0)
        )

    def define_transformations(
        self, records: Records, runtime_params: DistSlowPlanParams
    ) -> Transformations:
        return []

    def define_destination(
        self, records: Records, runtime_params: DistSlowPlanParams
    ) -> BaseDestination:
        tag = runtime_params.get("tag", "r")
        return api_destination(
            url=f"{runtime_params.get('sink_url', SINK)}/ingest/{runtime_params['run']}",
            body={"records": [{"id": f"{tag}-{r['n']}"} for r in records]},
        )
