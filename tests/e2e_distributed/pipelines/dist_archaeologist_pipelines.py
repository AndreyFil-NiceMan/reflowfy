"""Distributed E2E pipeline for Archaeologist (``test_archaeologist.py``).

``dist_arch_push`` gets the records found, 100 to a job, and delivers them to the sink channel
``run``.
"""

from typing import Any, List

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    Param,
    PushPipeline,
    RuntimeParams,
    api_destination,
)

SINK = "http://e2e-sink:8080"


class DistArchParams(RuntimeParams, total=False):
    run: Annotated[NotRequired[str], Param("The sink's channel", default="x")]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]


class DistArchPush(PushPipeline[DistArchParams]):
    name = "dist_arch_push"

    def define_transformations(self, records: List[Any], runtime_params: DistArchParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistArchParams) -> Any:
        sink = runtime_params.get("sink_url", SINK)
        body = {"records": [{"id": order_id} for order_id in records]}
        return api_destination(url=f"{sink}/ingest/{runtime_params.get('run', 'x')}", body=body)
