"""``pipeline_destination``: send a job's records to another pipeline.

::

    def define_destination(self, records, params):
        return pipeline_destination("enrich_orders", params={"region": "eu"})

    # or, with no params, the PushPipeline class itself:
    def define_destination(self, records, params):
        return EnrichOrders

The records the job sends become the pushed input (``records``) of a run of that
:class:`~reflowfy.PushPipeline`, started once the job succeeds — the same path as
:func:`~reflowfy.start_pipeline` (``core/pipeline_starts.py``), so the same limits, the same
once-per-job guarantee, and nothing started by a job that fails. It works wherever a
destination does: in a list or ``fan_out`` beside another destination, or returned per
record by a ``@destination(per_record=True)`` function (records of one job routed to the same
target and params become one run).
"""

from typing import Any, Dict, List, Optional

from reflowfy.core.async_utils import run_in_thread
from reflowfy.core.pipeline_starts import check_rate_limit, check_target, request_start
from reflowfy.core.start_buffer import ORIGIN_DESTINATION, StartRequest
from reflowfy.destinations.base import BaseDestination, RetryConfig


class PipelineDestination(BaseDestination):
    """Hands the records it is sent to a run of a PushPipeline (see the module doc)."""

    # Nothing leaves the system: the child run has its own limits.
    record_pacing = "none"

    def __init__(
        self,
        pipeline: str,
        params: Optional[Dict[str, Any]] = None,
        rate_limit: Optional[float] = None,
        retry_config: Optional[RetryConfig] = None,
    ):
        self.owner = f"pipeline_destination({pipeline!r})"
        # Checked here, inside define_destination, so a wrong target fails the job there
        # and not at the send. records=[] stands for "will be pushed": check_records.
        check_rate_limit(self.owner, rate_limit)
        given = check_target(pipeline, records=[], params=params, owner=self.owner)
        super().__init__(
            {"pipeline": pipeline, "params": given, "rate_limit": rate_limit}, retry_config
        )
        self.pipeline = pipeline
        self.params = given
        self.rate_limit = rate_limit

    def why_not_parked(self) -> Optional[str]:
        return "it sends to a pipeline"

    def check_records(self, records: List[Any]) -> None:
        """The target's own validation, which may read the records, as ``/run`` does it."""
        check_target(self.pipeline, records=records, params=self.params, owner=self.owner)

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        if not records:
            return
        # Here too: one that is the job's only destination, or optional, is asked nowhere else.
        # User code: off the event loop, which the worker's Kafka heartbeat needs.
        await run_in_thread(self.check_records, records)
        request_start(
            StartRequest(
                pipeline=self.pipeline,
                records=list(records),
                params=self.params,
                rate_limit=self.rate_limit,
                origin=ORIGIN_DESTINATION,
            ),
            self.owner,
        )

    async def health_check(self) -> bool:
        """Nothing to reach: the records go to the database with the job."""
        return True

    def span_target(self) -> Dict[str, Any]:
        return {"target_pipeline": self.pipeline}

    def health_key(self) -> Optional[str]:
        return f"pipeline:{self.pipeline}"

    def identity_config(self) -> Dict[str, Any]:
        """The target and its params: where the records go. The rate limit is how fast."""
        return {"pipeline": self.pipeline, "params": self.params}


def pipeline_destination(
    pipeline: str,
    *,
    params: Optional[Dict[str, Any]] = None,
    rate_limit: Optional[float] = None,
) -> PipelineDestination:
    """A destination that pushes the job's records to a run of the PushPipeline ``pipeline``.

    Args:
        pipeline: The target PushPipeline's name.
        params: The target's own params (the parent's are not passed on).
        rate_limit: The child run's rate limit (jobs/min), as ``/run``'s override.

    Raises:
        PipelineStartError: the target is not registered, is not a PushPipeline, or the
            params fail its validation.
    """
    return PipelineDestination(pipeline, params=params, rate_limit=rate_limit)
