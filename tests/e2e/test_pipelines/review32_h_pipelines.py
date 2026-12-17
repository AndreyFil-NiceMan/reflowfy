"""E2E pipelines for review 32, part H (``tests/e2e/test_review32_h.py``).

Each sends to the mock API's ``/gaps/{run}/{name}`` under a per-test ``run`` key.

- ``e2e_r32h_source_error``: a custom source whose ``fetch`` raises
  ``SourceError("e2e_r32h_api", "HTTP 500")`` (no ``original_error``, which used to be a
  ``TypeError`` raised in its place); ``job_retry`` retries a ``SourceError`` once.
- ``e2e_r32h_plan_records``: ``define_jobs`` returns record dicts, not jobs, so planning
  fails with the hint on how to make one job.
- ``e2e_r32h_option_hint``: a step built with an option nothing is close to.
  ``scenario="far"``: ``e2e_r32h_scale(zzz=2)`` (it takes ``factor``);
  ``scenario="none"``: ``e2e_r32h_plain(factor=2)`` (it takes no options); otherwise
  ``e2e_r32h_scale(factor=2)`` and the record arrives.
"""

from typing import Any, Dict, List, Optional

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    BaseSource,
    JobRetryConfig,
    Param,
    RuntimeParams,
    SourceError,
    job,
    transformation,
)
from tests.e2e.test_pipelines.framework_gaps_pipelines import gap_destination


class R32hParams(RuntimeParams, total=False):
    run: str
    scenario: Annotated[NotRequired[str], Param(default="ok")]


# ---------------------------------------------------------------------------
# SourceError with no original_error
# ---------------------------------------------------------------------------


class R32hRaisingSource(BaseSource):
    """One job whose fetch fails as an HTTP source would, with a two-argument SourceError."""

    def __init__(self, label: str):
        super().__init__({"label": label})

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> List[Any]:
        raise SourceError(self.config["label"], "HTTP 500")

    def health_check(self) -> bool:
        return True


class R32hSourceError(AbstractPipeline[R32hParams]):
    name = "e2e_r32h_source_error"
    job_retry = JobRetryConfig(max_retries=1, backoff_seconds=0.5, max_backoff_seconds=1)

    def define_source(self, runtime_params: R32hParams) -> Any:
        return R32hRaisingSource("e2e_r32h_api")

    def define_transformations(self, records: List[Any], runtime_params: R32hParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32hParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "source_error")


# ---------------------------------------------------------------------------
# define_jobs returning records, not jobs
# ---------------------------------------------------------------------------


class R32hPlanRecords(AbstractPipeline[R32hParams]):
    name = "e2e_r32h_plan_records"

    def define_jobs(self, runtime_params: R32hParams) -> Any:
        return [{"id": 1}, {"id": 2}]  # records: each element must be one job

    def define_transformations(self, records: List[Any], runtime_params: R32hParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32hParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "plan_records")


# ---------------------------------------------------------------------------
# An option nothing is close to: the error lists what the step takes
# ---------------------------------------------------------------------------


@transformation("e2e_r32h_scale")
def e2e_r32h_scale(
    records: List[Dict[str, Any]], runtime_params: R32hParams, *, factor: int
) -> List[Dict[str, Any]]:
    return [{**r, "value": r["id"] * factor} for r in records]


@transformation("e2e_r32h_plain")
def e2e_r32h_plain(records: List[Dict[str, Any]], runtime_params: R32hParams) -> List[Any]:
    return records


class R32hOptionHint(AbstractPipeline[R32hParams]):
    name = "e2e_r32h_option_hint"

    def define_jobs(self, runtime_params: R32hParams) -> Any:
        yield job([{"id": 3}])

    def define_transformations(self, records: List[Any], runtime_params: R32hParams) -> Any:
        scenario = runtime_params.get("scenario")
        if scenario == "far":
            far: Dict[str, Any] = {"zzz": 2}
            return [e2e_r32h_scale(**far)]
        if scenario == "none":
            given: Dict[str, Any] = {"factor": 2}
            return [e2e_r32h_plain(**given)]
        return [e2e_r32h_scale(factor=2)]

    def define_destination(self, records: List[Any], runtime_params: R32hParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "option_hint")
