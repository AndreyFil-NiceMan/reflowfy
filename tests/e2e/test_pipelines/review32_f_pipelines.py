"""E2E pipelines for review-32 finding group F (``tests/e2e/test_review32_f.py``).

Each sends to the mock API (``tests/e2e/destinations/mock_api_server.py``) under a
per-test ``run`` key (``/gaps/{run}/{name}``), so tests never see each other's requests.

- ``e2e_r32f_reused_fan_out``: ``jobs`` one-record jobs. ``define_destination`` returns the
  same ``fan_out`` instance for every job of a run (built once, kept in a module dict): a
  required ``/gaps/{run}/req`` and an optional ``R32fFirstJobFails``, which refuses the
  first job this process sends it for the run and takes every later one. A step stamps each
  record with ``host`` (hostname:pid), so a test knows which process ran which job.
- ``e2e_r32f_pause_self``: ``jobs`` one-record jobs, sent to ``/gaps/{run}/paused``. The
  first job to start sleeps 1.2 s (so the dispatch loop checks the execution's state again at
  the next one's start); the second to start, whichever it is (the jobs of a plan are sent in
  no promised order), pauses its own execution through ``manager_url`` and returns at once,
  so the next jobs are claimed before the loop sees the pause: the worker hands them back
  (``job_paused``).
- ``e2e_r32f_unhealthy_dedup``: ``enable_duplicate_records = False``; one job of three
  records to ``fan_out(/gaps/{run}/req, /gaps/{run}/opt, optional=[opt])``. With
  ``opt_down`` the optional one's URL carries ``?head_status=503``: its health probe fails,
  so it is not sent to. Its ``dedup_identity`` names the run only (the same claims in both
  runs); a header unique to the run gives it a health result of its own.
"""

import os
import socket
import time
from typing import Any, ClassVar, Dict, FrozenSet, List, Optional, Tuple

import httpx
from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    PermanentDestinationError,
    RetryConfig,
    RuntimeParams,
    api_destination,
    fan_out,
    job,
    transformation,
)
from tests.e2e.test_pipelines.framework_gaps_pipelines import NO_RETRY, gap_destination, gap_url
from tests.e2e.test_pipelines.each_record import each_record

MANAGER_INTERNAL_URL = os.getenv("E2E_R32F_MANAGER_URL", "http://localhost:8001")


class R32fParams(RuntimeParams, total=False):
    run: str
    jobs: Annotated[NotRequired[int], Param(default=3)]


# ---------------------------------------------------------------------------
# One fan_out instance returned for every job of a run
# ---------------------------------------------------------------------------


class R32fFirstJobFails(BaseDestination):
    """Refuses the first job (by its records' ids) this process sends it for a run, on
    every attempt; takes the records of every later job (and writes them nowhere)."""

    first: ClassVar[Dict[Tuple[int, str], FrozenSet[Any]]] = {}

    def __init__(self, run: str):
        super().__init__({"run": run}, RetryConfig(max_attempts=1))

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        ids = frozenset(r["id"] for r in records)
        key = (os.getpid(), str(self.config["run"]))
        if R32fFirstJobFails.first.setdefault(key, ids) == ids:
            raise PermanentDestinationError("r32f_first_job_fails", "refuses this job")

    async def health_check(self) -> bool:
        return True


_FAN_OUTS: Dict[str, Any] = {}


@transformation("e2e_r32f_stamp_host")
def e2e_r32f_stamp_host(records: List[Dict[str, Any]], runtime_params: R32fParams) -> List[Any]:
    host = f"{socket.gethostname()}:{os.getpid()}"
    return [{**record, "host": host} for record in records]


class R32fReusedFanOut(AbstractPipeline[R32fParams]):
    name = "e2e_r32f_reused_fan_out"

    def define_jobs(self, runtime_params: R32fParams) -> Any:
        for i in range(1, runtime_params.get("jobs", 3) + 1):
            yield job([{"id": i}])

    def define_transformations(self, records: List[Any], runtime_params: R32fParams) -> Any:
        return [e2e_r32f_stamp_host]

    def define_destination(self, records: List[Any], runtime_params: R32fParams) -> Any:
        run = runtime_params.get("run", "x")
        if run not in _FAN_OUTS:
            flaky = R32fFirstJobFails(run)
            _FAN_OUTS[run] = fan_out(gap_destination(run, "req"), flaky, optional=[flaky])
        return _FAN_OUTS[run]


# ---------------------------------------------------------------------------
# A job pauses its own execution: the next ones are handed back
# ---------------------------------------------------------------------------


class R32fPauseParams(R32fParams, total=False):
    manager_url: Annotated[NotRequired[str], Param(default=MANAGER_INTERNAL_URL)]


#: run -> jobs started (local mode: every job runs in the manager's process).
_STARTED: Dict[str, int] = {}


@transformation("e2e_r32f_pause_on_second_job")
def e2e_r32f_pause_on_second_job(
    records: List[Dict[str, Any]], runtime_params: R32fPauseParams
) -> List[Any]:
    run = runtime_params.get("run", "x")
    _STARTED[run] = _STARTED.get(run, 0) + 1
    if _STARTED[run] == 1:
        time.sleep(1.2)  # the loop checks the state again at the next job's start
    if _STARTED[run] == 2:
        token = os.environ.get("REFLOWFY_API_TOKEN", "").strip()
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        url = runtime_params.get("manager_url", MANAGER_INTERNAL_URL)
        execution_id = runtime_params.get("execution_id", "")
        with httpx.Client(trust_env=False, timeout=10) as client:
            answer = client.post(f"{url}/executions/{execution_id}/pause", headers=headers)
        if answer.status_code != 200:
            raise RuntimeError(f"pause answered HTTP {answer.status_code}")
    return records


class R32fPauseSelf(AbstractPipeline[R32fPauseParams]):
    name = "e2e_r32f_pause_self"

    def define_jobs(self, runtime_params: R32fPauseParams) -> Any:
        for i in range(1, runtime_params.get("jobs", 6) + 1):
            yield job([{"id": i}])

    def define_transformations(self, records: List[Any], runtime_params: R32fPauseParams) -> Any:
        return [e2e_r32f_pause_on_second_job]

    def define_destination(self, records: List[Any], runtime_params: R32fPauseParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "paused")


# ---------------------------------------------------------------------------
# Content dedup: an optional destination skipped as unhealthy gives back its claims
# ---------------------------------------------------------------------------


class R32fDedupParams(R32fParams, total=False):
    opt_down: Annotated[NotRequired[bool], Param(default=False)]


class R32fUnhealthyDedup(AbstractPipeline[R32fDedupParams]):
    name = "e2e_r32f_unhealthy_dedup"
    enable_duplicate_records = False

    def define_jobs(self, runtime_params: R32fDedupParams) -> Any:
        yield job([{"id": 1}, {"id": 2}, {"id": 3}])

    def define_transformations(self, records: List[Any], runtime_params: R32fDedupParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32fDedupParams) -> Any:
        run = runtime_params.get("run", "x")
        url = gap_url(run, "opt")
        if runtime_params.get("opt_down"):
            url += "?head_status=503"
        optional = each_record(
            api_destination(
                url=url,
                headers={"X-R32F-Run": run},  # a client of its own: a health result of its own
                retry_config=NO_RETRY,
                # Where it writes, whatever the URL's ?head_status: one identity in both runs.
                dedup_identity={"e2e_r32f_unhealthy_dedup": run},
            )
        )
        return fan_out(gap_destination(run, "req"), optional, optional=[optional])
