"""E2E pipelines for the review fixes, part A (``tests/e2e/test_review_fixes_a.py``).

Each sends to the mock HTTP server's ``/gaps/{run}/{name}`` under a per-test ``run`` key,
so tests never see each other's requests.

- ``e2e_rva_params_field``: one job of two records to a per-record ``api_destination``
  with ``params_field="query"``. ``scenario="top"``: each record has ``query`` at the top
  (taken off the body, sent as query parameters); ``scenario="nested"``: the records are
  ``{"data": {..., "query": ...}}`` (as built-in sources give them), so no record has the
  field and the destination logs ``api_params_field_unmatched``.
- ``e2e_rva_async_inner``: a sync ``@transformation`` that calls an
  ``AsyncTransformation``'s sync ``apply`` (``run_coroutine_sync`` in the step's thread,
  where no loop runs); the async step raises ``ValueError``, so the job fails.
- ``e2e_rva_dry``: one job of two records, the second without ``tenant``
  (``complete="no"``), to a per-record ``api_destination`` whose URL ends in
  ``{tenant}`` (``to="api"``) or a ``kafka_destination(key="{tenant}")``
  (``to="kafka_key"``): the send fails naming the record, as ``reflowfy test --dry-run``
  does (``tests/e2e/cli/test_review_cli_a.py``).
"""

import os
from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    AsyncTransformation,
    Param,
    RuntimeParams,
    api_destination,
    job,
    kafka_destination,
    transformation,
)
from tests.e2e.test_pipelines.framework_gaps_pipelines import FAST_RETRY, NO_RETRY, gap_url
from tests.e2e.test_pipelines.each_record import each_record

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",  # Docker-internal PLAINTEXT (set by run script)
    os.getenv("E2E_KAFKA_SERVERS", "127.0.0.1:9095"),
)
DRY_TOPIC = "e2e-rva-dry"


class RvaParams(RuntimeParams, total=False):
    run: Required[str]
    scenario: Annotated[NotRequired[str], Param(default="top")]


# ---------------------------------------------------------------------------
# api_destination(params_field=...) that no record of the job has
# ---------------------------------------------------------------------------


class RvaParamsField(AbstractPipeline[RvaParams]):
    name = "e2e_rva_params_field"

    def define_jobs(self, runtime_params: RvaParams) -> Any:
        rows: List[Dict[str, Any]] = [
            {"id": 1, "query": {"tag": "a"}},
            {"id": 2, "query": {"tag": "b"}},
        ]
        if runtime_params.get("scenario") == "nested":
            yield job([{"data": row} for row in rows])
        else:
            yield job(rows)

    def define_transformations(self, records: List[Any], runtime_params: RvaParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RvaParams) -> Any:
        return each_record(
            api_destination(
                url=gap_url(runtime_params["run"], "pf"),
                params_field="query",
                retry_config=FAST_RETRY,
            )
        )


# ---------------------------------------------------------------------------
# A job error raised through run_coroutine_sync carries no loop-probe context
# ---------------------------------------------------------------------------


class E2ERvaInnerAsync(AsyncTransformation):
    name = "e2e_rva_inner_async"

    async def apply_async(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        raise ValueError("e2e rva inner async step failed")


@transformation("e2e_rva_calls_async")
def e2e_rva_calls_async(records: List[Any], runtime_params: RvaParams) -> List[Any]:
    # A sync step runs in a thread with no event loop: the async step's sync apply
    # goes through run_coroutine_sync's no-loop branch.
    return E2ERvaInnerAsync().apply(records, dict(runtime_params))


class RvaAsyncInner(AbstractPipeline[RvaParams]):
    name = "e2e_rva_async_inner"

    def define_jobs(self, runtime_params: RvaParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RvaParams) -> Any:
        return [e2e_rva_calls_async]

    def define_destination(self, records: List[Any], runtime_params: RvaParams) -> Any:
        return each_record(
            api_destination(url=gap_url(runtime_params["run"], "inner"), retry_config=NO_RETRY)
        )


# ---------------------------------------------------------------------------
# The send fails where reflowfy test --dry-run does
# ---------------------------------------------------------------------------


class RvaDryParams(RuntimeParams, total=False):
    run: Required[str]
    to: Annotated[NotRequired[str], Param(default="api")]
    complete: Annotated[NotRequired[str], Param(default="no")]


class RvaDry(AbstractPipeline[RvaDryParams]):
    name = "e2e_rva_dry"

    def define_jobs(self, runtime_params: RvaDryParams) -> Any:
        run = runtime_params["run"]
        second: Dict[str, Any] = {"id": 2, "run": run}
        if runtime_params.get("complete") == "yes":
            second["tenant"] = "b"
        yield job([{"id": 1, "run": run, "tenant": "a"}, second])

    def define_transformations(self, records: List[Any], runtime_params: RvaDryParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RvaDryParams) -> Any:
        if runtime_params.get("to") == "kafka_key":
            return kafka_destination(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, topic=DRY_TOPIC, key="{tenant}"
            )
        return each_record(
            api_destination(
                url=gap_url(runtime_params["run"], "{tenant}"),
                retry_config=NO_RETRY,
            )
        )
