"""Pipeline modules the CLI tests write into a scaffolded project.

Each records what its hooks saw in ``seen.jsonl`` in the project directory (the
CLI's working directory), so a test can read it back: ``--json`` reports counts,
not records.
"""

#: A transformation that appends ``{"step": ..., "params": ..., "records": ...}`` per call.
RECORDER = """
import json
from typing import Any, Dict

from reflowfy import Records, transformation


@transformation
def record_seen(records: Records, runtime_params: Dict[str, Any]) -> Records:
    with open("seen.jsonl", "a") as out:
        out.write(json.dumps({"params": dict(runtime_params), "records": records}, default=str) + "\\n")
    return records
"""

#: A plain pipeline: three records, the recorder, console out. Params typed.
PLAIN = """
from typing import Any, List, Literal

from typing_extensions import Annotated, NotRequired

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, mock_source
from reflowfy.core.runtime_params import Param
from transformations.record_seen import record_seen


class PlainParams(RuntimeParams, total=False):
    count: Annotated[NotRequired[int], Param(default=3)]
    ratio: NotRequired[float]
    loud: NotRequired[bool]
    mode: Annotated[NotRequired[Literal["a", "b"]], Param(default="a")]
    tags: NotRequired[List[str]]
    items: NotRequired[List[Any]]


class Plain(AbstractPipeline[PlainParams]):
    name = "plain"

    def define_source(self, runtime_params: PlainParams) -> Any:
        return mock_source([{"id": i} for i in range(runtime_params.get("count", 3))])

    def define_transformations(self, records: List[Any], runtime_params: PlainParams) -> Any:
        return [record_seen]

    def define_destination(self, records: List[Any], runtime_params: PlainParams) -> Any:
        return console_destination()
"""

#: A pipeline with one required parameter.
REQUIRED = """
from typing import Any, List

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, mock_source
from transformations.record_seen import record_seen


class NeedsDay(RuntimeParams):
    day: str


class Required(AbstractPipeline[NeedsDay]):
    name = "needs_day"

    def define_source(self, runtime_params: NeedsDay) -> Any:
        return mock_source([{"day": runtime_params["day"]}])

    def define_transformations(self, records: List[Any], runtime_params: NeedsDay) -> Any:
        return [record_seen]

    def define_destination(self, records: List[Any], runtime_params: NeedsDay) -> Any:
        return console_destination()
"""

#: A PushPipeline, 2 records per job, default mode (the pushed records are the data).
PUSH = """
from typing import Any, List

from reflowfy import PushPipeline, RuntimeParams, console_destination
from transformations.record_seen import record_seen


class Pushed(PushPipeline[RuntimeParams]):
    name = "pushed"
    records_per_job = 2

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [record_seen]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
"""

#: A PushPipeline whose pushed records are keys: define_source turns them into records.
PUSH_KEYS = """
from typing import Any, List

from reflowfy import PushPipeline, RuntimeParams, console_destination, mock_source
from transformations.record_seen import record_seen


class PushedKeys(PushPipeline[RuntimeParams]):
    name = "pushed_keys"
    records_per_job = 2

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        keys = runtime_params.get("pushed_records") or []
        return mock_source([{"key": k, "looked_up": True} for k in keys])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [record_seen]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
"""

#: A PushPipeline that plans its own jobs: one job per record, tagged.
PUSH_PLANNED = """
from typing import Any, Iterable, List

from reflowfy import PushPipeline, RuntimeParams, console_destination, job
from transformations.record_seen import record_seen


class PushPlanned(PushPipeline[RuntimeParams]):
    name = "push_planned"

    def define_jobs(self, runtime_params: RuntimeParams) -> Iterable[Any]:
        for i, record in enumerate(runtime_params.get("records") or []):
            yield job([record], slice=i)

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [record_seen]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
"""

#: One pipeline per outcome, chosen by its `outcome` param. Its destination writes what
#: it was sent to sent.jsonl, so a test can tell "sent" from "not sent".
OUTCOMES = """
import json
from typing import Any, Dict, List, Optional

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Records,
    RetryConfig,
    RuntimeParams,
    SkipJob,
    SkipRecord,
    mock_source,
    transformation,
)
from reflowfy.core.runtime_params import Param


class FileDestination(BaseDestination):
    def __init__(self, healthy: bool = True, fails: bool = False) -> None:
        super().__init__({"healthy": healthy, "fails": fails}, RetryConfig(max_attempts=1))
        self.healthy = healthy
        self.fails = fails

    async def health_check(self) -> bool:
        return self.healthy

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        if self.fails:
            raise RuntimeError("the endpoint said no")
        with open("sent.jsonl", "a") as out:
            out.write(json.dumps(records) + "\\n")


@transformation(per_record=True)
def odd_only(record: Any, runtime_params: Dict[str, Any]) -> Any:
    if runtime_params.get("outcome") == "skip_record" and record["data"]["id"] % 2 == 0:
        raise SkipRecord("even id")
    return record


@transformation
def maybe_fail(records: Records, runtime_params: Dict[str, Any]) -> Records:
    outcome = runtime_params.get("outcome")
    if outcome == "skip_job":
        raise SkipJob("nothing to do today")
    if outcome == "fail_step":
        records[1]["data"]["boom"]  # KeyError on the second record
    return records


class OutcomeParams(RuntimeParams, total=False):
    outcome: Annotated[NotRequired[str], Param(default="ok")]
    rows: Annotated[NotRequired[int], Param(default=6)]


class Outcomes(AbstractPipeline[OutcomeParams]):
    name = "outcomes"

    def define_source(self, runtime_params: OutcomeParams) -> Any:
        return mock_source([{"id": i} for i in range(runtime_params.get("rows", 6))])

    def define_transformations(self, records: List[Any], runtime_params: OutcomeParams) -> Any:
        return [odd_only, maybe_fail]

    def should_apply_transformation(
        self, transformation: Any, runtime_params: OutcomeParams, records: List[Any]
    ) -> bool:
        return not (runtime_params.get("outcome") == "decline" and transformation.name == "maybe_fail")

    def define_destination(self, records: List[Any], runtime_params: OutcomeParams) -> Any:
        outcome = runtime_params.get("outcome")
        return FileDestination(healthy=outcome != "unhealthy", fails=outcome == "send_fails")
"""
