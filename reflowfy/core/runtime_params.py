"""Typed `runtime_params` for pipeline authors.

Every user-facing hook receives one flat dict merging the user's own pipeline
parameters with the framework's reserved execution-context keys. This module
gives that dict a name, so an IDE can complete its keys.

Declare your own parameters by extending :class:`RuntimeParams` and passing the
result as the pipeline's type argument::

    from typing import Literal
    from typing_extensions import Annotated, NotRequired, Required
    from reflowfy import AbstractPipeline, Param, RuntimeParams

    class MyParams(RuntimeParams, total=False):
        env: Required[Literal["dev", "prod"]]
        limit: Annotated[NotRequired[int], Param("max rows", default=100)]

    class MyPipeline(AbstractPipeline[MyParams]):
        name = "mine"

        def define_source(self, runtime_params: MyParams):
            return my_source(limit=runtime_params.get("limit", 100))

That one declaration is also the source of ``define_parameters()`` — the runtime
validation, defaults and OpenAPI schema are derived from it, so the params are
written down once instead of twice.

Passing no type argument (``class MyPipeline(AbstractPipeline)``) keeps the old
untyped behavior, which is why every existing pipeline still works.
"""

from dataclasses import dataclass
from typing import Any, Dict, List, Literal, Optional

from typing_extensions import TypedDict, TypeVar

# typing_extensions, not typing: on Python 3.10 `typing.TypedDict` computes
# __required_keys__ incorrectly for Required/NotRequired/Annotated, which the
# define_parameters derivation depends on.


class _FrameworkParams(TypedDict, total=False):
    """The keys the framework writes into every job's params (:data:`FRAMEWORK_KEYS`)."""

    execution_id: str
    batch_id: str
    pipeline_name: str
    created_at: str  # ISO 8601 string, not a datetime
    # The checkpoint batch (of CHECKPOINT_BATCH_SIZE jobs) this job was planned in,
    # 1-based, and how many there are; `reflowfy test` runs one batch (1 of 1).
    batch_number: int
    total_batches: int
    # How many automatic retries (`job_retry`) this job already used, and whether
    # this run is one of them. 0/False on a first attempt and wherever nothing
    # retries a job by itself (a re-run after a lost worker, /retry-failed).
    retry_count: int
    is_retry: bool
    # Written by the framework when a hook raises SkipJob: the reason the job
    # was dropped. Lands in the job's stats row and its worker log line.
    skip_reason: str
    # Written with it: the SkipJob's `extra`, for the job's `job_dropped` log line.
    skip_extra: Dict[str, Any]


class RuntimeParams(_FrameworkParams, total=False):
    """The keys reflowfy itself puts into ``runtime_params``.

    Every key is optional on purpose. The execution context is built per job
    (``ExecutionContext``), so ``define_source``/``define_jobs`` run
    *before* these keys exist — only ``define_transformations``,
    ``define_destination`` and transformations are guaranteed to see them.
    Read them with ``.get()`` rather than subscripting.

    User parameters live in the same flat namespace; subclass this TypedDict to
    declare yours. Keys your own code *writes* into ``runtime_params`` (source
    enrichments, values a transformation passes down the chain) need declaring
    too, otherwise a type checker will reject the assignment.
    """

    # PushPipeline only. `records` is the caller's whole pushed list, and exists
    # only while the execution is still being planned: `define_jobs` is called
    # once, before any job exists, so it is the one hook that reads it. The
    # manager strips it from each job before dispatch (a job handling 100
    # records has no use for the other million). `pushed_records` is one job's
    # share of them, as pushed: with `define_source` it travels as the job's param
    # (what it fetches with); without, the worker sets it from the job's records.
    records: List[Any]
    pushed_records: List[Any]
    # Set by the DLQ scheduler on a replayed run.
    _dlq_source: bool
    _dlq_job_ids: List[Any]


#: The built-in parameter every PushPipeline takes: the records pushed to it.
RECORDS_PARAM = "records"
#: The job's share of the pushed records, as every hook of that job sees it.
PUSHED_RECORDS = "pushed_records"

#: The keys of a job's params the framework writes itself, over any value of the same name.
#: (``records`` and ``pushed_records`` are the author's to pass, so they are not here.)
FRAMEWORK_KEYS = frozenset(_FrameworkParams.__annotations__)

# Bound so a params type must extend RuntimeParams; defaulted to Any so that a
# bare `AbstractPipeline` subclass behaves exactly as it did before this module
# existed. Defaulting to RuntimeParams instead would make every pre-existing
# hook annotated `Dict[str, Any]` a Liskov violation.
P = TypeVar("P", bound=RuntimeParams, default=Any)


@dataclass
class Param:
    """Description and default for a declared parameter.

    A TypedDict key cannot carry a default, so attach one with ``Annotated``::

        limit: Annotated[NotRequired[int], Param("max rows", default=100)]

    Both fields feed the derived :class:`~reflowfy.PipelineParameter`, and so
    the API docs and CLI prompts.

    ``internal=True`` marks a key that is *not* a caller-supplied parameter —
    an enrichment key the pipeline's own code writes into ``runtime_params``
    (from ``define_source``, or from a transformation, for something downstream
    to read). It still types the dict, but it stays out of ``define_parameters()``
    and therefore out of the API schema, validation and CLI prompts::

        step1_count: Annotated[int, Param(internal=True)]

    ``format`` says that a ``str`` is a day (``"date"``: ``2026-12-27``) or a moment
    (``"datetime"``: ``2026-12-27T15:30:00Z``, its time zone always given). Any other text is
    refused before the run starts, and the hooks get the text as it was sent::

        from_day: Required[Annotated[str, Param("First day to send", format="date")]]

    A key annotated ``date`` is a day too, and the hooks get a ``datetime.date``::

        day: Required[date]

    One annotated ``datetime`` is a moment, and the hooks get a ``datetime`` on the clock of the
    pipeline's ``timezone``, which is Israel time unless the class sets another::

        since: Required[datetime]

    On a ``str``, ``timezone`` gives the hooks a moment on that zone's clock, whatever zone it
    was sent in: ``2026-12-27T17:30:00+02:00`` with ``timezone="Asia/Jerusalem"``.
    ``text_format`` writes it another way, in ``strftime`` codes: ``2026-12-27 17:30:00`` with
    ``text_format="%Y-%m-%d %H:%M:%S"``.
    """

    description: str = ""
    default: Any = None
    internal: bool = False
    format: Optional[Literal["date", "datetime"]] = None
    timezone: Optional[str] = None
    text_format: Optional[str] = None
