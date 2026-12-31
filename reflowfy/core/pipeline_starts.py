"""``start_pipeline``: start another pipeline from inside a job.

Called from a transformation or ``define_destination``::

    start_pipeline("enrich_orders", records=[r["order"] for r in records])   # a PushPipeline
    start_pipeline("daily_export", params={"region": "eu"})                 # any other one

Nothing starts when it is called. The request is checked at once (so a mistake fails the
job where it was made) and added to the job's buffer (``core/start_buffer.py``); the worker
saves the buffer with the job's ``completed`` row, and the manager starts the child runs.
A job that fails or is dropped starts nothing, and a retried job never starts a child twice
(the child's execution id is derived from the job, see :func:`child_execution_id`).
"""

import json
import logging
import os
import uuid
from dataclasses import replace
from typing import TYPE_CHECKING, Any, Dict, Iterable, List, Mapping, Optional, cast

from reflowfy.core.exceptions import PipelineError
from reflowfy.core.moments import sent_params
from reflowfy.core.runtime_params import RECORDS_PARAM
from reflowfy.core.start_buffer import (
    ORIGIN_DEFINE_TRANSFORMATIONS,
    StartRequest,
    current_buffer,
    current_follower,
    current_origin,
    current_record,
    timed_follow,
)

if TYPE_CHECKING:
    from reflowfy.core.abstract_pipeline import AbstractPipeline

#: Records one job may hand to one child run (one target + params), by default.
DEFAULT_MAX_RECORDS = 10_000
#: How deep a chain of pipelines starting pipelines may go, by default.
DEFAULT_MAX_DEPTH = 10

logger = logging.getLogger(__name__)

_CHILD_ID_NAMESPACE = uuid.UUID("6f1c2a8e-0b7d-4c4e-9a3f-5d2b8e7c1a90")


class PipelineStartError(PipelineError, ValueError):
    """A ``start_pipeline`` / ``pipeline_destination`` request that can never run.

    A ``ValueError``, so neither step retries nor ``job_retry`` retry it: the same call
    fails the same way every time.
    """


def max_records() -> int:
    """``PIPELINE_START_MAX_RECORDS`` (default 10 000)."""
    return int(os.getenv("PIPELINE_START_MAX_RECORDS", str(DEFAULT_MAX_RECORDS)))


def max_depth() -> int:
    """``PIPELINE_START_MAX_DEPTH`` (default 10)."""
    return int(os.getenv("PIPELINE_START_MAX_DEPTH", str(DEFAULT_MAX_DEPTH)))


def _json_copy(owner: str, what: str, values: List[Any]) -> List[Any]:
    """``values`` as they are now, through JSON; fails naming the position of the first one
    that is not JSON (never the value).

    A copy, because the request is saved when the job ends: a later step that changed the
    caller's records in place changed what the child got. NaN and Infinity are refused, as
    PostgreSQL's json refuses them: they failed the write that completes the job, after its
    records were sent.
    """
    copies: List[Any] = []
    for index, value in enumerate(values):
        try:
            copies.append(json.loads(json.dumps(value, allow_nan=False)))
        except (TypeError, ValueError) as exc:
            raise PipelineStartError(
                f"{owner}: {what} {index + 1} of {len(values)} is not JSON "
                f"({type(value).__name__}: {exc}). Records travel through the database "
                "and Kafka: keep only str, finite numbers, bool, None, lists and dicts."
            ) from None
    return copies


_discovery_ran = False


def _discovered(pipeline: str) -> Any:
    """``pipeline`` after discovering the project's pipelines, once per process.

    A run that loaded only some of the project — ``reflowfy test`` on one file, a pytest
    that imported only the parent's module — has not registered the pipeline it starts.
    The services discover everything at startup, so for them this finds nothing new.
    """
    global _discovery_ran
    from reflowfy.core.registry import pipeline_registry

    if not _discovery_ran:
        _discovery_ran = True
        from reflowfy.core.pipeline_discovery import discover_and_load_pipelines

        discover_and_load_pipelines()
    return pipeline_registry.get(pipeline)


def check_target(
    pipeline: str,
    *,
    records: Optional[List[Any]],
    params: Optional[Dict[str, Any]],
    owner: Optional[str] = None,
) -> Dict[str, Any]:
    """Check that ``pipeline`` can be started this way; its params with defaults applied.

    ``records=[]`` stands for records not known yet (``pipeline_destination`` when it is
    built): only the declared params are checked then, not a ``validate_parameters`` of the
    pipeline's own, which may read the records.

    Raises:
        PipelineStartError: the pipeline is not registered, takes records and got none
            (or the reverse), or its params fail its own validation or are not
            declared by it.
    """
    from reflowfy.core.push_pipeline import PushPipeline
    from reflowfy.core.registry import pipeline_registry

    owner = owner or f"start_pipeline({pipeline!r})"
    target = pipeline_registry.get(pipeline) or _discovered(pipeline)
    if target is None:
        raise PipelineStartError(
            f"{owner}: no pipeline named {pipeline!r} is registered"
            f"{pipeline_registry.describe_missing(pipeline)}"
        )
    pushes = isinstance(target, PushPipeline)
    if pushes and records is None:
        raise PipelineStartError(
            f"{owner}: {pipeline!r} is a PushPipeline and requires records=[...]"
        )
    if not pushes and records is not None:
        raise PipelineStartError(
            f"{owner}: {pipeline!r} is not a PushPipeline, it has no records input. "
            "Pass params only."
        )
    try:
        given = sent_params(params or {})
    except ValueError as wrong:
        raise PipelineStartError(f"{owner}: {wrong}") from None
    if RECORDS_PARAM in given and pushes:
        raise PipelineStartError(f"{owner}: pass the records as records=, not in params")
    given = dict(zip(given, _json_copy(owner, "param", list(given.values()))))
    # /run only warns, as a request from outside; here it is code, and the child would
    # run on the default with nothing said (`params={"regoin": "eu"}`).
    undeclared = target.undeclared_params(given)
    if undeclared:
        raise PipelineStartError(f"{owner}: invalid params for {pipeline!r}: {undeclared}")
    applied: Dict[str, Any] = dict(target.apply_defaults(dict(given)))
    # Validated as /run validates them, on the records as the child gets them (a copy, so a
    # check that changes one does not change the job's): the target's own
    # validate_parameters got a placeholder ([None]), so one that checks the records
    # refused every start.
    checked = cast("AbstractPipeline[Any]", target)
    if pushes and not records:
        errors = cast(PushPipeline[Any], checked).validate_params_alone(applied)
    else:
        if pushes:
            applied[RECORDS_PARAM] = _json_copy(owner, "record", cast(List[Any], records))
        errors = checked.validate_parameters(applied)
    if errors:
        raise PipelineStartError(f"{owner}: invalid params for {pipeline!r}: {'; '.join(errors)}")
    return given


def check_rate_limit(owner: str, rate_limit: Optional[float]) -> None:
    """``PipelineStartError`` for a rate ``/run`` refuses (it must be ``>= 0``).

    A negative one was stored on the start row and then dropped: the child ran unlimited.
    """
    if rate_limit is not None and not rate_limit >= 0:
        raise PipelineStartError(
            f"{owner}: rate_limit must be >= 0 (jobs per minute), as /run "
            f"requires; got {rate_limit!r}"
        )


def request_start(request: StartRequest, owner: str) -> None:
    """Add ``request`` to the running job's buffer, after the per-job checks."""
    buffer = current_buffer()
    if buffer is None:
        raise PipelineStartError(
            f"{owner}: can only be called while a job runs (in a transformation or "
            "define_destination)"
        )
    if request.origin == ORIGIN_DEFINE_TRANSFORMATIONS:
        raise PipelineStartError(
            f"{owner}: called from define_transformations, which runs again before every "
            "step and would ask each time; call it in a transformation or in "
            "define_destination"
        )
    limit = max_depth()
    if buffer.depth + 1 > limit:
        raise PipelineStartError(
            f"{owner}: this execution is already {buffer.depth} pipelines deep; starting "
            f"another would pass PIPELINE_START_MAX_DEPTH ({limit}). A pipeline that "
            "starts itself (A -> B -> A) never ends."
        )
    if request.records is not None:
        if not request.records:
            raise PipelineStartError(f"{owner}: records is empty; nothing to start")
        records = _json_copy(owner, "record", request.records)
        request = replace(request, records=records)
        cap = max_records()
        total = buffer.records_for(request.group_key()) + len(records)
        if total > cap:
            raise PipelineStartError(
                f"{owner}: this job would hand {total} records to one run, over "
                f"PIPELINE_START_MAX_RECORDS ({cap}). Records travel inline through the "
                "database and Kafka; for more, write them to a topic and read it with a "
                "source."
            )
    buffer.add(request)
    # Per call, so debug: the job's summary (pipelines_started) is the info line. Names
    # and counts only, never the records or params (they can hold record values).
    logger.debug(
        "Start of %s requested (%d records)",
        request.pipeline,
        request.record_count,
        extra={
            "event": "pipeline_start_requested",
            "target_pipeline": request.pipeline,
            "records_count": request.record_count,
            "start_origin": request.origin,
        },
    )
    # `reflowfy test` runs the child here, at the call (see start_buffer.follow_starts).
    follower = current_follower()
    if follower is not None:
        buffer.root().followed.append(request)
        with timed_follow(buffer.depth):
            follower(request, buffer.depth + 1)


def start_pipeline(
    pipeline: str,
    *,
    records: Optional[List[Any]] = None,
    params: Optional[Dict[str, Any]] = None,
    rate_limit: Optional[float] = None,
) -> None:
    """Start ``pipeline`` once this job succeeds.

    Args:
        pipeline: The target pipeline's name.
        records: For a :class:`~reflowfy.PushPipeline`, the records to push (any JSON
            values); calls with the same ``params`` in one job become one run, records
            concatenated. Not allowed for any other pipeline.
        params: The target's own params. The parent's params are not passed on.
        rate_limit: The child run's rate limit (jobs/min), as ``/run``'s override.

    Raises:
        PipelineStartError: the request can never run (see :func:`check_target`), is
            made outside a job, has a negative ``rate_limit``, passes
            ``PIPELINE_START_MAX_RECORDS`` or
            ``PIPELINE_START_MAX_DEPTH``, or holds a value that is not JSON.
    """
    owner = f"start_pipeline({pipeline!r})"
    pushed = _as_record_list(records, owner)
    check_rate_limit(owner, rate_limit)
    given = check_target(pipeline, records=pushed, params=params, owner=owner)
    request_start(
        StartRequest(
            pipeline=pipeline,
            records=pushed,
            params=given,
            rate_limit=rate_limit,
            origin=current_origin(),
            record=current_record(),
        ),
        owner,
    )


def _as_record_list(records: object, owner: str) -> Optional[List[Any]]:
    """``records`` as a list; a dict or a string is refused, not split.

    ``list()`` of a dict is its keys and of a string its characters: a child run of
    ``records={"a": 1}`` used to get the record ``"a"``.
    """
    if records is None:
        return None
    if isinstance(records, (str, bytes, Mapping)) or not isinstance(records, Iterable):
        hint = (
            " (wrap one record in a list: records=[record])" if isinstance(records, Mapping) else ""
        )
        raise PipelineStartError(
            f"{owner}: records must be a list of records, got {type(cast(object, records)).__name__}{hint}"
        )
    return list(cast(Iterable[Any], records))


def child_execution_id(parent_job_id: str, request: StartRequest) -> str:
    """The child run's execution id: the same request from the same job, the same id.

    A job that runs again (``job_retry``, a lost worker) and asks again writes the same
    id, which the ``pipeline_starts`` primary key turns into a no-op.
    """
    return str(uuid.uuid5(_CHILD_ID_NAMESPACE, f"{parent_job_id}\0{request.group_key()}"))
