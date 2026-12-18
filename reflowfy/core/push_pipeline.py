"""A pipeline whose records are pushed to it.

An :class:`~reflowfy.core.abstract_pipeline.AbstractPipeline` *pulls* its records from
the source it defines. A :class:`PushPipeline` has them *pushed* in: the caller sends a
list of JSON objects — ``{"records": [...]}`` in the ``/run`` body, or another pipeline
through ``start_pipeline`` / ``pipeline_destination`` — and the pipeline splits it into
jobs of ``records_per_job``.

Example (the pushed records are the data — the default):
    >>> class EnrichOrders(PushPipeline[RuntimeParams]):
    ...     name = "enrich_orders"
    ...     records_per_job = 100
    ...
    ...     def define_transformations(self, records, params):
    ...         return [add_tax]
    ...
    ...     def define_destination(self, records, params):
    ...         return kafka_destination(topic="orders")

Each job's records go straight to the transformations; nothing is fetched. Its hooks
also find them, as pushed, in ``params["pushed_records"]`` (the worker sets it from the
job's records: a transformation that changes the records does not change it).

Example (the pushed records are keys to fetch with) — implement ``define_source``; the
job's share of the records is ``params["pushed_records"]``:
    >>> class UserSync(PushPipeline[RuntimeParams]):
    ...     name = "user_sync"
    ...     records_per_job = 1
    ...
    ...     def define_source(self, params):
    ...         return id_based_api_source(
    ...             base_url="https://api.example.com",
    ...             endpoint_template="/users/{id}",
    ...             ids=params["pushed_records"],
    ...         )

Example (one pushed record fans out into many jobs) — override ``define_jobs`` to own the
splitting. It reads the whole list from ``params["records"]``; wrap each job in
``job(...)`` to tag it with the params it should run with:
    >>> class ChildSync(PushPipeline[RuntimeParams]):
    ...     name = "child_sync"
    ...
    ...     def define_jobs(self, params):
    ...         for parent in params.get("records", []):
    ...             for child_id in fetch_child_ids(parent["id"]):
    ...                 yield job([{"parent": parent, "child_id": child_id}], parent=parent)

``records`` is the caller's whole list, and ``define_jobs`` is the only hook that reads
it: no job receives it (``execution_only_params``), since a job handling 100 records has
no use for the other million. Downstream, a job's share of the pushed records is
``params["pushed_records"]`` in either mode; in default mode they are also its
``records`` argument.
"""

import logging
from typing import TYPE_CHECKING, Any, Dict, Iterator, List, Optional, cast

from reflowfy.core.async_utils import call_hook_sync
from reflowfy.core.abstract_pipeline import AbstractPipeline, PipelineParameter
from reflowfy.core.runtime_params import P

if TYPE_CHECKING:
    from reflowfy.sources.base import BaseSource
from reflowfy.core.planning import PlannedJob, chunk

logger = logging.getLogger(__name__)

#: The built-in parameter every PushPipeline takes: the records pushed to it.
RECORDS_PARAM = "records"
#: The job's share of the pushed records, as every hook of that job sees it.
PUSHED_RECORDS = "pushed_records"

_RECORDS_PARAMETER = PipelineParameter(
    name=RECORDS_PARAM,
    description="The records to process: a list of JSON objects, split into jobs.",
    required=True,
    param_type=list,
)


class PushPipeline(AbstractPipeline[P]):
    """
    Pipeline that processes the records pushed to it.

    Subclasses MUST:
    - Set the ``name`` class attribute
    - Implement ``define_transformations(records, runtime_params)`` (``[]`` for none)
    - Implement ``define_destination(records, runtime_params)``

    Subclasses MAY:
    - Implement ``define_source(runtime_params)`` to treat the pushed records as keys:
      it is called once per job with the job's share in ``runtime_params["pushed_records"]``
      and returns a source (or a list of records). Without it, the pushed records are the
      job's records.
    - Override ``define_jobs()`` to own the splitting entirely (see the module docstring)
    - Override ``define_parameters()`` to add parameters beyond the built-in ``records``

    Attributes:
        records_per_job: How many pushed records one job handles (default 100).
    """

    records_per_job: int = 100
    execution_only_params = (RECORDS_PARAM,)

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        size: object = cls.__dict__.get("records_per_job", 1)
        # A bool is an int; 0 or less used to fail every run at planning ("range() arg 3
        # must not be zero") instead of at the class.
        if isinstance(size, bool) or not isinstance(size, int) or size < 1:
            raise TypeError(
                f"{cls.__name__}.records_per_job must be a whole number of 1 or more, "
                f"got {size!r}"
            )

    # =========================================================================
    # Hooks
    # =========================================================================

    def define_source(self, runtime_params: P) -> "BaseSource | List[Any]":
        """
        Optional: the source one job fetches from, given its share of the pushed records.

        Called once per job with ``runtime_params["pushed_records"]`` set. Return a
        ``BaseSource`` (fetched normally) or a list of records (used verbatim).

        Not implemented (the default), the pushed records are the job's records.
        """
        params = cast(Dict[str, Any], runtime_params)
        return list(params.get(PUSHED_RECORDS) or [])

    def fetches_by_key(self) -> bool:
        """True if this pipeline implements ``define_source`` (pushed records are keys)."""
        return type(self).define_source is not PushPipeline.define_source

    def plans_pushed_records(self) -> bool:
        """True if the built-in ``define_jobs`` plans the jobs (one per batch of records).

        False for a ``define_jobs`` override: its jobs' records are what it built.
        """
        return type(self).define_jobs is PushPipeline.define_jobs

    def define_jobs(self, runtime_params: P) -> Iterator[Any]:
        """
        Plan one job per ``records_per_job`` pushed records.

        Override this to own the splitting yourself: the ``records`` parameter is still
        validated, and the whole list is ``runtime_params["records"]``.
        """
        # Cast the dict, not the result: pyright resolves `records` off the TypedDict
        # while mypy can't see through the `P` bound; casting the mapping satisfies both.
        params = cast(Dict[str, Any], runtime_params)
        for batch in chunk(params.get(RECORDS_PARAM) or [], self.records_per_job):
            yield self.plan_batch(params, batch)

    # =========================================================================
    # Parameters: the built-in `records`
    # =========================================================================

    def get_all_parameters(self) -> List[PipelineParameter]:
        """The built-in ``records`` parameter, then the pipeline's own."""
        user_params = self.define_parameters()
        if RECORDS_PARAM in {p.name for p in user_params}:
            raise ValueError(
                f"Pipeline '{self.name}': Do not define '{RECORDS_PARAM}' in "
                "define_parameters(). It is built into PushPipeline."
            )
        return [_RECORDS_PARAMETER] + user_params

    def validate_parameters(self, runtime_params: P) -> List[str]:
        """The shared parameter rules, plus: ``records`` is a non-empty list."""
        errors = super().validate_parameters(runtime_params)
        records: Any = runtime_params.get(RECORDS_PARAM)
        if records is not None:
            if not isinstance(records, list):
                errors.append(f"Parameter '{RECORDS_PARAM}' must be a list")
            elif len(cast(List[Any], records)) == 0:
                errors.append(f"Parameter '{RECORDS_PARAM}' must not be empty")
        return errors

    # =========================================================================
    # Metadata
    # =========================================================================

    def get_transformation_names(self) -> List[str]:
        """The transformation names, resolved against an empty job (metadata only)."""
        try:
            return [
                t.name
                for t in call_hook_sync(
                    self.define_transformations,
                    [],
                    cast(P, {PUSHED_RECORDS: []}),
                )
            ]
        except Exception as exc:
            # Metadata only: a hook that needs real records cannot be listed this way.
            logger.debug(
                "%s: transformation names not listable without records (%s)",
                self.name,
                type(exc).__name__,
            )
            return []

    def describe_source(self) -> Optional[Dict[str, Any]]:
        """The pushed records, unless ``define_source`` reads them as keys (then the
        source it builds, as for any pipeline)."""
        if not self.fetches_by_key():
            return {"type": "pushed records", "config": {"records_per_job": self.records_per_job}}
        return super().describe_source()

    def to_dict(self) -> Dict[str, Any]:
        """Serialize pipeline metadata for API responses."""
        return {**super().to_dict(), "type": "push", "records_per_job": self.records_per_job}

    # =========================================================================
    # Planning one job
    # =========================================================================

    def resolve_source(self, batch_params: Dict[str, Any]) -> Any:
        """
        Call ``define_source`` for one job and check what it returned.

        Raises:
            TypeError: ``define_source`` returned neither a source nor a list.
        """
        # Any, not the declared return type: the checks below are for the
        # unannotated pipelines the type system can't speak for.
        returned: Any = self.define_source(cast(P, batch_params))
        if isinstance(returned, list) or callable(getattr(returned, "fetch", None)):
            return cast(Any, returned)
        raise TypeError(
            f"Pipeline '{self.name}': define_source must return a BaseSource or a "
            f"list of records, got {type(returned).__name__}"
        )

    def plan_batch(self, runtime_params: Dict[str, Any], batch: List[Any]) -> PlannedJob:
        """The job for one batch of pushed records.

        Default mode: the batch is the job's records, carried verbatim; the job gets no
        params of its own (the records travel once, as the job's data).

        ``define_source`` mode: ``define_source`` gets a copy of the params with
        ``pushed_records`` set, so keys it adds stay with this job; the job carries that
        copy, minus the whole ``records`` list (``execution_only_params``).
        """
        if not self.fetches_by_key():
            return PlannedJob(list(batch))
        batch_params = dict(runtime_params)
        batch_params[PUSHED_RECORDS] = list(batch)
        source = self.resolve_source(batch_params)
        return PlannedJob(
            source, {k: v for k, v in batch_params.items() if k not in self.execution_only_params}
        )

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}(name='{self.name}', type='push')"
