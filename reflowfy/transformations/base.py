"""Base transformation class with automatic registration."""

import inspect
import logging
from abc import ABCMeta, abstractmethod
from typing import (
    Any,
    Callable,
    ClassVar,
    Dict,
    List,
    NamedTuple,
    Optional,
    Sequence,
    Tuple,
    Type,
    Union,
    cast,
    get_origin,
)

from reflowfy.core.async_utils import call_user_code, run_coroutine_sync
from reflowfy.core.authoring_checks import HookResultError, refuse_none, refuse_unusable
from reflowfy.core.query_loader import QueryLoaderMixin
from reflowfy.core.record_steps import (
    Failed,
    Skipped,
    StepOnError,
    await_within,
    call_each_record,
    check_on_error,
    count_skip_reason,
    default_record_concurrency,
)
from reflowfy.core.retry import RetryConfig, input_per_attempt, retry_async, retry_sync
from reflowfy.core.start_buffer import take_tracked_records
from reflowfy.observability.logging import get_logger
from reflowfy.transformations.registry import transformation_registry

logger = get_logger("transformations")


class TransformationMeta(ABCMeta):
    """
    Metaclass for automatic transformation registration.

    When a class inherits from BaseTransformation and defines a 'name' attribute,
    it is automatically registered in the transformation registry.

    Inherits from ABCMeta to be compatible with ABC.
    """

    def __new__(mcs, name: str, bases: Tuple[type, ...], namespace: Dict[str, Any]) -> type:
        cls = super().__new__(mcs, name, bases, namespace)
        retry = namespace.get("retry")
        if retry is not None and not isinstance(retry, RetryConfig):
            raise TypeError(
                f"{name}.retry must be a RetryConfig or None, got {type(retry).__name__}"
            )
        output = namespace.get("output_type")
        if get_origin(output) in (list, tuple) or output in (list, tuple):
            # Checked per record, so List[X] made every correct output fail with
            # "does not match list[X]: list_type".
            raise TypeError(
                f"{name}.output_type is the type of ONE record the step returns, not a "
                f"list of them: write output_type = X, not {output!r}"
            )

        if namespace.get("name"):
            transformation_registry.register(cast("Type[BaseTransformation]", cls))

        return cls


class BaseTransformation(QueryLoaderMixin, metaclass=TransformationMeta):
    """
    Base class for all transformations.

    Users create custom transformations by inheriting from this class:

    Example:
        >>> class XmlToJson(BaseTransformation):
        ...     name = "xml_to_json"
        ...
        ...     def apply(self, records, runtime_params):
        ...         return [self.parse_xml(r) for r in records]
        ...
        ...     def parse_xml(self, record):
        ...         # Custom XML parsing logic
        ...         return {"parsed": record}

    The transformation is automatically registered and can be used in pipelines.
    """

    name: str = ""

    # The record type apply() returns (a record, not a list: e.g. TaxedOrder), checked
    # when the pipeline sets validate_steps. None = unchecked. A @transformation
    # function's return annotation is read instead.
    output_type: Any = None

    # How a failed call is retried inside the job (a RetryConfig); None = not retried.
    # A batch step re-runs on the whole batch; a per-record step retries only the
    # record whose call failed, before on_error applies. @transformation(retry=...).
    retry: ClassVar[Optional[RetryConfig]] = None

    decorated_function: ClassVar[Optional[Callable[..., Any]]] = None
    """The function ``@transformation`` built the class (or one it extends) from."""

    @abstractmethod
    def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        """
        Apply transformation to a batch of records.

        Args:
            records: List of records to transform
            runtime_params: Flat dict of all pipeline params — both the user-supplied runtime
                parameters (e.g. env, multiplier) and execution-context keys (execution_id,
                batch_id, pipeline_name, created_at, batch_number, total_batches, retry_count,
                is_retry, and pushed_records — the job's share — on a PushPipeline).
                This is the same dict that define_source / define_destination receive.
                Mutations are visible to subsequent transformations and the destination.

        Returns:
            Transformed list of records

        Raises:
            TransformationError: If transformation fails
        """
        pass

    def validate_input(self, records: List[Any]) -> None:
        """
        Optional: Validate input records before transformation.

        Args:
            records: Records to validate

        Raises:
            ValueError: If validation fails
        """
        pass

    def validate_output(self, records: List[Any]) -> None:
        """
        Optional: Validate output records after transformation.

        Args:
            records: Records to validate

        Raises:
            ValueError: If validation fails
        """
        pass

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}(name='{self.name}')"


Transformations = Sequence[Union[BaseTransformation, Type[BaseTransformation]]]
"""What ``define_transformations`` returns.

A step is an instance (``multiply(factor=2)``) or, when it takes no options, the
decorated class itself (``add_tax``): :func:`as_transformations` builds it.
"""


def as_transformation(step: Any) -> Any:
    """A step as ``define_transformations`` returned it, built if it is a class.

    ``[add_tax, multiply(factor=2)]``: the bare ``add_tax`` is a decorated class that
    takes no options, so it is built here. One with required options raises the
    ``TypeError`` naming them, inside ``define_transformations``'s resolution.
    """
    if isinstance(step, type) and issubclass(step, BaseTransformation):
        built: BaseTransformation = step()
        return built
    given = cast(Any, step)  # not a step class: `Any` again for the type checker
    if inspect.isroutine(given):
        # It has no `apply`: the job failed on `<unknown>` with an AttributeError.
        name = getattr(given, "__name__", repr(given))
        raise HookResultError(
            f"define_transformations returned the plain function {name}; a step is a "
            "function decorated with @transformation (or @transformation(per_record=True))",
            given,
        )
    return given


def as_transformations(steps: Any, hook: Any = None) -> List[Any]:
    """Every step of a ``define_transformations`` result, classes built (:func:`as_transformation`).

    ``hook`` is the pipeline's method, named in the error when it returned None.
    """
    steps = refuse_none(hook, steps, " return [] for no steps")
    refuse_unusable(
        hook, steps, hasattr(steps, "__iter__"), "a list of steps: put a single one in a list"
    )
    built = [as_transformation(step) for step in steps]
    for step in built:
        refuse_unusable(
            hook,
            step,
            callable(getattr(step, "apply", None)),
            "steps: functions decorated with @transformation, or BaseTransformation objects",
        )
    return built


class AsyncTransformation(BaseTransformation):
    """A transformation whose work is a coroutine: implement :meth:`apply_async`.

    The worker awaits it on its own event loop, so it can call HTTP APIs or
    databases without blocking (``@transformation`` on an ``async def`` builds one
    of these). Steps still run one after another; for many awaits per job, one
    per record, use :class:`RecordTransformation` / ``@transformation(per_record=True)``.

    Example:
        >>> class Geocode(AsyncTransformation):
        ...     name = "geocode"
        ...
        ...     def __init__(self, provider: str):
        ...         self.provider = provider
        ...
        ...     async def apply_async(self, records, runtime_params):
        ...         async with httpx.AsyncClient() as client:
        ...             ...

    Open clients inside ``apply_async`` rather than at module level: ``reflowfy
    test`` and local mode run each job on a new event loop.
    """

    @abstractmethod
    async def apply_async(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        """Transform a batch of records; same contract as :meth:`BaseTransformation.apply`."""

    def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        """Synchronous entry point for callers that are not async; runs ``apply_async``."""
        return run_coroutine_sync(self.apply_async(records, runtime_params))


class RecordFailure(Exception):
    """One record of a :class:`RecordTransformation` failed.

    Carries the record's position so the runner can report exactly which record
    broke the step, instead of guessing from the exception. ``index`` counts from 0; the
    message counts from 1, as every other message about a record does.
    """

    def __init__(self, index: int, record: Any, error: Exception):
        self.index = index
        self.record = record
        self.error = error
        super().__init__(self.describe(None))

    def describe(self, key: Optional[str]) -> str:
        """Which record failed and why; ``key`` is what the pipeline calls it by."""
        named = f" ({key})" if key is not None else ""
        return f"record {self.index + 1}{named}: {type(self.error).__name__}: {self.error}"


def check_record_concurrency(owner: str, concurrency: object) -> int:
    """Raise ``ValueError`` unless ``concurrency`` is an integer >= 1.

    Takes ``object``: a subclass's class attribute is never seen by the decorator's
    check, and 0 started no worker, so every record was dropped and the job completed.
    """
    if isinstance(concurrency, bool) or not isinstance(concurrency, int) or concurrency < 1:
        raise ValueError(f"{owner}: concurrency must be an integer >= 1, got {concurrency!r}")
    return concurrency


class RecordContractError(TypeError):
    """A per-record step returned something that is not a record, a list of records or ``None``."""


RECORD_CONTRACT = "a per-record step returns a record, a list of records, or None"


def check_record_result(result: Any) -> None:
    """A per-record step returns one record (a ``dict``), a ``list`` of records, or ``None``.

    Raise :class:`RecordContractError` otherwise — including a list holding anything
    but records. The error is a contract violation, not a failure of the record's
    call, so ``on_error="skip"`` does not apply to it.
    """
    if result is None or isinstance(result, dict):
        return
    if isinstance(result, list):
        for position, item in enumerate(cast(List[Any], result)):
            if not isinstance(item, dict):
                raise RecordContractError(
                    f"returned list with {type(item).__name__} at position {position}; "
                    f"{RECORD_CONTRACT}"
                )
        return
    raise RecordContractError(f"returned {type(result).__name__}; {RECORD_CONTRACT}")


class RecordResults(NamedTuple):
    """What a per-record step produced: the kept records, and why the others went."""

    records: List[Any]
    skip_reasons: Dict[str, int]
    """``SkipRecord`` reason -> records skipped for it (bounded, see ``MAX_SKIP_REASONS``)."""
    sources: Sequence[int] = ()
    """The position in the step's input each of ``records`` came from."""
    failures: Sequence[RecordFailure] = ()
    """The records whose call raised, with ``on_error = "keep"``."""


class RecordTransformation(AsyncTransformation):
    """Awaits :meth:`apply_record` once per record, ``concurrency`` records at a time.

    Output keeps input order; a record for which ``apply_record`` returns ``None``
    (or an empty list) is dropped, and one for which it returns a list of records is
    replaced by those records, in place (one record in, many out). The first record that raises stops the step: the records still in
    flight are cancelled and the job fails naming that record's index.
    ``SkipRecord`` drops that record and records why; ``SkipJob`` from any record
    drops the whole job. ``timeout`` (seconds) bounds
    each record's call. With ``on_error = "skip"`` a record whose call raised (a
    timeout included) is dropped instead of failing the job, the exception's type
    name as the skip reason.

    ``apply_record`` returns one record (a ``dict``: a ``Record`` or ``TypedRecord``),
    a ``list`` of records, or ``None``. Anything else — a tuple, a string, a list
    holding a non-record — fails the job whatever ``on_error`` says: it is a bug in
    the step, not a bad record.

    The concurrent calls share one ``runtime_params``: read it, don't write it.
    Usually built with ``@transformation(per_record=True)``; subclass it to share one client
    across the records of a step, opened in :meth:`setup` and closed in
    :meth:`teardown` (creating an ``httpx.AsyncClient`` costs tens of milliseconds,
    so one per record is slow)::

        class EnrichUser(RecordTransformation):
            name = "enrich_user"
            concurrency = 32

            async def setup(self, runtime_params):
                self.client = httpx.AsyncClient(base_url="http://users")

            async def teardown(self):
                await self.client.aclose()

            async def apply_record(self, record, runtime_params):
                resp = await self.client.get(f"/users/{record['user_id']}")
                return {**record, "user": resp.json()}
    """

    concurrency: Optional[int] = None
    """Records in flight at once; ``None`` means ``TRANSFORM_CONCURRENCY`` (16)."""
    timeout: Optional[float] = None
    """Seconds allowed per record; ``None`` means no limit."""
    on_error: ClassVar[StepOnError] = "fail"
    """``"fail"`` (default): a record whose call raised fails the job. ``"skip"``: it is
    dropped, ``type(exc).__name__`` as the reason (never the message: it can carry
    record values, and reasons are counted). ``"keep"``: the other records are sent, and it
    is kept to be run again on its own (``execution.kept_records``). ``SkipRecord`` and ``SkipJob`` keep their
    meaning either way."""

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        check_on_error(f"{cls.__name__}.on_error", cls.on_error, can_keep=True)
        if isinstance(cls.concurrency, (int, float)):
            check_record_concurrency(f"{cls.__name__}.concurrency", cls.concurrency)

    @abstractmethod
    async def apply_record(self, record: Any, runtime_params: Dict[str, Any]) -> Any:
        """Transform one record; return the new record, a list of records (one in,
        many out; ``[]`` drops it), or ``None`` to drop it."""

    async def setup(self, runtime_params: Dict[str, Any]) -> None:
        """Called once before the step's records run: open shared clients here."""

    async def teardown(self) -> None:
        """Called once after the step's records, whether they succeeded or not."""

    def effective_concurrency(self) -> int:
        """The cap this step runs with."""
        if self.concurrency is None:
            return default_record_concurrency()
        return check_record_concurrency(f"{type(self).__name__}.concurrency", self.concurrency)

    def reported_concurrency(self) -> Optional[int]:
        """Records in flight at once, as the step's report says it; None: one at a time."""
        return self.effective_concurrency()

    def _apply_with_retries(self, record: Any, runtime_params: Dict[str, Any]) -> Any:
        """One record's call, retried: awaited, but in a :class:`SyncRecordTransformation`."""
        given = input_per_attempt(record, self.retry)
        # Each attempt gets the full timeout. Debug: a line per record is volume;
        # the job's step_retries counts them.
        return retry_async(
            lambda: await_within(self.timeout, self.apply_record, given(), runtime_params),
            self.retry,
            step=self.name,
            log_level=logging.DEBUG,
        )

    async def apply_async(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        results = await self.apply_records(records, runtime_params)
        if results.failures:  # nobody here keeps them
            raise results.failures[0]
        return results.records

    async def apply_records(
        self, records: List[Any], runtime_params: Dict[str, Any]
    ) -> RecordResults:
        """Run the step and also report the records it skipped (the runner uses this)."""
        if not records:
            return RecordResults([], {})
        origins = take_tracked_records()
        await self.setup(runtime_params)
        try:
            results = await self._apply_all(records, runtime_params, origins)
        finally:
            await self.teardown()
        kept: List[Any] = []
        sources: List[int] = []
        skip_reasons: Dict[str, int] = {}
        failures: List[RecordFailure] = []
        for index, result in enumerate(results):
            if isinstance(result, Skipped):
                count_skip_reason(skip_reasons, result.reason)
            elif isinstance(result, Failed):
                failures.append(RecordFailure(index, records[index], result.error))
            elif isinstance(result, list):
                kept.extend(cast(List[Any], result))
            elif result is not None:
                kept.append(result)
            sources.extend([index] * (len(kept) - len(sources)))
        return RecordResults(kept, skip_reasons, sources, failures)

    async def _apply_all(
        self,
        records: List[Any],
        runtime_params: Dict[str, Any],
        origins: Optional[Sequence[int]],
    ) -> List[Any]:
        def accept(index: int, result: Any) -> Any:
            # A wrong type is the step's bug, never skipped, whatever ``on_error`` says.
            try:
                check_record_result(result)
            except RecordContractError as exc:
                raise RecordFailure(index, records[index], exc) from None
            return result

        return await call_each_record(
            records,
            lambda record: self._apply_with_retries(record, runtime_params),
            concurrency=self.reported_concurrency(),
            accept=accept,
            fail=lambda index, exc: RecordFailure(index, records[index], exc),
            on_error=self.on_error,
            step=self.name,
            log=logger,
            origins=origins,
        )


class SyncRecordTransformation(RecordTransformation):
    """A per-record step whose function is plain ``def``: implement :meth:`apply_record_sync`.

    The records run one after another, in order, in one worker thread (the event
    loop stays free). Running them concurrently would only help code that awaits,
    so ``concurrency`` and ``timeout`` do not apply: a running sync call cannot be
    interrupted. Everything else is :class:`RecordTransformation`'s: ``None`` drops
    a record, a list replaces it, ``SkipRecord``/``on_error`` skip it, ``SkipJob``
    drops the job. Usually built with ``@transformation(per_record=True)`` on a
    ``def``::

        @transformation(per_record=True)
        def drop_free(record: TaxedOrder, runtime_params: RuntimeParams) -> TaxedOrder | None:
            return record if record["data"]["amount"] > 0 else None
    """

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        for knob in ("concurrency", "timeout"):
            if getattr(cls, knob) is not None:
                raise TypeError(
                    f"{cls.__name__}.{knob}: a sync per-record step runs its records one "
                    f"at a time in a thread, so {knob} does not apply. Use `async def` "
                    "(RecordTransformation) for concurrent or time-limited records."
                )

    @abstractmethod
    def apply_record_sync(self, record: Any, runtime_params: Dict[str, Any]) -> Any:
        """Transform one record; return the new record, a list of records, or ``None``."""

    async def apply_record(self, record: Any, runtime_params: Dict[str, Any]) -> Any:
        return self.apply_record_sync(record, runtime_params)

    def effective_concurrency(self) -> int:
        return 1

    def reported_concurrency(self) -> Optional[int]:
        return None

    def _apply_with_retries(self, record: Any, runtime_params: Dict[str, Any]) -> Any:
        given = input_per_attempt(record, self.retry)
        return retry_sync(
            lambda: call_user_code(self.apply_record_sync, given(), runtime_params),
            self.retry,
            step=self.name,
            log_level=logging.DEBUG,
        )


class DecoratedTransformation(BaseTransformation):
    """What ``@transformation`` turns a function into.

    Its constructor takes the function's options as keyword arguments
    (``multiply(factor=2)``), checked against the function's signature at once, so
    ``step(option=...)`` type-checks for callers. A hand-written subclass of
    :class:`BaseTransformation` keeps object's constructor and still rejects
    arguments it does not declare.
    """

    options: Dict[str, Any]
    _bind_options: ClassVar[Optional[Callable[[Dict[str, Any]], None]]] = None

    def __init__(self, **options: Any) -> None:
        bind_options = type(self)._bind_options
        if bind_options is not None:
            bind_options(options)
        self.options = options

    @classmethod
    def made_by_decorator(cls) -> bool:
        """Whether this is the very class ``@transformation`` made. One that extends it may
        do more than call the function (keep state across the records, say)."""
        return "decorated_function" in vars(cls)
