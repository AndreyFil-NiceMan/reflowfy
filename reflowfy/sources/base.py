"""Base source interface for data fetching and job splitting."""

import copy
import inspect
import json
import logging
import re
from abc import ABCMeta, abstractmethod
from collections.abc import Iterable
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Dict,
    FrozenSet,
    Generic,
    Iterator,
    List,
    Optional,
    Sized,
    Tuple,
    Type,
    TypeVar,
    cast,
)

from reflowfy.core.authoring_checks import declared_at
from reflowfy.core.exceptions import SourceError
from reflowfy.core.execution_context import parameter_resolver
from reflowfy.core.retry import RetryConfig
from reflowfy.core.secrets import redact_config
from reflowfy.core.literal import has_template, literal
from reflowfy.core.moments import as_text
from reflowfy.core.types import Records
from reflowfy.sources.step_fetch import in_fetch_thread, shared_client, wrap_source_class

logger = logging.getLogger(__name__)

_S = TypeVar("_S", bound="BaseSource")
_C = TypeVar("_C")


@dataclass
class SourceJob:
    """
    What the ``split_jobs`` of a source written before worker-side fetching returns. The
    framework builds none and never calls that method; the class stays so that such a
    source still imports.

    Attributes:
        records: Data records for this job
        metadata: Job-specific metadata (e.g., scroll_id, offset, page_num)
    """

    records: Records
    metadata: Dict[str, Any]


def with_positive_ints(owner: str, config: Dict[str, Any], *names: str) -> Dict[str, Any]:
    """``config`` with each of ``names`` it holds as an int of at least 1; whole-number
    text (a filled template) is its number.

    0 or less used to plan no jobs at all, windows forever, or one job for the whole query.
    """
    checked = dict(config)
    for name in names:
        if name not in config:
            continue
        value: object = config[name]
        number = value
        if isinstance(value, str) and re.fullmatch(r"\s*-?\d+\s*", value):
            number = int(value)
        if isinstance(number, bool) or not isinstance(number, int) or number < 1:
            raise ValueError(f"{owner}: {name} must be an int >= 1, got {value!r}")
        checked[name] = number
    return checked


class _SourceMeta(ABCMeta):
    """Gives every source a parameter's date (``day: date``) as its text, whoever builds it and
    however it keeps it: a worker rebuilds the source from JSON, so it could get nothing else,
    and a test and a lookup inside a step must see what a worker sees."""

    if not TYPE_CHECKING:  # a type checker would take its Any for what a constructor returns

        def __call__(cls, *args: Any, **kwargs: Any) -> Any:
            return super().__call__(*as_text(args), **as_text(kwargs))

        @property
        def __signature__(cls) -> inspect.Signature:
            # Python reads a class's signature from __call__ where its metaclass has one.
            own = inspect.signature(cls.__init__)
            return own.replace(parameters=list(own.parameters.values())[1:])


class BaseSource(metaclass=_SourceMeta):
    """
    Base class for all data sources.

    Sources are responsible for:
    1. Planning: ``split()`` yields one narrowed source per job (manager side)
    2. Fetching one job's records: ``fetch()`` (worker side)
    3. Resolving runtime parameters
    4. Health checks

    A subclass is registered with ``SourceFactory`` under its class name as soon as
    it is defined, so a custom source runs on workers like a built-in one. The
    worker rebuilds each job's source with :meth:`from_config` from the ``config``
    the manager serialized; that round trip is checked at planning.
    """

    # Config keys holding credentials: hidden in every API response that returns a
    # job payload, and a literal value in one is warned about when it is serialized
    # (use ``secret("ENV")``). Keys named like a credential (``password``, ``token``,
    # ``api_key``…) and passwords inside URLs are hidden whether listed or not.
    secret_fields: ClassVar[Tuple[str, ...]] = ()

    # Config keys only split() reads, and those it gives one job. The constructor takes
    # both; a job's config holds none it was not given (:meth:`_narrowed`).
    _plan_settings: ClassVar[FrozenSet[str]] = frozenset()
    _slice_settings: ClassVar[FrozenSet[str]] = frozenset()

    # How this source's fetch is retried inside the job when it fails (a
    # ``RetryConfig``); None = not retried. Set as a class attribute on a custom
    # source, or per instance with :meth:`with_retry` / a factory's ``retry=``. It
    # travels in the job message beside ``config`` and is kept by ``split()``.
    retry: Optional[RetryConfig] = None

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        wrap_source_class(cls)
        if inspect.isabstract(cls):
            return
        register_source_type(cls.__name__, cls)

    def __init__(self, config: Dict[str, Any]):
        """
        Initialize source with configuration.

        Args:
            config: Source-specific configuration
        """
        self.config = config

    @classmethod
    def from_config(cls: "type[_S]", config: Dict[str, Any]) -> _S:
        """Rebuild a source from its serialized ``config`` (on the worker).

        Default: ``cls(**config)`` — ``config`` holds exactly the constructor's
        keyword arguments, as every built-in source does — or ``cls(config)`` for a
        subclass that keeps ``BaseSource``'s ``__init__(self, config)`` signature.
        Override it when the constructor takes something else.
        """
        if constructor_settings(cls) is None:
            return cls(config)
        return cls(**config)

    @classmethod
    def _narrowed(cls: "type[_S]", config: Dict[str, Any], **changes: Any) -> _S:
        """One job's source: ``config`` as it is, but for ``changes`` (its slice)."""
        planned = cls._plan_settings | cls._slice_settings
        kept = {k: v for k, v in config.items() if k not in planned}
        return cls.from_config({**kept, **changes})

    def with_retry(self: _S, retry: Optional[RetryConfig]) -> _S:
        """Retry this source's fetch per ``retry`` (None: don't); returns the source.

        Only the fetch on the worker is retried, never ``split()`` (planning). The
        default ``retry_on`` is ``job_retry``'s: a ``SourceError`` (what the built-in
        sources raise when they cannot read), timeouts and connection errors.

        Example:
            >>> elastic_source(...).with_retry(RetryConfig(max_attempts=4))
        """
        if retry is not None and not isinstance(cast(object, retry), RetryConfig):
            raise TypeError(f"retry must be a RetryConfig or None, got {type(retry).__name__}")
        self.retry = retry
        return self

    @property
    def registry_type(self) -> str:
        """Stable type name used to serialize/reconstruct this source."""
        return self.__class__.__name__

    def resolve_parameters(self, runtime_params: Dict[str, Any]) -> Dict[str, Any]:
        """
        Resolve Jinja2 templates in configuration with runtime parameters.

        Args:
            runtime_params: Runtime parameters provided by user

        Returns:
            Resolved configuration
        """
        return cast(Dict[str, Any], parameter_resolver.resolve(self.config, runtime_params))

    def connection_settings(self, config: Dict[str, Any]) -> Any:
        """What this source's connection is built from, out of ``config``.

        A source that keeps a client overrides it (and :meth:`disconnect`), so
        :meth:`filled` knows whether a template changes the connection.
        """
        return None

    def filled(self: _S, resolved: Dict[str, Any]) -> _S:
        """This source, connecting with ``resolved``, its config with the templates filled.

        Itself unless a connection setting is a template: then a copy with a client of its
        own, because one source object can be read by jobs whose params differ.
        """
        if self.connection_settings(resolved) == self.connection_settings(self.config):
            return self
        source = copy.copy(self)
        source.config = resolved
        source.disconnect()
        return source

    def disconnect(self) -> None:
        """Forget the client this object holds (:meth:`filled` made a copy of a source)."""

    def split(self, runtime_params: Dict[str, Any]) -> "Iterator[BaseSource]":
        """Manager-side planning. Yield one narrowed source per job.

        Metadata-only and cheap — MUST NOT fetch bulk data. The default
        yields ``self`` (a single job; the worker fetches the whole source).
        Sources that can shard cheaply override this to yield N sub-sources,
        each with its slice baked into ``config``.
        """
        yield self

    @abstractmethod
    def fetch(self, runtime_params: Any, limit: Optional[int] = None) -> Iterable[Any]:
        """
        Fetch this job's records (on the worker).

        Return a list of records, or any iterable of them: a generator that ``yield``-s
        rows from a cursor works too (it is consumed in full before the job's
        transformations run). For an ``async def``, subclass :class:`AsyncSource`.

        Args:
            runtime_params: Runtime parameters for template resolution
            limit: Optional limit for testing (e.g., first 100 records)

        Returns:
            The records
        """
        pass

    async def fetch_async(self, runtime_params: Any, limit: Optional[int] = None) -> Iterable[Any]:
        """:meth:`fetch` for an ``async def``: awaited, so the other records go on meanwhile.

        Example:
            >>> @transformation(per_record=True)
            ... async def add_customer(record, runtime_params):
            ...     rows = await customer_source(record["id"]).fetch_async(runtime_params)
            ...     return {**record, "customer": rows[0]["data"] if rows else None}
        """
        return await in_fetch_thread(
            lambda: literal(materialize_fetch(self.fetch(runtime_params, limit), self))
        )

    def health_check(self) -> bool:
        """Whether the source can be reached, for your own code to ask: a run never calls it
        (a failing ``fetch`` fails the job). True unless a source overrides it."""
        return True

    def describe(self) -> Dict[str, Any]:
        """What the console shows of this source: its type and its settings, credentials
        hidden as in :meth:`__repr__`. A setting that is a list is shown by its length (a
        static source's records, a batch of ids); deeper down, a list longer than
        ``DESCRIBE_LIST_SHOWN`` too (ids in ``params`` or an Elasticsearch ``terms``), so the
        answer stays small whatever the source holds. Anything not JSON is shown as text."""
        config: Any = redact_config(self.config, self.secret_fields)
        shown: Dict[str, Any] = {}
        for key, value in cast(Dict[str, Any], config).items():
            if isinstance(value, (list, tuple)):
                shown[key] = f"{len(cast(Sized, value))} items"
            else:
                shown[key] = _shortened(json.loads(json.dumps(value, default=str)))
        return {"type": type(self).__name__, "config": shown}

    def __repr__(self) -> str:
        # Shown by reflowfy test, in logs and in tracebacks: credentials (the
        # secret_fields, credential-named keys, URL passwords) are hidden, as a
        # destination's repr does.
        return (
            f"{self.__class__.__name__}"
            f"(config={redact_config(self.config, self.secret_fields)})"
        )


#: Longest list inside a source's settings that ``BaseSource.describe`` shows in full.
DESCRIBE_LIST_SHOWN = 20


def _shortened(value: Any) -> Any:
    """``value`` (decoded JSON) with every list longer than ``DESCRIBE_LIST_SHOWN``
    replaced by its length, at any depth."""
    if isinstance(value, dict):
        return {k: _shortened(v) for k, v in cast(Dict[str, Any], value).items()}
    if isinstance(value, list):
        items = cast(List[Any], value)
        if len(items) > DESCRIBE_LIST_SHOWN:
            return f"{len(items)} items"
        return [_shortened(item) for item in items]
    return value


def constructor_settings(source_class: Type[BaseSource]) -> Optional[List[str]]:
    """The settings ``source_class`` is built from by name; None: from the ``config`` dict,
    as ``BaseSource`` itself."""
    parameters = list(inspect.signature(source_class.__init__).parameters.values())[1:]
    if [p.name for p in parameters] == ["config"]:
        return None
    return [p.name for p in parameters if p.kind in (p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY)]


class AsyncSource(BaseSource):
    """A source whose fetch is a coroutine: implement :meth:`fetch_async`.

    The worker awaits it on its own event loop, so it can call HTTP APIs or databases
    without a thread. Planning (``split``) stays synchronous: it runs on the manager.

    Example:
        >>> class Users(AsyncSource):
        ...     def __init__(self, url: str):
        ...         super().__init__({"url": url})
        ...
        ...     async def fetch_async(self, runtime_params, limit=None):
        ...         async with httpx.AsyncClient() as client:
        ...             return (await client.get(self.config["url"])).json()

    Open clients inside ``fetch_async`` rather than at module level: ``reflowfy test``
    and local mode run each job on a new event loop.
    """

    @abstractmethod
    async def fetch_async(self, runtime_params: Any, limit: Optional[int] = None) -> Iterable[Any]:
        """Fetch this job's records; same contract as :meth:`BaseSource.fetch`."""

    def fetch(self, runtime_params: Any, limit: Optional[int] = None) -> List[Any]:
        """Synchronous entry point for callers that are not async; runs ``fetch_async``."""
        from reflowfy.core.async_utils import run_coroutine_sync

        async def fetch_all() -> List[Any]:
            return materialize_fetch(await self.fetch_async(runtime_params, limit), self)

        return run_coroutine_sync(fetch_all())


class ConnectedSource(BaseSource, Generic[_C]):
    """A built-in source that reads through a client it keeps: says what the client is
    built from (:meth:`connection_settings`) and how (:meth:`_connect`)."""

    def __init__(self, config: Dict[str, Any]):
        self._checked_config(
            {k: v for k, v in config.items() if not (isinstance(v, str) and has_template(v))}
        )
        super().__init__(config)
        self._client: Optional[_C] = None

    @abstractmethod
    def _checked_config(self, config: Dict[str, Any]) -> Dict[str, Any]:
        """``config`` with its numbers as numbers (a filled template is text), or a
        ``ValueError`` for a setting this source cannot use.

        Given the settings without a template when the source is built, and every one once
        they are filled: a setting left out is not checked.
        """

    def resolve_parameters(self, runtime_params: Dict[str, Any]) -> Dict[str, Any]:
        return self._checked_config(super().resolve_parameters(runtime_params))

    @abstractmethod
    def _connect(self, settings: Any, shared: bool) -> _C:
        """A client for ``settings``; ``shared`` by every fetch of a job that needs the same."""

    def _close(self, client: _C) -> None:
        cast(Any, client).close()

    def _shares_connection(self) -> bool:
        return True

    def disconnect(self) -> None:
        self._client = None

    def _get_client(self) -> _C:
        """This source's client, or its job's (:func:`shared_client`)."""
        if self._client is None:
            settings = self.connection_settings(self.config)
            if self._shares_connection():
                shared = shared_client(
                    self, settings, lambda: self._connect(settings, shared=True), self._close
                )
                if shared is not None:
                    return shared
            self._client = self._connect(settings, shared=False)
        return self._client

    def _opened(self, runtime_params: Dict[str, Any]) -> Tuple[_C, Dict[str, Any]]:
        """The client to read with, and the settings to read by: templates filled in both."""
        resolved = self.resolve_parameters(runtime_params)
        if not isinstance(cast(object, resolved), dict):  # an override that forgot its return
            raise SourceError(type(self).__name__, "No valid configuration resolved", None)
        return self.filled(resolved)._get_client(), resolved


class SourceContractError(TypeError):
    """A source's fetch returned something that is not records, or a source was given a
    whole record where it takes a value.

    A ``TypeError``: a bug in the source or the pipeline, never retried by ``job_retry``.
    """


#: What to do about a whole record where a source takes a value.
WHOLE_RECORD_HINT = (
    "Take the value out of each record, e.g. [r['data']['id'] for r in records] "
    "for those another pipeline sends"
)


def materialize_fetch(result: Any, source: Any) -> List[Any]:
    """What ``fetch`` returned, as a list of records.

    A list is returned as is, a tuple or any other iterable (a generator) is consumed
    into a list, and ``None`` is an empty slice. Anything else raises
    :class:`SourceContractError` — it used to be ``str()``-ed and sent one character
    per record.
    """
    name = type(source).__name__
    if result is None:
        return []
    if isinstance(result, list):
        return cast(List[Any], result)
    if inspect.isawaitable(result):
        close = getattr(result, "close", None)
        if callable(close):
            close()  # no "coroutine was never awaited" warning on top of the error
        raise SourceContractError(
            f"{name}.fetch returned a coroutine; an async source subclasses AsyncSource "
            "and implements `async def fetch_async`"
        )
    kind = type(cast(object, result)).__name__
    if isinstance(result, (str, bytes, bytearray, dict)) or not isinstance(result, Iterable):
        raise SourceContractError(
            f"{name}.fetch returned {kind}; return a list of records (or yield them)"
        )
    return list(cast(Iterable[Any], result))


source_types: Dict[str, Type[BaseSource]] = {}
"""Every concrete source class by name; how a worker rebuilds a job's ``source.type``."""


def register_source_type(type_name: str, source_class: Type[BaseSource]) -> None:
    """Register ``source_class`` under ``type_name``; a different class of that name replaces it."""
    previous = source_types.get(type_name)
    source_types[type_name] = source_class
    # A module imported again declares the same class once more.
    if previous is None or declared_at(previous) == declared_at(source_class):
        return
    logger.warning(
        "Source type %r registered twice (%s replaces %s): jobs of "
        "either rebuild as the later one; give one a different class name",
        type_name,
        declared_at(source_class),
        declared_at(previous),
        extra={"event": "source_type_replaced", "source_type": type_name},
    )
