"""The pipeline catalog and the API's own answers."""

from typing import Any, Dict, List, Optional

from reflowfy.contracts._base import Answer, Json, one_of
from reflowfy.core.record_steps import StepMode


class ParameterInfo(Answer):
    """One runtime parameter (``ParameterDef.to_dict``); ``type`` is its JSON type name."""

    name: str
    description: Optional[str] = None
    required: bool
    type: str
    default: Any = None
    choices: Optional[List[Any]] = None
    format: Optional[str] = None  # OpenAPI's names: "date", "date-time"
    timezone: Optional[str] = None  # the zone the hooks get a "date-time" in
    text_format: Optional[str] = None  # how it is written there, in strftime codes


class StepInfo(Answer):
    """A step ``define_transformations`` lists with the defaults, and how it runs."""

    name: str
    mode: str = one_of(StepMode.LISTED, "How the step runs")


class SourceInfo(Answer):
    """What ``define_source`` builds from the defaults: its type and settings (credentials
    masked, lists by their length)."""

    type: str
    config: Optional[Json] = None


class DestinationInfo(Answer):
    """The classes ``define_destination`` returns with the defaults, comma-separated."""

    type: str


class JobRetryInfo(Answer):
    """The pipeline's ``job_retry`` (exception classes by import path)."""

    max_retries: int
    backoff_seconds: float
    multiplier: float
    max_backoff_seconds: float
    retry_on: List[str]
    never_retry: List[str]


class DeclaredSchedule(Answer):
    """A schedule the pipeline declares in code, its cron on the clock of ``timezone``."""

    name: str
    cron: str
    timezone: str = "UTC"
    params: Json


class PipelineInfo(Answer):
    """A registered pipeline (``AbstractPipeline.to_dict``). ``steps``, ``source`` and
    ``destination`` are None when they cannot be told without a run. With
    ``computes_rate_limit`` the pipeline works out each run's limit from its params
    (``define_rate_limit``), so ``rate_limit`` is not what a run gets."""

    name: str
    description: Optional[str] = None
    parameters: List[ParameterInfo]
    rate_limit: Optional[float] = None
    record_rate_limit: Optional[float] = None
    computes_rate_limit: bool
    computes_record_rate_limit: bool
    config: Optional[Json] = None
    transformations: Optional[List[str]] = None
    steps: Optional[List[StepInfo]] = None
    source: Optional[SourceInfo] = None
    destination: Optional[DestinationInfo] = None
    has_end_hook: bool
    #: Those it defines, by name (``on_execution_failed``).
    end_hooks: List[str]
    enable_duplicate_records: bool
    job_retry: Optional[JobRetryInfo] = None
    dedup_key: Optional[str] = None
    schedules: List[DeclaredSchedule]
    is_scheduled: bool
    # A PushPipeline's
    type: Optional[str] = None
    records_per_job: Optional[int] = None


class ListedPipeline(PipelineInfo):
    """A pipeline as the API lists it: where its run route is, None when it has none (a
    parameter named like one of the route's own; ``problems`` says so)."""

    kind: str = one_of(("pull", "push"), "push: a PushPipeline, its records in the /run body")
    folder: str
    run_path: Optional[str]
    runtime_parameters: List[str]


class PipelineList(Answer):
    """``GET /pipelines`` on the API: every pipeline, and what failed to load (a file that
    did not import, a pipeline that did not construct, two pipelines with one name)."""

    pipelines: List[ListedPipeline]
    problems: List[str]


class ApiConfig(Answer):
    """``GET /config``: what a client of the API needs to know about it."""

    version: str
    auth: bool
    kibana_url: Optional[str]


class PipelineRunResponse(Answer):
    """The answer to a pipeline's run route."""

    execution_id: str
    pipeline_name: str
    mode: str
    rate_limit: Optional[float] = None
    record_rate_limit: Optional[float] = None
    status: Dict[str, Any]
