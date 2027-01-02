"""E2E pipelines for the round-10 fixes (``tests/e2e/test_round10_fixes.py``).

Each sends to the mock HTTP server (``tests/e2e/destinations/mock_api_server.py``) under a
per-test ``run`` key (``/gaps/{run}/{name}``), so tests never see each other's requests.

- ``e2e_r10_choices``: a required ``shard: Literal[1, 2]`` and ``flag: Literal[True,
  False]``; its one record carries both values and their Python type names, so a test
  sees what the run received from the API's query string (98de97a).
- ``e2e_r10_output_type``: a ``BaseTransformation`` with ``output_type = R10Labeled``
  (one record's type) and ``validate_steps = True``; ``scenario="broken"`` leaves
  ``label`` off the second record, which the check refuses (fad3336).
- ``e2e_r10_elastic_size``: ``elastic_source`` over ``index`` with ``size`` from the
  ``size`` param, as a template (``scenario="template"``, default) or passed directly
  (``scenario="direct"``) (0594fbb).
- ``e2e_r10_masked``: a transformation fails the job with an error whose text quotes a
  database URL's password and the statement's bound values: ``scenario="wrapped"``
  raises a ``ConnectionError`` from a ``ValueError`` holding them (only the traceback
  has them), ``scenario="db"`` runs ``SELECT CAST(:note AS integer)`` on Postgres
  through SQLAlchemy, a real ``DataError`` (0594fbb). The password and the note are
  runtime params, never in this file: a traceback quotes source lines.
- ``e2e_r10_error_type``: ``scenario="value"`` (a ``ValueError`` in a transformation),
  ``"connection"`` (a ``ConnectionError`` there: ``job_retry`` retries it once) or
  ``"key"`` (a ``@destination(per_record=True)`` function raising ``KeyError``);
  ``job_retry`` is on (76ac02b).
- ``e2e_r10_four_jobs``: four one-record jobs; the record ``fail_id`` raises a
  ``ValueError`` in a transformation (59d200e: production runs every job).
- ``e2e_r10_optional_dedup``: ``enable_duplicate_records = False``; one job of three
  records to ``fan_out(/gaps/{run}/req, /gaps/{run}/opt, optional=[opt])``. With
  ``opt_down`` the optional one is sent ``?status=500`` (every request refused, no retry);
  its ``dedup_identity`` names the run only, so both runs claim the same hashes for it
  (1c317e3: a failed optional destination's claims are given back).
- ``e2e_r10_no_concurrency``: a ``RecordTransformation`` subclass whose ``__init__`` sets
  ``self.concurrency = 0`` (86fc337: it started no worker, every record was dropped and
  the job completed).
- ``e2e_r10_url_error``: a transformation raises a ``RuntimeError`` quoting the ``dsn``
  param, a database URL with a password; ``job_retry`` is on, so ``error_history`` is
  stored too (ac5130a). The URL is a runtime param, never in this file.
- ``e2e_r10_s3_content``: ``s3_source`` over ``s3_endpoint`` / ``s3_bucket`` /
  ``s3_prefix`` (53d38cc). boto3 is imported only when the run plans, so this file loads
  on a stack without it. run_e2e_tests.sh runs its test against the stack's e2e-s3 (moto).
- ``e2e_r10_secret_schedule``: a schedule (Jan 1, 00:00) whose params hold an
  ``api_token`` (ef09839: GET /pipelines/{name} showed it in clear).
"""

import os
from typing import Any, Dict, List, Literal

from typing_extensions import Annotated, NotRequired, Required, TypedDict

from reflowfy import (
    AbstractPipeline,
    BaseTransformation,
    JobRetryConfig,
    Param,
    RecordTransformation,
    RuntimeParams,
    ScheduledRun,
    api_destination,
    destination,
    elastic_source,
    fan_out,
    job,
    transformation,
)
from tests.e2e.test_pipelines.framework_gaps_pipelines import (
    NO_RETRY,
    SQL_URL,
    gap_destination,
    gap_url,
)
from tests.e2e.test_pipelines.each_record import each_record

ELASTICSEARCH_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9201")
#: One retry a second later: a failure job_retry would retry shows as retry_count 1.
ONE_RETRY = JobRetryConfig(max_retries=1, backoff_seconds=1, multiplier=1)


class R10Params(RuntimeParams, total=False):
    run: str
    scenario: Annotated[NotRequired[str], Param(default="ok")]


# ---------------------------------------------------------------------------
# Int and bool choices on the API run route
# ---------------------------------------------------------------------------


class R10ChoiceParams(R10Params, total=False):
    shard: Required[Literal[1, 2]]
    flag: Annotated[NotRequired[Literal[True, False]], Param(default=False)]


class R10Choices(AbstractPipeline[R10ChoiceParams]):
    name = "e2e_r10_choices"

    def define_jobs(self, runtime_params: R10ChoiceParams) -> Any:
        shard = runtime_params.get("shard")
        flag = runtime_params.get("flag")
        yield job(
            [
                {
                    "id": 1,
                    "shard": shard,
                    "shard_type": type(shard).__name__,
                    "flag": flag,
                    "flag_type": type(flag).__name__,
                }
            ]
        )

    def define_transformations(self, records: List[Any], runtime_params: R10ChoiceParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R10ChoiceParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "choices")


# ---------------------------------------------------------------------------
# A BaseTransformation's output_type is one record's type
# ---------------------------------------------------------------------------


class R10Labeled(TypedDict):
    id: int
    label: str


class E2ER10Label(BaseTransformation):
    name = "e2e_r10_label"
    output_type = R10Labeled

    def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Dict[str, Any]]:
        broken = runtime_params.get("scenario") == "broken"
        out: List[Dict[str, Any]] = []
        for record in records:
            if broken and record["id"] == 2:
                out.append({"id": record["id"]})
            else:
                out.append({"id": record["id"], "label": f"item-{record['id']}"})
        return out


class R10OutputType(AbstractPipeline[R10Params]):
    name = "e2e_r10_output_type"
    validate_steps = True

    def define_jobs(self, runtime_params: R10Params) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: R10Params) -> Any:
        return [E2ER10Label()]

    def define_destination(self, records: List[Any], runtime_params: R10Params) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "labeled")


# ---------------------------------------------------------------------------
# elastic_source: size below 1 refused
# ---------------------------------------------------------------------------


class R10ElasticParams(R10Params, total=False):
    index: Annotated[NotRequired[str], Param(default="e2e-test-events")]
    size: Annotated[NotRequired[int], Param(default=50)]


class R10ElasticSize(AbstractPipeline[R10ElasticParams]):
    name = "e2e_r10_elastic_size"

    def define_source(self, runtime_params: R10ElasticParams) -> Any:
        size: Any = "{{ size }}"
        if runtime_params.get("scenario") == "direct":
            size = runtime_params.get("size", 50)
        return elastic_source(
            url=ELASTICSEARCH_URL,
            index=runtime_params.get("index", "e2e-test-events"),
            base_query={"query": {"match_all": {}}, "sort": [{"n": "asc"}]},
            size=size,
            docs_per_job=10,
        )

    def define_transformations(self, records: List[Any], runtime_params: R10ElasticParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R10ElasticParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "es")


# ---------------------------------------------------------------------------
# A failed job's error text without the URL password or the bound values
# ---------------------------------------------------------------------------


class R10MaskedParams(R10Params, total=False):
    #: A database URL holding a password: the wrapped error quotes it.
    dsn: Annotated[NotRequired[str], Param(default="")]
    #: The value bound to the statement: the database error quotes it.
    note: Annotated[NotRequired[str], Param(default="")]
    sql_url: Annotated[NotRequired[str], Param(default=SQL_URL)]


def _quoted_error(dsn: str, note: str) -> str:
    """A driver-style message quoting the URL and the bound values. Built here, not on
    the line that raises: a traceback quotes that line, and the masking should be
    checked on the message, not on this file's source."""
    return f"lookup at {dsn} failed\n[parameters: {{'note': {note!r}}}]"


@transformation("e2e_r10_lookup")
def e2e_r10_lookup(records: List[Dict[str, Any]], runtime_params: R10MaskedParams) -> List[Any]:
    note = runtime_params.get("note", "")
    if runtime_params.get("scenario") == "db":
        from sqlalchemy import create_engine, text

        engine = create_engine(runtime_params.get("sql_url", SQL_URL))
        try:
            with engine.connect() as conn:
                conn.execute(text("SELECT CAST(:note AS integer)"), {"note": note})
        finally:
            engine.dispose()
        return records
    try:
        raise ValueError(_quoted_error(runtime_params.get("dsn", ""), note))
    except ValueError as inner:
        raise ConnectionError("e2e_r10 lookup failed") from inner


class R10Masked(AbstractPipeline[R10MaskedParams]):
    name = "e2e_r10_masked"

    def define_jobs(self, runtime_params: R10MaskedParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R10MaskedParams) -> Any:
        return [e2e_r10_lookup]

    def define_destination(self, records: List[Any], runtime_params: R10MaskedParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "masked")


# ---------------------------------------------------------------------------
# A failed job is counted under what the framework's wrapper holds
# ---------------------------------------------------------------------------


@transformation("e2e_r10_raise")
def e2e_r10_raise(records: List[Dict[str, Any]], runtime_params: R10Params) -> List[Any]:
    scenario = runtime_params.get("scenario")
    if scenario == "value":
        raise ValueError("e2e_r10 bad value")
    if scenario == "connection":
        raise ConnectionError("e2e_r10 lookup unreachable")
    return records


@destination(per_record=True)
def e2e_r10_route(record: Dict[str, Any], runtime_params: R10Params) -> Any:
    raise KeyError("e2e_r10_region")


class R10ErrorType(AbstractPipeline[R10Params]):
    name = "e2e_r10_error_type"
    job_retry = ONE_RETRY

    def define_jobs(self, runtime_params: R10Params) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R10Params) -> Any:
        return [e2e_r10_raise]

    def define_destination(self, records: List[Any], runtime_params: R10Params) -> Any:
        if runtime_params.get("scenario") == "key":
            return e2e_r10_route
        return gap_destination(runtime_params.get("run", "x"), "errtype")


# ---------------------------------------------------------------------------
# Four jobs, one of which fails: production runs every job
# ---------------------------------------------------------------------------


class R10FourParams(R10Params, total=False):
    fail_id: Annotated[NotRequired[int], Param(default=2)]


@transformation("e2e_r10_fail_one")
def e2e_r10_fail_one(records: List[Dict[str, Any]], runtime_params: R10FourParams) -> List[Any]:
    if any(r["id"] == runtime_params.get("fail_id", 2) for r in records):
        raise ValueError("e2e_r10 no mapping found for [nope]")
    return records


class R10FourJobs(AbstractPipeline[R10FourParams]):
    name = "e2e_r10_four_jobs"

    def define_jobs(self, runtime_params: R10FourParams) -> Any:
        for i in range(1, 5):
            yield job([{"id": i}])

    def define_transformations(self, records: List[Any], runtime_params: R10FourParams) -> Any:
        return [e2e_r10_fail_one]

    def define_destination(self, records: List[Any], runtime_params: R10FourParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "four")


# ---------------------------------------------------------------------------
# Content dedup: a failed optional destination gets the records on the next run
# ---------------------------------------------------------------------------


class R10OptionalDedupParams(R10Params, total=False):
    opt_down: Annotated[NotRequired[bool], Param(default=False)]


class R10OptionalDedup(AbstractPipeline[R10OptionalDedupParams]):
    name = "e2e_r10_optional_dedup"
    enable_duplicate_records = False

    def define_jobs(self, runtime_params: R10OptionalDedupParams) -> Any:
        yield job([{"id": 1}, {"id": 2}, {"id": 3}])

    def define_transformations(
        self, records: List[Any], runtime_params: R10OptionalDedupParams
    ) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R10OptionalDedupParams) -> Any:
        run = runtime_params.get("run", "x")
        url = gap_url(run, "opt")
        if runtime_params.get("opt_down"):
            url += "?status=500"
        optional = each_record(
            api_destination(
                url=url,
                retry_config=NO_RETRY,
                # Where it writes, whatever the URL's ?status: one identity in both runs.
                dedup_identity={"e2e_r10_optional_dedup": run},
            )
        )
        return fan_out(gap_destination(run, "req"), optional, optional=[optional])


# ---------------------------------------------------------------------------
# A per-record step with no concurrency fails the job
# ---------------------------------------------------------------------------


class E2ER10NoConcurrency(RecordTransformation):
    name = "e2e_r10_no_concurrency_step"

    def __init__(self) -> None:
        # Set on the instance, so the class-definition check never sees it.
        self.concurrency = 0

    async def apply_record(self, record: Any, runtime_params: Dict[str, Any]) -> Any:
        return record


class R10NoConcurrency(AbstractPipeline[R10Params]):
    name = "e2e_r10_no_concurrency"

    def define_jobs(self, runtime_params: R10Params) -> Any:
        yield job([{"id": 1}, {"id": 2}, {"id": 3}])

    def define_transformations(self, records: List[Any], runtime_params: R10Params) -> Any:
        return [E2ER10NoConcurrency()]

    def define_destination(self, records: List[Any], runtime_params: R10Params) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "noconc")


# ---------------------------------------------------------------------------
# A failed job's stats.error and error_history without the URL password
# ---------------------------------------------------------------------------


class R10UrlErrorParams(R10Params, total=False):
    dsn: Annotated[NotRequired[str], Param(default="")]


def _connect_error(dsn: str) -> str:
    """Built here, not on the line that raises: a traceback quotes that line."""
    return f"could not connect to {dsn}"


@transformation("e2e_r10_connect")
def e2e_r10_connect(records: List[Dict[str, Any]], runtime_params: R10UrlErrorParams) -> List[Any]:
    raise RuntimeError(_connect_error(runtime_params.get("dsn", "")))


class R10UrlError(AbstractPipeline[R10UrlErrorParams]):
    name = "e2e_r10_url_error"
    job_retry = ONE_RETRY  # a RuntimeError is not retried; error_history is stored

    def define_jobs(self, runtime_params: R10UrlErrorParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R10UrlErrorParams) -> Any:
        return [e2e_r10_connect]

    def define_destination(self, records: List[Any], runtime_params: R10UrlErrorParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "urlerror")


# ---------------------------------------------------------------------------
# S3: an object that does not parse names its key; an empty JSON object is no records
# ---------------------------------------------------------------------------


class R10S3Params(R10Params, total=False):
    s3_endpoint: Annotated[NotRequired[str], Param(default="")]
    s3_bucket: Annotated[NotRequired[str], Param(default="reflowfy-e2e")]
    s3_prefix: Annotated[NotRequired[str], Param(default="")]
    s3_key_id: Annotated[NotRequired[str], Param(default="minioadmin")]
    s3_secret: Annotated[NotRequired[str], Param(default="minioadmin")]


class R10S3Content(AbstractPipeline[R10S3Params]):
    name = "e2e_r10_s3_content"
    job_retry = ONE_RETRY  # S3ContentError is a ValueError: never retried

    def define_source(self, runtime_params: R10S3Params) -> Any:
        # Imported here: boto3 is optional, and the stack's services may not have it.
        from reflowfy import s3_source

        return s3_source(
            bucket=runtime_params.get("s3_bucket", "reflowfy-e2e"),
            prefix=runtime_params.get("s3_prefix", ""),
            endpoint_url=runtime_params.get("s3_endpoint") or None,
            aws_access_key_id=runtime_params.get("s3_key_id", "minioadmin"),
            aws_secret_access_key=runtime_params.get("s3_secret", "minioadmin"),
        )

    def define_transformations(self, records: List[Any], runtime_params: R10S3Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R10S3Params) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "s3")


# ---------------------------------------------------------------------------
# A schedule's params are masked on GET /pipelines/{name}
# ---------------------------------------------------------------------------


class R10SecretScheduleParams(R10Params, total=False):
    api_token: Annotated[NotRequired[str], Param(default="")]
    scope: Annotated[NotRequired[str], Param(default="part")]


class R10SecretSchedule(AbstractPipeline[R10SecretScheduleParams]):
    name = "e2e_r10_secret_schedule"
    # Midnight on January 1st: never due while the suite runs.
    schedules = [
        ScheduledRun(
            name="yearly",
            cron="0 0 1 1 *",
            params={"run": "r10-schedule", "api_token": "SEKRET-r10-token", "scope": "full"},
        )
    ]

    def define_jobs(self, runtime_params: R10SecretScheduleParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(
        self, records: List[Any], runtime_params: R10SecretScheduleParams
    ) -> Any:
        return []

    def define_destination(
        self, records: List[Any], runtime_params: R10SecretScheduleParams
    ) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "schedule")
