"""Pipelines for the round-10 fixes over Kafka and real workers (``test_round10_fixes.py``).

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the workers see it. Imports reflowfy only: ``test_round10_fixes.py`` also copies
this file into a scaffolded project to run ``reflowfy test`` on it.

    dist_r10_choices    a required ``shard: Literal[1, 2]`` and ``flag: Literal[True,
                        False]``; one record ``POST /ingest/<run>`` whose body also
                        carries both values and their Python type names (the sink keeps
                        them as the batch's ``meta``)
    dist_r10_masked     a transformation fails the job with an error quoting a database
                        URL's password and the statement's bound value:
                        ``scenario="wrapped"`` raises a ``ConnectionError`` from a
                        ``ValueError`` holding them; ``scenario="db"`` runs
                        ``SELECT CAST(:note AS integer)`` on ``sql_url`` through
                        SQLAlchemy (a real ``DataError``). The password and the note are
                        runtime params, never in this file (a traceback quotes lines)
    dist_r10_error_type ``scenario="value"`` (a ``ValueError`` in a transformation),
                        ``"connection"`` (a ``ConnectionError`` there, retried once by
                        ``job_retry``) or ``"key"`` (a ``@destination(per_record=True)``
                        function raising ``KeyError``)
    dist_r10_four_jobs  four one-record jobs, ``PUT /record/<run>/<id>``; the record
                        ``fail_id`` raises a ``ValueError`` in a transformation
    dist_r10_optional_dedup ``enable_duplicate_records = False``; one job of three
                        records to ``fan_out(PUT /record/<run>/<id>, PUT
                        /record/<run>.opt/<id>, optional=[the second])`` with no retry
                        on the optional one; the test makes the sink refuse it
                        (``record_fail_ids``) until the channel's flag is "fixed"

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

from typing import Any, Dict, List, Literal

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    JobRetryConfig,
    Param,
    RetryConfig,
    RuntimeParams,
    api_destination,
    destination,
    fan_out,
    job,
    transformation,
)

SINK = "http://e2e-sink:8080"
QUICK_RETRY = RetryConfig(max_attempts=2, min_wait_seconds=0.1, max_wait_seconds=0.5, multiplier=1)
ONE_RETRY = JobRetryConfig(max_retries=1, backoff_seconds=1, multiplier=1)


def _sink(params: Any) -> str:
    return str(params.get("sink_url", SINK))


def _per_record(runtime_params: Any, run: str, retry_config: RetryConfig = QUICK_RETRY) -> Any:
    """One ``PUT /record/<run>/<id>`` per record, the record as the body."""
    return api_destination(
        url=f"{_sink(runtime_params)}/record/{run}/{{id}}",
        method="PUT",
        per_record=True,
        retry_config=retry_config,
    )


class DistR10Params(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    scenario: Annotated[NotRequired[str], Param("What to exercise", default="ok")]


# --------------------------------------------------------------------------------
# Int and bool choices on the API run route
# --------------------------------------------------------------------------------


class DistR10ChoiceParams(DistR10Params, total=False):
    shard: Required[Literal[1, 2]]
    flag: Annotated[NotRequired[Literal[True, False]], Param("A bool choice", default=False)]


class DistR10Choices(AbstractPipeline[DistR10ChoiceParams]):
    name = "dist_r10_choices"

    def define_jobs(self, runtime_params: DistR10ChoiceParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(
        self, records: List[Any], runtime_params: DistR10ChoiceParams
    ) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR10ChoiceParams) -> Any:
        shard = runtime_params.get("shard")
        flag = runtime_params.get("flag")
        return api_destination(
            url=f"{_sink(runtime_params)}/ingest/{runtime_params['run']}",
            body={
                "records": records,
                "shard": shard,
                "shard_type": type(shard).__name__,
                "flag": flag,
                "flag_type": type(flag).__name__,
            },
            retry_config=QUICK_RETRY,
        )


# --------------------------------------------------------------------------------
# A failed job's error text without the URL password or the bound values
# --------------------------------------------------------------------------------


class DistR10MaskedParams(DistR10Params, total=False):
    dsn: Annotated[NotRequired[str], Param("A database URL the error quotes", default="")]
    note: Annotated[NotRequired[str], Param("The value bound to the statement", default="")]
    sql_url: Annotated[NotRequired[str], Param("Postgres as the workers see it", default="")]


def _quoted_error(dsn: str, note: str) -> str:
    """A driver-style message quoting the URL and the bound values. Built here, not on
    the line that raises: a traceback quotes that line."""
    return f"lookup at {dsn} failed\n[parameters: {{'note': {note!r}}}]"


@transformation("dist_r10_lookup")
def dist_r10_lookup(
    records: List[Dict[str, Any]], runtime_params: DistR10MaskedParams
) -> List[Any]:
    note = runtime_params.get("note", "")
    if runtime_params.get("scenario") == "db":
        from sqlalchemy import create_engine, text

        engine = create_engine(runtime_params.get("sql_url", ""))
        try:
            with engine.connect() as conn:
                conn.execute(text("SELECT CAST(:note AS integer)"), {"note": note})
        finally:
            engine.dispose()
        return records
    try:
        raise ValueError(_quoted_error(runtime_params.get("dsn", ""), note))
    except ValueError as inner:
        raise ConnectionError("dist_r10 lookup failed") from inner


class DistR10Masked(AbstractPipeline[DistR10MaskedParams]):
    name = "dist_r10_masked"

    def define_jobs(self, runtime_params: DistR10MaskedParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(
        self, records: List[Any], runtime_params: DistR10MaskedParams
    ) -> Any:
        return [dist_r10_lookup]

    def define_destination(self, records: List[Any], runtime_params: DistR10MaskedParams) -> Any:
        return _per_record(runtime_params, runtime_params["run"])


# --------------------------------------------------------------------------------
# A failed job is counted under what the framework's wrapper holds
# --------------------------------------------------------------------------------


@transformation("dist_r10_raise")
def dist_r10_raise(records: List[Dict[str, Any]], runtime_params: DistR10Params) -> List[Any]:
    scenario = runtime_params.get("scenario")
    if scenario == "value":
        raise ValueError("dist_r10 bad value")
    if scenario == "connection":
        raise ConnectionError("dist_r10 lookup unreachable")
    return records


@destination(per_record=True)
def dist_r10_route(record: Dict[str, Any], runtime_params: DistR10Params) -> Any:
    raise KeyError("dist_r10_region")


class DistR10ErrorType(AbstractPipeline[DistR10Params]):
    name = "dist_r10_error_type"
    job_retry = ONE_RETRY

    def define_jobs(self, runtime_params: DistR10Params) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistR10Params) -> Any:
        return [dist_r10_raise]

    def define_destination(self, records: List[Any], runtime_params: DistR10Params) -> Any:
        if runtime_params.get("scenario") == "key":
            return dist_r10_route
        return _per_record(runtime_params, runtime_params["run"])


# --------------------------------------------------------------------------------
# Four jobs, one of which fails
# --------------------------------------------------------------------------------


class DistR10FourParams(DistR10Params, total=False):
    fail_id: Annotated[NotRequired[int], Param("The record whose job fails", default=2)]


@transformation("dist_r10_fail_one")
def dist_r10_fail_one(
    records: List[Dict[str, Any]], runtime_params: DistR10FourParams
) -> List[Any]:
    if any(r["id"] == runtime_params.get("fail_id", 2) for r in records):
        raise ValueError("dist_r10 no mapping found for [nope]")
    return records


class DistR10FourJobs(AbstractPipeline[DistR10FourParams]):
    name = "dist_r10_four_jobs"

    def define_jobs(self, runtime_params: DistR10FourParams) -> Any:
        for i in range(1, 5):
            yield job([{"id": i}])

    def define_transformations(self, records: List[Any], runtime_params: DistR10FourParams) -> Any:
        return [dist_r10_fail_one]

    def define_destination(self, records: List[Any], runtime_params: DistR10FourParams) -> Any:
        return _per_record(runtime_params, runtime_params["run"])


# --------------------------------------------------------------------------------
# Content dedup: a failed optional destination gets the records on the next run
# --------------------------------------------------------------------------------


class DistR10OptionalDedup(AbstractPipeline[DistR10Params]):
    name = "dist_r10_optional_dedup"
    enable_duplicate_records = False

    def define_jobs(self, runtime_params: DistR10Params) -> Any:
        yield job([{"id": 1}, {"id": 2}, {"id": 3}])

    def define_transformations(self, records: List[Any], runtime_params: DistR10Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR10Params) -> Any:
        run = runtime_params["run"]
        optional = _per_record(
            runtime_params, f"{run}.opt", retry_config=RetryConfig(max_attempts=1)
        )
        return fan_out(_per_record(runtime_params, run), optional, optional=[optional])
