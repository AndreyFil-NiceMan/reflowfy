"""Pipelines for review 32 B over Kafka and real workers (``test_review32_b.py``).

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the workers see it. Credentials and hidden values are runtime params, never in
this file (a traceback quotes source lines).

    dist_r32b_console       one record to ``console_destination``; the params hold an
                            ``api_token`` and a ``dsn`` with a password, which the worker
                            passes to the console as the send's metadata
    dist_r32b_health_header ``POST /ingest/<run>`` with a header holding a newline and
                            ``hidden``: the health probe (on) is refused by httpx
    dist_r32b_timeout       ``PUT /record/<run>/<id>`` with ``timeout=0.5``; the test makes
                            the sink hold each request (``record_slow_ms``); no retry
    dist_r32b_source        ``id_based_api_source`` on the sink's ``/api/<run>/users/{id}``
                            with a header holding a newline and ``hidden``
                            (``scenario="header"``), or an unknown ``auth_type``
                            (``scenario="auth"``, refused when the manager plans)
    dist_r32b_not_json      two records to a ``kafka_destination``; a step gives each a
                            ``set`` holding ``hidden``, which JSON cannot encode
    dist_r32b_kafka_resume  three records to a ``kafka_destination`` built with
                            ``max_request_size=4096``; the third is 20 kB, too large to send;
                            3 attempts
    dist_r32b_in_flight     twelve records through a ``@destination(per_record=True,
                            concurrency=4)`` to ``PUT /record/<run>/<id>``; the test makes
                            the sink hold each request and refuse id 0; 2 attempts
    dist_r32b_bad_router    a ``RecordDestination`` subclass whose ``__init__`` sets
                            ``concurrency`` to 0
    dist_r32b_url_error     a step raises a ``RuntimeError`` quoting ``dsn``

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

import os
from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Param,
    RecordDestination,
    RetryConfig,
    RuntimeParams,
    api_destination,
    console_destination,
    destination,
    id_based_api_source,
    job,
    kafka_destination,
    transformation,
)
from tests.e2e.test_pipelines.each_record import each_record

SINK = "http://e2e-sink:8080"
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
RESUME_TOPIC = "dist-r32b-resume"
NO_RETRY = RetryConfig(max_attempts=1)
TWO_ATTEMPTS = RetryConfig(max_attempts=2, min_wait_seconds=0.1, max_wait_seconds=1, multiplier=1)
THREE_ATTEMPTS = RetryConfig(max_attempts=3, min_wait_seconds=0.1, max_wait_seconds=1, multiplier=1)


def _sink(params: Any) -> str:
    return str(params.get("sink_url", SINK))


def _record_request(params: Any, **options: Any) -> Any:
    """One ``PUT /record/<run>/<id>`` per record, the record as the body."""
    return api_destination(
        url=f"{_sink(params)}/record/{params['run']}/{{id}}",
        method="PUT",
        **options,
    )


def _per_record(params: Any, **options: Any) -> Any:
    return each_record(_record_request(params, **options))


class DistR32bParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    scenario: Annotated[NotRequired[str], Param("What to exercise", default="ok")]
    hidden: Annotated[NotRequired[str], Param("A value no error may show", default="")]
    dsn: Annotated[NotRequired[str], Param("A database URL with a password", default="")]
    api_token: Annotated[NotRequired[str], Param("A credential", default="")]


# --------------------------------------------------------------------------------
# console_destination hides the credentials of the metadata the worker passes it
# --------------------------------------------------------------------------------


class DistR32bConsole(AbstractPipeline[DistR32bParams]):
    name = "dist_r32b_console"

    def define_jobs(self, runtime_params: DistR32bParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistR32bParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR32bParams) -> Any:
        return console_destination()


# --------------------------------------------------------------------------------
# A health probe httpx refuses; a timeout
# --------------------------------------------------------------------------------


class DistR32bHealthHeader(AbstractPipeline[DistR32bParams]):
    name = "dist_r32b_health_header"

    def define_jobs(self, runtime_params: DistR32bParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistR32bParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR32bParams) -> Any:
        return api_destination(
            url=f"{_sink(runtime_params)}/ingest/{runtime_params['run']}",
            body={"records": records},
            headers={"X-R32b-Key": f"key\n{runtime_params.get('hidden', '')}"},
            retry_config=NO_RETRY,
        )


class DistR32bTimeout(AbstractPipeline[DistR32bParams]):
    name = "dist_r32b_timeout"

    def define_jobs(self, runtime_params: DistR32bParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistR32bParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR32bParams) -> Any:
        return _per_record(
            runtime_params, timeout=0.5, health_check_enabled=False, retry_config=NO_RETRY
        )


# --------------------------------------------------------------------------------
# id_based_api_source: a header httpx refuses; an unknown auth_type
# --------------------------------------------------------------------------------


class DistR32bSource(AbstractPipeline[DistR32bParams]):
    name = "dist_r32b_source"

    def define_source(self, runtime_params: DistR32bParams) -> Any:
        base = f"{_sink(runtime_params)}/api/{runtime_params['run']}"
        if runtime_params.get("scenario") == "auth":
            return id_based_api_source(
                base_url=base,
                endpoint_template="/users/{id}",
                ids=[1],
                auth_type="digest",
                auth_token="r32b-token",
                health_check_enabled=False,
            )
        return id_based_api_source(
            base_url=base,
            endpoint_template="/users/{id}",
            ids=[1],
            headers={"X-R32b-Key": f"key\n{runtime_params.get('hidden', '')}"},
            health_check_enabled=False,
        )

    def define_transformations(self, records: List[Any], runtime_params: DistR32bParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR32bParams) -> Any:
        return _per_record(runtime_params, health_check_enabled=False)


# --------------------------------------------------------------------------------
# kafka_destination: a record JSON cannot encode; a retry after a partly acknowledged send
# --------------------------------------------------------------------------------


@transformation("dist_r32b_add_a_set")
def dist_r32b_add_a_set(records: List[Dict[str, Any]], runtime_params: DistR32bParams) -> List[Any]:
    return [{**r, "tags": {runtime_params.get("hidden", "")}} for r in records]


class DistR32bNotJson(AbstractPipeline[DistR32bParams]):
    name = "dist_r32b_not_json"

    def define_jobs(self, runtime_params: DistR32bParams) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: DistR32bParams) -> Any:
        return [dist_r32b_add_a_set]

    def define_destination(self, records: List[Any], runtime_params: DistR32bParams) -> Any:
        return kafka_destination(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, topic=RESUME_TOPIC)


class DistR32bKafkaResume(AbstractPipeline[DistR32bParams]):
    name = "dist_r32b_kafka_resume"

    def define_jobs(self, runtime_params: DistR32bParams) -> Any:
        run = runtime_params["run"]
        yield job(
            [
                {"run": run, "n": 0},
                {"run": run, "n": 1},
                {"run": run, "n": 2, "pad": "x" * 20_000},
            ]
        )

    def define_transformations(self, records: List[Any], runtime_params: DistR32bParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR32bParams) -> Any:
        return kafka_destination(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            topic=RESUME_TOPIC,
            retry_config=THREE_ATTEMPTS,
            max_request_size=4096,
        )


# --------------------------------------------------------------------------------
# A per-record API send lets the requests in flight finish after a failure
# --------------------------------------------------------------------------------


@destination("dist_r32b_four_at_a_time", per_record=True, concurrency=4)
def dist_r32b_four_at_a_time(
    record: Dict[str, Any], runtime_params: DistR32bParams
) -> BaseDestination:
    return _record_request(runtime_params, health_check_enabled=False, retry_config=TWO_ATTEMPTS)


class DistR32bInFlight(AbstractPipeline[DistR32bParams]):
    name = "dist_r32b_in_flight"

    def define_jobs(self, runtime_params: DistR32bParams) -> Any:
        yield job([{"id": i} for i in range(12)])

    def define_transformations(self, records: List[Any], runtime_params: DistR32bParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR32bParams) -> Any:
        return dist_r32b_four_at_a_time


# --------------------------------------------------------------------------------
# A RecordDestination whose instance sets concurrency 0
# --------------------------------------------------------------------------------


class DistR32bBadRouterDestination(RecordDestination):
    name = "dist_r32b_bad_router"

    def __init__(self) -> None:
        # On the instance, before the base class builds the job's request budget from
        # it: the class-definition check never sees it.
        setattr(self, "concurrency", 0)
        super().__init__()

    def destination_for_record(self, record: Any, runtime_params: Any) -> Any:
        return _record_request(runtime_params)


class DistR32bBadRouter(AbstractPipeline[DistR32bParams]):
    name = "dist_r32b_bad_router"

    def define_jobs(self, runtime_params: DistR32bParams) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: DistR32bParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR32bParams) -> Any:
        return DistR32bBadRouterDestination()


# --------------------------------------------------------------------------------
# A failed job's log lines without the URL password
# --------------------------------------------------------------------------------


def _connect_error(dsn: str) -> str:
    """Built here, not on the line that raises: a traceback quotes that line."""
    return f"could not connect to {dsn}"


@transformation("dist_r32b_connect")
def dist_r32b_connect(records: List[Dict[str, Any]], runtime_params: DistR32bParams) -> List[Any]:
    raise RuntimeError(_connect_error(runtime_params.get("dsn", "")))


class DistR32bUrlError(AbstractPipeline[DistR32bParams]):
    name = "dist_r32b_url_error"

    def define_jobs(self, runtime_params: DistR32bParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistR32bParams) -> Any:
        return [dist_r32b_connect]

    def define_destination(self, records: List[Any], runtime_params: DistR32bParams) -> Any:
        return _per_record(runtime_params)
