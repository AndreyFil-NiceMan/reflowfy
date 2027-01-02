"""E2E pipelines for review-32 B (``tests/e2e/test_review32_b.py``).

They send to the mock HTTP server (``tests/e2e/destinations/mock_api_server.py``) under a
per-test ``run`` key, or to the stack's Kafka; credentials and hidden values are runtime
params, never in this file (a traceback quotes source lines).

- ``e2e_r32b_console``: one record to ``console_destination``; the run's params hold an
  ``api_token`` and a ``dsn`` with a password, which the worker passes to the console as
  the send's metadata.
- ``e2e_r32b_health_header``: an ``api_destination`` whose header holds a newline and
  ``hidden``: its health probe (on) is refused by httpx, so the job fails unhealthy.
- ``e2e_r32b_timeout``: a per-record ``api_destination`` with ``timeout=0.5`` to the mock's
  ``/items`` holding the request 3 s; no health check, no retry.
- ``e2e_r32b_source_header``: an ``id_based_api_source`` whose header holds a newline and
  ``hidden`` (``scenario="header"``), or whose ``auth_type`` is unknown
  (``scenario="auth"``, refused when the manager plans).
- ``e2e_r32b_kafka_resume``: three records to a ``kafka_destination`` built with
  ``max_request_size=4096``; the third is 20 kB, too large to send; three attempts.
- ``e2e_r32b_in_flight``: twelve records through a ``@destination(per_record=True,
  concurrency=4)`` to a per-record ``api_destination`` on ``/items/{run}/{id}``: item 0
  answers 503 at once, the others after ``delay_ms``; two attempts.
- ``e2e_r32b_bad_router``: a ``RecordDestination`` subclass whose ``__init__`` sets
  ``concurrency`` to 0.
- ``e2e_r32b_url_error``: a transformation raises a ``RuntimeError`` quoting ``dsn``.
"""

import os
from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired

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
from tests.e2e.test_pipelines.framework_gaps_pipelines import (
    MOCK_BASE,
    NO_RETRY,
    gap_destination,
    gap_request,
    gap_url,
)
from tests.e2e.test_pipelines.each_record import each_record

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",  # Docker-internal PLAINTEXT (set by the run script)
    os.getenv("E2E_KAFKA_SERVERS", "127.0.0.1:9095"),
)
#: The topic e2e_r32b_kafka_resume writes; the test reads it back.
RESUME_TOPIC = "e2e-r32b-resume"
THREE_ATTEMPTS = RetryConfig(max_attempts=3, min_wait_seconds=0.1, max_wait_seconds=1, multiplier=1)
TWO_ATTEMPTS = RetryConfig(max_attempts=2, min_wait_seconds=0.1, max_wait_seconds=1, multiplier=1)


class R32bParams(RuntimeParams, total=False):
    run: Annotated[NotRequired[str], Param(default="x")]
    scenario: Annotated[NotRequired[str], Param(default="ok")]
    #: Put after a newline in a header: httpx refuses it and quotes it in its error.
    hidden: Annotated[NotRequired[str], Param(default="")]
    #: A database URL holding a password.
    dsn: Annotated[NotRequired[str], Param(default="")]
    api_token: Annotated[NotRequired[str], Param(default="")]


# ---------------------------------------------------------------------------
# console_destination hides the credentials of the metadata the worker passes it
# ---------------------------------------------------------------------------


class R32bConsole(AbstractPipeline[R32bParams]):
    name = "e2e_r32b_console"

    def define_jobs(self, runtime_params: R32bParams) -> Any:
        yield job([{"id": 1, "marker": runtime_params.get("run", "x")}])

    def define_transformations(self, records: List[Any], runtime_params: R32bParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32bParams) -> Any:
        return console_destination()


# ---------------------------------------------------------------------------
# A health probe httpx refuses to build: the value stays out of the log and the error
# ---------------------------------------------------------------------------


class R32bHealthHeader(AbstractPipeline[R32bParams]):
    name = "e2e_r32b_health_header"

    def define_jobs(self, runtime_params: R32bParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R32bParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32bParams) -> Any:
        return api_destination(
            url=gap_url(runtime_params.get("run", "x"), "health"),
            body={"records": records},
            headers={"X-R32b-Key": f"key\n{runtime_params.get('hidden', '')}"},
            retry_config=NO_RETRY,
        )


# ---------------------------------------------------------------------------
# A timeout (an error with no message) names its type
# ---------------------------------------------------------------------------


class R32bTimeout(AbstractPipeline[R32bParams]):
    name = "e2e_r32b_timeout"

    def define_jobs(self, runtime_params: R32bParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R32bParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32bParams) -> Any:
        run = runtime_params.get("run", "x")
        return each_record(
            api_destination(
                url=f"{MOCK_BASE}/items/{run}/{{id}}?delay_ms=3000",
                timeout=0.5,
                health_check_enabled=False,
                retry_config=NO_RETRY,
            )
        )


# ---------------------------------------------------------------------------
# id_based_api_source: a header httpx refuses; an unknown auth_type
# ---------------------------------------------------------------------------


class R32bSourceHeader(AbstractPipeline[R32bParams]):
    name = "e2e_r32b_source_header"

    def define_source(self, runtime_params: R32bParams) -> Any:
        base = f"{MOCK_BASE}/gaps/{runtime_params.get('run', 'x')}"
        if runtime_params.get("scenario") == "auth":
            return id_based_api_source(
                base_url=base,
                endpoint_template="/src{id}",
                ids=[1],
                auth_type="digest",
                auth_token="r32b-token",
                health_check_enabled=False,
            )
        return id_based_api_source(
            base_url=base,
            endpoint_template="/src{id}",
            ids=[1],
            headers={"X-R32b-Key": f"key\n{runtime_params.get('hidden', '')}"},
            health_check_enabled=False,
        )

    def define_transformations(self, records: List[Any], runtime_params: R32bParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32bParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "src")


# ---------------------------------------------------------------------------
# kafka_destination: a retry sends only what the failed attempt did not get acknowledged
# ---------------------------------------------------------------------------


class R32bKafkaResume(AbstractPipeline[R32bParams]):
    name = "e2e_r32b_kafka_resume"

    def define_jobs(self, runtime_params: R32bParams) -> Any:
        run = runtime_params.get("run", "x")
        yield job(
            [
                {"run": run, "n": 0},
                {"run": run, "n": 1},
                {"run": run, "n": 2, "pad": "x" * 20_000},
            ]
        )

    def define_transformations(self, records: List[Any], runtime_params: R32bParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32bParams) -> Any:
        return kafka_destination(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            topic=RESUME_TOPIC,
            retry_config=THREE_ATTEMPTS,
            max_request_size=4096,
        )


# ---------------------------------------------------------------------------
# A per-record API send lets the requests in flight finish after a failure
# ---------------------------------------------------------------------------


@destination("e2e_r32b_four_at_a_time", per_record=True, concurrency=4)
def e2e_r32b_four_at_a_time(record: Dict[str, Any], runtime_params: R32bParams) -> BaseDestination:
    run = runtime_params.get("run", "x")
    return api_destination(
        url=f"{MOCK_BASE}/items/{run}/{{id}}?delay_ms=1500&fail_id=0",
        health_check_enabled=False,
        retry_config=TWO_ATTEMPTS,
    )


class R32bInFlight(AbstractPipeline[R32bParams]):
    name = "e2e_r32b_in_flight"

    def define_jobs(self, runtime_params: R32bParams) -> Any:
        yield job([{"id": i} for i in range(12)])

    def define_transformations(self, records: List[Any], runtime_params: R32bParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32bParams) -> Any:
        return e2e_r32b_four_at_a_time


# ---------------------------------------------------------------------------
# A RecordDestination whose instance sets concurrency 0
# ---------------------------------------------------------------------------


class E2ER32bBadRouter(RecordDestination):
    name = "e2e_r32b_bad_router"

    def __init__(self) -> None:
        # On the instance, before the base class builds the job's request budget from
        # it: the class-definition check never sees it.
        setattr(self, "concurrency", 0)
        super().__init__()

    def destination_for_record(self, record: Any, runtime_params: Any) -> Any:
        return gap_request(runtime_params.get("run", "x"), "badrouter")


class R32bBadRouter(AbstractPipeline[R32bParams]):
    name = "e2e_r32b_bad_router"

    def define_jobs(self, runtime_params: R32bParams) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: R32bParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: R32bParams) -> Any:
        return E2ER32bBadRouter()


# ---------------------------------------------------------------------------
# A failed job's log lines without the URL password
# ---------------------------------------------------------------------------


def _connect_error(dsn: str) -> str:
    """Built here, not on the line that raises: a traceback quotes that line."""
    return f"could not connect to {dsn}"


@transformation("e2e_r32b_connect")
def e2e_r32b_connect(records: List[Dict[str, Any]], runtime_params: R32bParams) -> List[Any]:
    raise RuntimeError(_connect_error(runtime_params.get("dsn", "")))


class R32bUrlError(AbstractPipeline[R32bParams]):
    name = "e2e_r32b_url_error"

    def define_jobs(self, runtime_params: R32bParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: R32bParams) -> Any:
        return [e2e_r32b_connect]

    def define_destination(self, records: List[Any], runtime_params: R32bParams) -> Any:
        return gap_destination(runtime_params.get("run", "x"), "urlerror")
