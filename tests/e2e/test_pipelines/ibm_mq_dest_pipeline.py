"""
IBM MQ destination: ``e2e_ibm_mq_test`` sends one job of ``count`` records to one queue.

``scenario`` picks the connection and the message properties:

- ``static``: the channel without TLS; properties with ``{field}`` placeholders;
- ``tls``: the channel that asks for a client certificate; properties from a function;
- ``bare``: no properties, ``value_field="payload"``, not persistent;
- ``missing``: a placeholder naming a field no record has;
- ``not_json`` / ``large``: the last record cannot be JSON / is over the queue's MAXMSGL;
- ``bad_queue`` / ``bad_password``: refused by the queue manager;
- ``bad_settings``: refused when the destination is built, whatever ``settings`` says;
- ``bad_function``: the properties function ``function`` (``BAD_FUNCTIONS``);
- ``idle``: two jobs, the second long after the first, on a channel that closes idle
  connections;
- ``silent``: a server that accepts the connection and never answers.

``e2e_ibm_mq_stopped`` sends to two queues, and is stopped half way by a destination beside them.

Duplicate records are not sent again, so ``/retry-failed`` sends only what is missing.
The test reads the queue (``tests/e2e/ibm_mq_queue.py``).
"""

import asyncio
import base64
import os
import socket
import tempfile
import threading
import time
from typing import Any, Callable, Dict, Iterable, List, Literal, Optional, Tuple

from typing_extensions import Annotated, NotRequired, Required, override

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    Destinations,
    DestinationError,
    Param,
    Record,
    Records,
    RetryConfig,
    RuntimeParams,
    Transformations,
    ibm_mq_destination,
    job,
    transformation,
)

CONN_NAME = os.getenv("E2E_IBM_MQ_CONN_NAME", "localhost(1415)")


class IBMMQParams(RuntimeParams, total=False):
    """Parameters for :class:`E2EIBMMQPipeline`."""

    run: Annotated[Required[str], Param("Stamped on every record, so a test finds its own")]
    scenario: Annotated[
        NotRequired[
            Literal[
                "static",
                "tls",
                "bare",
                "missing",
                "not_json",
                "large",
                "bad_queue",
                "bad_password",
                "bad_settings",
                "bad_function",
                "idle",
                "silent",
            ]
        ],
        Param("What the destination is given", default="static"),
    ]
    queue: Annotated[NotRequired[str], Param("Target queue", default="DEV.REFLOWFY.E2E")]
    count: Annotated[NotRequired[int], Param("Records of the job", default=20)]
    attempts: Annotated[NotRequired[int], Param("Attempts to send", default=1)]
    settings: Annotated[NotRequired[Dict[str, Any]], Param("Over the scenario's", default={})]
    function: Annotated[NotRequired[str], Param("Which of BAD_FUNCTIONS", default="")]


def _client_certificate() -> str:
    """The key repository of the ``tls`` scenario, made by ``scripts/e2e_lib.sh``."""
    path = os.path.join(tempfile.gettempdir(), "e2e-ibm-mq-client.p12")
    with open(path, "wb") as file:
        file.write(base64.b64decode(os.environ["E2E_IBM_MQ_CLIENT_P12"]))
    return path


def _function_properties(record: Record) -> Dict[str, Any]:
    return {"parity": "odd" if record["id"] % 2 else "even", "left_out": None}


def _no_function_result(record: Record) -> Any:
    raise KeyError("tenant")


BAD_FUNCTIONS: Dict[str, Callable[[Record], Any]] = {
    "raises": _no_function_result,
    "list": lambda record: [record["id"]],
    "number": lambda record: {"id": record["id"]},
    "text": lambda record: {"name": "\ud800"},
}


def _silent_server() -> str:
    """The address of a server that accepts connections and says nothing, for a minute."""
    server = socket.create_server(("127.0.0.1", 0))
    threading.Timer(60, server.close).start()
    return f"127.0.0.1({server.getsockname()[1]})"


def _identity(record: Record, runtime_params: IBMMQParams) -> Tuple[str, int]:
    return record["run"], record["id"]


def _records(runtime_params: IBMMQParams) -> List[Record]:
    return [
        {"run": runtime_params["run"], "id": i, "payload": {"n": i}}
        for i in range(1, runtime_params.get("count", 20) + 1)
    ]


@transformation("ibm_mq_spoil_last")
def ibm_mq_spoil_last(records: Records, runtime_params: IBMMQParams) -> Records:
    if runtime_params.get("scenario") == "idle" and records[0]["id"] > 1:
        time.sleep(4)  # the first job's connection is closed meanwhile
    bad = {"not_json": {"a set"}, "large": "x" * 3000}.get(runtime_params.get("scenario", ""))
    return records if bad is None else [*records[:-1], {**records[-1], "payload": bad}]


class E2EIBMMQPipeline(AbstractPipeline[IBMMQParams]):
    """E2E pipeline for ``ibm_mq_destination``."""

    name = "e2e_ibm_mq_test"
    enable_duplicate_records = False
    dedup_key = staticmethod(_identity)

    @override
    def define_jobs(self, runtime_params: IBMMQParams) -> Iterable[Any]:
        records = _records(runtime_params)
        if runtime_params.get("scenario") == "idle":
            yield job(records[:10])
            yield job(records[10:])
        else:
            yield job(records)

    @override
    def define_transformations(
        self, records: Records, runtime_params: IBMMQParams
    ) -> Transformations:
        return [ibm_mq_spoil_last()]

    @override
    def define_destination(self, records: Records, runtime_params: IBMMQParams) -> BaseDestination:
        scenario = runtime_params.get("scenario", "static")
        queue = runtime_params.get("queue", "DEV.REFLOWFY.E2E")
        settings: Dict[str, Any] = {
            "queue_manager": "QM1",
            "conn_name": CONN_NAME,
            "channel": "DEV.REFLOWFY.PLAIN",
            "username": "app",
            "password": "passw0rd",
            "properties": {"source": "reflowfy-e2e", "run": "{run}", "record_id": "{id}"},
        }
        if scenario == "tls":
            settings |= {
                "channel": "DEV.APP.SVRCONN",
                "cipher_spec": "ANY_TLS12_OR_HIGHER",
                "key_repository": _client_certificate(),
                "key_repository_password": "e2e-trust",
                "certificate_label": "reflowfy",
                "properties": _function_properties,
            }
        elif scenario == "bare":
            settings |= {"properties": None, "value_field": "payload", "persistent": False}
        elif scenario == "missing":
            settings["properties"] = {"tenant": "{tenant_id}"}
        elif scenario == "bad_queue":
            queue = "DEV.NOT.DEFINED"
        elif scenario == "bad_password":
            settings["password"] = "wrong"
        elif scenario == "bad_function":
            settings["properties"] = BAD_FUNCTIONS[runtime_params.get("function", "")]
        elif scenario == "idle":
            settings["channel"] = "DEV.REFLOWFY.IDLE"
            if records[0]["id"] > 1:  # another queue: the first one's check is still good
                queue = "DEV.REFLOWFY.E2E.SECOND"
        elif scenario == "silent":
            settings["conn_name"] = _silent_server()
        settings |= {"queue": queue, **runtime_params.get("settings", {})}
        return ibm_mq_destination(
            retry_config=RetryConfig(
                max_attempts=runtime_params.get("attempts", 1),
                min_wait_seconds=0.5,
                max_wait_seconds=1,
            ),
            **settings,
        )


class StopsTheJob(BaseDestination):
    """Fails once the first unit is on a queue, while the next ones are being written: the
    sends beside it are cancelled. The second time it lets the job finish."""

    under_way: Dict[str, threading.Event] = {}  # local mode: one process runs the job and its retry

    def __init__(self, run: str):
        super().__init__({"run": run}, RetryConfig(max_attempts=1))

    @override
    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        if self.config["run"] in self.under_way:
            return
        started = self.under_way[self.config["run"]] = threading.Event()
        while not started.is_set():
            await asyncio.sleep(0.002)
        raise DestinationError("stops_the_job", "stopped on purpose")

    @override
    async def health_check(self) -> bool:
        return True


class E2EIBMMQStoppedPipeline(AbstractPipeline[IBMMQParams]):
    """A job stopped while two sends share one connection to the queue manager."""

    name = "e2e_ibm_mq_stopped"
    enable_duplicate_records = False
    dedup_key = staticmethod(_identity)

    @override
    def define_jobs(self, runtime_params: IBMMQParams) -> Iterable[Any]:
        yield job(_records(runtime_params))

    @override
    def define_transformations(
        self, records: Records, runtime_params: IBMMQParams
    ) -> Transformations:
        return []

    @override
    def define_destination(self, records: Records, runtime_params: IBMMQParams) -> Destinations:
        queues = [
            ibm_mq_destination(
                queue_manager="QM1",
                conn_name=CONN_NAME,
                channel="DEV.REFLOWFY.PLAIN",
                queue=queue,
                username="app",
                password="passw0rd",
            )
            for queue in ("DEV.REFLOWFY.E2E", "DEV.REFLOWFY.E2E.SECOND")
        ]
        return [*queues, StopsTheJob(runtime_params["run"])]

    @override
    def on_record_sent(self, record: Any, destination: str, runtime_params: IBMMQParams) -> None:
        if destination == "IBMMQDestination" and record["id"] == 500:
            StopsTheJob.under_way[record["run"]].set()
