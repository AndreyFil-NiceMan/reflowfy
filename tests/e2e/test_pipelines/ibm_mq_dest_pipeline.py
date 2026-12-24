"""
IBM MQ destination: one job of ``count`` records to one queue.

``scenario`` picks the connection and the message properties:

- ``static``: the channel without TLS; properties with ``{field}`` placeholders;
- ``tls``: the channel that asks for a client certificate; properties from a function;
- ``bare``: no properties, ``value_field="payload"``, not persistent;
- ``missing``: a placeholder naming a field no record has;
- ``not_json`` / ``large``: the last record cannot be JSON / is over the queue's MAXMSGL;
- ``bad_queue`` / ``bad_password``: refused by the queue manager.

Duplicate records are not sent again, so ``/retry-failed`` sends only what is missing.
The test reads the queue (``tests/e2e/ibm_mq_queue.py``).
"""

import base64
import os
import tempfile
from typing import Any, Dict, Iterable, Literal, Tuple

from typing_extensions import Annotated, NotRequired, Required, override

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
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
                "static", "tls", "bare", "missing", "not_json", "large", "bad_queue", "bad_password"
            ]
        ],
        Param("What the destination is given", default="static"),
    ]
    queue: Annotated[NotRequired[str], Param("Target queue", default="DEV.REFLOWFY.E2E")]
    count: Annotated[NotRequired[int], Param("Records of the job", default=20)]
    attempts: Annotated[NotRequired[int], Param("Attempts to send", default=1)]


def _client_certificate() -> str:
    """The key repository of the ``tls`` scenario, made by ``scripts/e2e_lib.sh``."""
    path = os.path.join(tempfile.gettempdir(), "e2e-ibm-mq-client.p12")
    with open(path, "wb") as file:
        file.write(base64.b64decode(os.environ["E2E_IBM_MQ_CLIENT_P12"]))
    return path


def _function_properties(record: Record) -> Dict[str, Any]:
    return {"parity": "odd" if record["id"] % 2 else "even", "left_out": None}


def _identity(record: Record, runtime_params: IBMMQParams) -> Tuple[str, int]:
    return record["run"], record["id"]


@transformation("ibm_mq_spoil_last")
def ibm_mq_spoil_last(records: Records, runtime_params: IBMMQParams) -> Records:
    bad = {"not_json": {"a set"}, "large": "x" * 3000}.get(runtime_params.get("scenario", ""))
    return records if bad is None else [*records[:-1], {**records[-1], "payload": bad}]


class E2EIBMMQPipeline(AbstractPipeline[IBMMQParams]):
    """E2E pipeline for ``ibm_mq_destination``."""

    name = "e2e_ibm_mq_test"
    enable_duplicate_records = False
    dedup_key = staticmethod(_identity)

    @override
    def define_jobs(self, runtime_params: IBMMQParams) -> Iterable[Any]:
        yield job(
            [
                {"run": runtime_params["run"], "id": i, "payload": {"n": i}}
                for i in range(1, runtime_params.get("count", 20) + 1)
            ]
        )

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
            "channel": "DEV.REFLOWFY.PLAIN",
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
        return ibm_mq_destination(
            queue_manager="QM1",
            conn_name=CONN_NAME,
            queue=queue,
            username="app",
            retry_config=RetryConfig(
                max_attempts=runtime_params.get("attempts", 1),
                min_wait_seconds=0.5,
                max_wait_seconds=1,
            ),
            **settings,
        )
