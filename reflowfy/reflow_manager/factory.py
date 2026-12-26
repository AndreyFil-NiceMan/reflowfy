"""Build a ReflowManager from the service's environment.

Shared by the FastAPI app and :func:`reflowfy.reflow_manager.lifecycle.run_pipeline`
(which starts executions from a lifecycle hook, outside any request).
"""

import os
from typing import Optional

from sqlalchemy.orm import Session

from reflowfy.core.kafka_settings import KafkaSettings
from reflowfy.reflow_manager.manager import ReflowManager


def execution_mode() -> str:
    """How this deployment runs jobs: ``local`` (in the manager) or ``distributed`` (Kafka).

    ``EXECUTION_MODE`` set to anything but ``local`` is ``distributed``: that is where such
    a manager has always sent its jobs.
    """
    return "local" if os.getenv("EXECUTION_MODE") == "local" else "distributed"


#: The host ``reflowfy init``'s compose file gives a local-mode stack, which has no Kafka.
PLACEHOLDER_KAFKA_HOST = "ignored"


def distributed_unavailable(mode: Optional[str]) -> Optional[str]:
    """Why a run in ``mode`` (None: ``EXECUTION_MODE``) cannot use Kafka here, or None.

    A local-mode stack's ``KAFKA_BOOTSTRAP_SERVERS`` is the placeholder ``ignored:9092``:
    a distributed run was accepted (202) there and then failed with a bare
    ``KafkaConnectionError: Unable to bootstrap from [('ignored', 9092, …)]``.
    """
    if (mode or execution_mode()) != "distributed":
        return None
    servers = KafkaSettings.from_env().bootstrap_servers
    hosts = {server.strip().rsplit(":", 1)[0] for server in servers.split(",") if server.strip()}
    if hosts != {PLACEHOLDER_KAFKA_HOST}:
        return None
    return (
        "mode=distributed needs Kafka, and this manager has none "
        f"(KAFKA_BOOTSTRAP_SERVERS is the local stack's placeholder "
        f"'{servers}'): run with mode=local, or set "
        "KAFKA_BOOTSTRAP_SERVERS and start workers"
    )


def make_manager(db: Session, mode: Optional[str] = None) -> ReflowManager:
    """A ReflowManager on ``db`` from environment config, optionally overriding the mode."""
    return ReflowManager(
        db, execution_mode=mode or execution_mode(), kafka=KafkaSettings.from_env()
    )
