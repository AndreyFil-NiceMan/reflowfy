"""Build a ReflowManager from the service's environment.

Shared by the FastAPI app and :func:`reflowfy.reflow_manager.lifecycle.run_pipeline`
(which starts executions from a lifecycle hook, outside any request).
"""

import os
from typing import Any, Dict, Optional

from sqlalchemy.orm import Session

from reflowfy.core.kafka_settings import KafkaSettings
from reflowfy.reflow_manager.manager import ReflowManager


def execution_mode() -> str:
    """How this deployment runs jobs: ``local`` (in the manager) or ``distributed`` (Kafka).

    ``EXECUTION_MODE`` set to anything but ``local`` is ``distributed``: that is where such
    a manager has always sent its jobs.
    """
    return "local" if os.getenv("EXECUTION_MODE") == "local" else "distributed"


def manager_config_from_env() -> Dict[str, Any]:
    """Kafka/execution configuration from environment variables (including SASL)."""
    kafka = KafkaSettings.from_env()
    return {
        "kafka_bootstrap_servers": kafka.bootstrap_servers,
        "kafka_topic": kafka.topic,
        "execution_mode": execution_mode(),
        "kafka_security_protocol": kafka.security_protocol,
        "kafka_sasl_mechanism": kafka.sasl_mechanism,
        "kafka_sasl_username": kafka.sasl_username,
        "kafka_sasl_password": kafka.sasl_password,
    }


#: The host ``reflowfy init``'s compose file gives a local-mode stack, which has no Kafka.
PLACEHOLDER_KAFKA_HOST = "ignored"


def distributed_unavailable(mode: Optional[str]) -> Optional[str]:
    """Why a run in ``mode`` (None: ``EXECUTION_MODE``) cannot use Kafka here, or None.

    A local-mode stack's ``KAFKA_BOOTSTRAP_SERVERS`` is the placeholder ``ignored:9092``:
    a distributed run was accepted (202) there and then failed with a bare
    ``KafkaConnectionError: Unable to bootstrap from [('ignored', 9092, …)]``.
    """
    config = manager_config_from_env()
    if (mode or config["execution_mode"]) != "distributed":
        return None
    hosts = {
        server.strip().rsplit(":", 1)[0]
        for server in str(config["kafka_bootstrap_servers"]).split(",")
        if server.strip()
    }
    if hosts != {PLACEHOLDER_KAFKA_HOST}:
        return None
    return (
        "mode=distributed needs Kafka, and this manager has none "
        f"(KAFKA_BOOTSTRAP_SERVERS is the local stack's placeholder "
        f"'{config['kafka_bootstrap_servers']}'): run with mode=local, or set "
        "KAFKA_BOOTSTRAP_SERVERS and start workers"
    )


def make_manager(db: Session, mode: Optional[str] = None) -> ReflowManager:
    """A ReflowManager on ``db`` from environment config, optionally overriding the mode."""
    config = manager_config_from_env()
    if mode:
        config["execution_mode"] = mode
    return ReflowManager(db_session=db, **config)
