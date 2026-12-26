"""How every Reflowfy Kafka client connects: the job topic's consumer and producer, and
``kafka_destination``.

One function builds the aiokafka connection arguments, so the worker, the manager's
dispatcher and user destinations cannot disagree about TLS or SASL again: the
dispatcher and the worker used to drop ``security_protocol`` on a TLS-only cluster
(connecting in plaintext) and passed no ``ssl_context`` for ``SASL_SSL``, which
aiokafka rejects, while the destination handled both.
"""

import os
import ssl
from dataclasses import dataclass, field
from functools import lru_cache
from typing import Any, Dict, List, Optional, Union

DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092"
DEFAULT_JOB_TOPIC = "reflow.jobs"
DEFAULT_WORKER_GROUP = "reflowfy-workers"
DEFAULT_SASL_PROTOCOL = "SASL_PLAINTEXT"
DEFAULT_SASL_MECHANISM = "SCRAM-SHA-256"
TLS_PROTOCOLS = ("SSL", "SASL_SSL")


@lru_cache(maxsize=8)
def _default_ssl_context(cert_file: Optional[str], cert_dir: Optional[str]) -> ssl.SSLContext:
    """The system CAs, loaded once per process and CA setting (what OpenSSL reads from the
    environment). Clients are pooled by their arguments, a context being itself: a new one
    per client meant two new producers for every job, each open until it was idle."""
    return ssl.create_default_context()


def split_brokers(servers: Union[str, List[str]]) -> Union[str, List[str]]:
    """The addresses of a comma-separated list; one address, or a list, as it is."""
    if isinstance(servers, str) and "," in servers:
        return [s.strip() for s in servers.split(",") if s.strip()]
    return servers


def max_poll_interval_ms() -> int:
    """How long a worker may spend on one message (``KAFKA_MAX_POLL_INTERVAL_MS``).

    A job is processed inline between polls, so one big job must fit in this window or the
    broker evicts the worker from the group. Kafka's default of 5 min is too short."""
    return int(os.getenv("KAFKA_MAX_POLL_INTERVAL_MS", "3600000"))


def connection_kwargs(
    bootstrap_servers: Any,
    security_protocol: Optional[str] = None,
    sasl_mechanism: Optional[str] = None,
    sasl_username: Optional[str] = None,
    sasl_password: Optional[str] = None,
    ssl_context: Optional[ssl.SSLContext] = None,
) -> Dict[str, Any]:
    """The aiokafka arguments for reaching a cluster (producer, consumer or admin client).

    - SASL credentials: ``security_protocol`` (default ``SASL_PLAINTEXT``) and
      ``sasl_mechanism`` (default ``SCRAM-SHA-256``) with them.
    - No credentials but a protocol (TLS without SASL): the protocol is kept; dropping
      it would silently connect in plaintext.
    - Only one of the user name and the password raises ``ValueError``.
    - ``SSL`` / ``SASL_SSL``: aiokafka requires an explicit context, so the system CAs
      are used unless ``ssl_context`` is given.
    """
    if bool(sasl_username) != bool(sasl_password):
        # An unset variable: it connected without credentials.
        given, missing = ("name", "password") if sasl_username else ("password", "name")
        raise ValueError(
            f"the SASL user {given} for Kafka is set but the {missing} is empty: the "
            "connection would go without credentials"
        )
    kwargs: Dict[str, Any] = {"bootstrap_servers": split_brokers(bootstrap_servers)}
    if sasl_username and sasl_password:
        kwargs.update(
            security_protocol=security_protocol or DEFAULT_SASL_PROTOCOL,
            sasl_mechanism=sasl_mechanism or DEFAULT_SASL_MECHANISM,
            sasl_plain_username=sasl_username,
            sasl_plain_password=sasl_password,
        )
    elif security_protocol:
        kwargs["security_protocol"] = security_protocol
    if kwargs.get("security_protocol") in TLS_PROTOCOLS:
        kwargs["ssl_context"] = ssl_context or _default_ssl_context(
            os.getenv("SSL_CERT_FILE"), os.getenv("SSL_CERT_DIR")
        )
    return kwargs


@dataclass(frozen=True)
class KafkaSettings:
    """The services' own Kafka connection (the job topic), read from the environment."""

    bootstrap_servers: str = DEFAULT_BOOTSTRAP_SERVERS
    topic: str = DEFAULT_JOB_TOPIC
    group_id: str = DEFAULT_WORKER_GROUP
    security_protocol: Optional[str] = None
    sasl_mechanism: Optional[str] = None
    sasl_username: Optional[str] = None
    sasl_password: Optional[str] = field(default=None, repr=False)

    @classmethod
    def from_env(cls) -> "KafkaSettings":
        """``KAFKA_BOOTSTRAP_SERVERS``, ``KAFKA_TOPIC``, ``KAFKA_GROUP_ID`` and the SASL
        variables ``KAFKA_SECURITY_PROTOCOL`` / ``_SASL_MECHANISM`` / ``_SASL_USERNAME`` /
        ``_SASL_PASSWORD`` (set by the Helm chart)."""
        return cls(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS),
            topic=os.getenv("KAFKA_TOPIC", DEFAULT_JOB_TOPIC),
            group_id=os.getenv("KAFKA_GROUP_ID", DEFAULT_WORKER_GROUP),
            security_protocol=os.getenv("KAFKA_SECURITY_PROTOCOL"),
            sasl_mechanism=os.getenv("KAFKA_SASL_MECHANISM"),
            sasl_username=os.getenv("KAFKA_SASL_USERNAME"),
            sasl_password=os.getenv("KAFKA_SASL_PASSWORD"),
        )

    @property
    def uses_sasl(self) -> bool:
        return bool(self.sasl_username and self.sasl_password)

    def connection_kwargs(self) -> Dict[str, Any]:
        """The aiokafka arguments for these settings (:func:`connection_kwargs`)."""
        return connection_kwargs(
            self.bootstrap_servers,
            security_protocol=self.security_protocol,
            sasl_mechanism=self.sasl_mechanism,
            sasl_username=self.sasl_username,
            sasl_password=self.sasl_password,
        )

    def describe_auth(self) -> str:
        """``SASL_SSL / SCRAM-SHA-512``, ``SSL`` or ``PLAINTEXT``: for a startup log line."""
        if self.uses_sasl:
            protocol = self.security_protocol or DEFAULT_SASL_PROTOCOL
            return f"{protocol} / {self.sasl_mechanism or DEFAULT_SASL_MECHANISM}"
        return self.security_protocol or "PLAINTEXT"
