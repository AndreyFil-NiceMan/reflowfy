"""RabbitMQ for :mod:`reflowfy.testing.cassette` (used only if aio-pika is installed).

Like Kafka, AMQP is not HTTP, so nothing mocks it: in replay mode a connection is refused
like an unmocked request, else a test of ``destination="real"`` would write to the real
queue without ``allow_network=True``.
"""

from typing import Any

import aiormq

_original_connect: Any = getattr(aiormq.Connection, "connect")


async def _connect(self: Any, *args: Any, **kwargs: Any) -> Any:
    """aiormq's connect, which every aio-pika connection goes through."""
    from reflowfy.testing.cassette import current_session

    session = current_session()
    if session is not None and session.mode == "replay":
        raise session.refuse(
            f"a RabbitMQ connection to {self.url.host}:{self.url.port}",
            "RabbitMQ is not mocked: leave the destination as the capture, or pass "
            "allow_network=True to send to the real broker.",
        )
    return await _original_connect(self, *args, **kwargs)


def install() -> None:
    setattr(aiormq.Connection, "connect", _connect)


def uninstall() -> None:
    setattr(aiormq.Connection, "connect", _original_connect)
