"""RabbitMQ for :mod:`reflowfy.testing.cassette` (used only if aio-pika is installed).

Like Kafka, AMQP is not HTTP, so nothing mocks it: a replayed test is refused a connection.
"""

import aiormq

from reflowfy.testing.cassette import Patch, refused_in_replay

# aiormq's connect, which every aio-pika connection goes through.
PATCH = Patch(
    aiormq.Connection,
    "connect",
    refused_in_replay(
        getattr(aiormq.Connection, "connect"),
        lambda connection: f"a RabbitMQ connection to {connection.url.host}:{connection.url.port}",
        "RabbitMQ",
        "broker",
    ),
)
