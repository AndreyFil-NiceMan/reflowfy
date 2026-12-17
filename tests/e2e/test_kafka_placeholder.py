"""A distributed run on a manager whose Kafka is the local scaffold's placeholder.

``reflowfy init``'s local stack sets ``KAFKA_BOOTSTRAP_SERVERS: 'ignored:9092'``. A run
asking for ``mode=distributed`` there used to be accepted (202) and fail seconds later with
a bare ``KafkaConnectionError``. The manager's own app, started on that environment against
this stack's Postgres (``placeholder_kafka_manager.py``), now answers 422 saying what to do,
logs ``run_refused_no_kafka`` and writes no execution. (A local run on that stack is still
accepted: ``tests/unit/test_manager_app_routes.py``; running one here would leave a
half-driven execution in the shared database when the subprocess exits.)
"""

import uuid

from tests.e2e.conftest import SQL_CONNECTION_URL
from tests.e2e.placeholder_kafka_manager import events, run_on_placeholder_kafka


def test_a_distributed_run_on_the_placeholder_kafka_is_refused_with_a_422_and_a_log() -> None:
    execution_id = str(uuid.uuid4())

    result = run_on_placeholder_kafka(SQL_CONNECTION_URL, execution_id, "distributed")

    assert result["status"] == 422, result
    assert "mode=local" in result["detail"], result
    assert "ignored:9092" in result["detail"], result
    assert result["rows"] == 0, result
    assert len(events(result)) == 1, result["logs"]


def test_the_managers_own_distributed_mode_on_the_placeholder_kafka_is_refused_too() -> None:
    execution_id = str(uuid.uuid4())

    result = run_on_placeholder_kafka(
        SQL_CONNECTION_URL, execution_id, "default", execution_mode="distributed"
    )

    assert result["status"] == 422, result
    assert result["rows"] == 0, result
    assert len(events(result)) == 1, result["logs"]
