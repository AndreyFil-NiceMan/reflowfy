"""A distributed run on a manager whose Kafka is the scaffold's placeholder, beside the
deployment's own manager, whose Kafka is real.

The deployment accepts ``mode=distributed`` and its workers deliver the run; the manager's
own app started on the local scaffold's ``KAFKA_BOOTSTRAP_SERVERS: 'ignored:9092'``
against the deployment's Postgres (``tests/e2e/placeholder_kafka_manager.py``) refuses the
same request with a 422 and ``run_refused_no_kafka``, and writes no execution.
"""

import os
import uuid

import httpx

from tests.e2e.placeholder_kafka_manager import events, run_on_placeholder_kafka
from tests.e2e_distributed.conftest import MANAGER_URL

DATABASE_URL = os.getenv(
    "E2E_DIST_DATABASE_URL", "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)


def test_the_deployment_takes_a_distributed_run_a_placeholder_kafka_manager_refuses_it() -> None:
    # The deployment's manager has a real broker: the check lets the request through
    # (it then answers 404 for a pipeline it does not have, not 422 for Kafka).
    headers = (
        {"Authorization": f"Bearer {os.environ['REFLOWFY_API_TOKEN']}"}
        if os.getenv("REFLOWFY_API_TOKEN")
        else {}
    )
    deployed = httpx.post(
        f"{MANAGER_URL}/run",
        json={"pipeline_name": "e2e_placeholder_kafka_probe", "mode": "distributed"},
        headers=headers,
        timeout=30,
    )
    assert deployed.status_code == 404, deployed.text

    execution_id = str(uuid.uuid4())
    result = run_on_placeholder_kafka(
        DATABASE_URL, execution_id, "distributed", execution_mode="distributed"
    )

    assert result["status"] == 422, result
    assert "mode=local" in result["detail"], result
    assert result["rows"] == 0, result
    assert len(events(result)) == 1, result["logs"]
