"""``ibm_mq_destination`` over Kafka and real workers, to a real queue manager.

Pipeline: ``pipelines/dist_ibm_mq_pipelines.py``. The queue is read over MQ's REST API
(``tests/e2e/ibm_mq_queue.py``).

1. jobs of several workers write to one queue: every record arrives once, each job's in
   order, with its properties;
2. a queue that is full fails the job with whole units of work written, and
   ``/retry-failed`` sends the rest, on whichever worker takes it.
"""

from typing import Dict, Iterator, List

import pytest

from tests.e2e.ibm_mq_queue import Queue
from tests.e2e_distributed.helpers import TERMINAL, Manager


@pytest.fixture
def queue(request: pytest.FixtureRequest) -> Iterator[Queue]:
    opened = Queue(request.param)
    opened.take_all()  # what an earlier run left
    yield opened
    opened.close()


@pytest.mark.parametrize("queue", ["DEV.REFLOWFY.DIST"], indirect=True)
def test_jobs_of_several_workers_deliver_every_record_once(
    manager: Manager, channel: str, queue: Queue
) -> None:
    execution = manager.run(
        "dist_ibm_mq", {"run": channel, "queue": "DEV.REFLOWFY.DIST", "jobs": 12, "size": 100}
    )

    messages = queue.take_until(lambda: manager.stats(execution)["state"] in TERMINAL)

    assert manager.stats(execution)["state"] == "completed", manager.errors(execution)
    assert sorted(m.body["id"] for m in messages) == list(range(1200))
    by_job: Dict[int, List[int]] = {}
    for message in messages:
        assert message.properties == {"run": channel, "record_id": str(message.body["id"])}
        assert message.persistent
        by_job.setdefault(message.body["job"], []).append(message.body["id"])
    assert all(ids == sorted(ids) for ids in by_job.values()), by_job


@pytest.mark.parametrize("queue", ["DEV.REFLOWFY.DIST.SMALL"], indirect=True)
def test_a_full_queue_fails_the_job_and_the_retry_sends_the_rest(
    manager: Manager, channel: str, queue: Queue
) -> None:
    execution = manager.run(
        "dist_ibm_mq", {"run": channel, "queue": "DEV.REFLOWFY.DIST.SMALL", "size": 1100}
    )
    assert manager.wait(execution)["state"] == "failed"
    (job,) = manager.jobs(execution)
    assert "records 501-1000 of 1100 not written: MQRC_Q_FULL (2053)" in job["error_message"], job
    assert [m.body["id"] for m in queue.take_all()] == list(range(500))

    assert manager.post(f"/executions/{execution}/retry-failed").status_code == 200

    messages = queue.take_until(lambda: manager.stats(execution)["state"] in TERMINAL)
    assert manager.stats(execution)["state"] == "completed", manager.errors(execution)
    assert [m.body["id"] for m in messages] == list(range(500, 1100))
