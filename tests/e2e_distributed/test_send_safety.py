"""A worker does not lose, repeat or misplace records when a send goes wrong.

Pipelines: ``pipelines/dist_send_safety_pipelines.py``. The sink is told how to answer
(``sink/server.py``) and its ledger shows what arrived.

1. a 200 whose body is cut off or never ends counts as written: every record arrives once;
2. many records of a job failing once each do not fail it, and each is retried no sooner
   than ``min_wait_seconds``, though the sink says ``Retry-After: 0``;
3. a cookie one record's answer sets is not sent with another record, on the client that a
   worker's jobs share;
4. a record that cannot be sent fails its job before any record of it is;
5. a URL whose host is a placeholder passes the worker's health check and is sent;
6. a Kafka message over ``max_request_size`` fails the job at once.
"""

from typing import Any, Callable, Dict

import pytest

from tests.e2e_distributed.helpers import Manager, Sink, assert_exactly_once

Params = Callable[..., Dict[str, Any]]


def _run(manager: Manager, pipeline: str, params: Dict[str, Any], state: str) -> Any:
    """The jobs of a run that ended in ``state``."""
    execution = manager.run(pipeline, params)
    stats = manager.wait(execution, timeout=180)
    assert stats["state"] == state, (stats, manager.errors(execution))
    return manager.jobs(execution)


@pytest.mark.parametrize("answer", ["cut", "trickle"])
def test_a_200_whose_body_cannot_be_read_is_written_once_on_a_worker(
    manager: Manager, sink: Sink, channel: str, params: Params, answer: str
) -> None:
    sink.rules(channel, record_answer=answer)

    jobs = _run(manager, "dist_safety_api", params(jobs=3, timeout=1.0), "completed")

    # Each record was written three times, then the job failed; a trickling body held the
    # worker for as long as it lasted.
    assert_exactly_once(sink, channel, range(15))
    assert all("step_retries" not in (j["stats"] or {}) for j in jobs), jobs


def test_one_off_errors_of_many_records_do_not_fail_a_workers_job(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    failing = list(range(0, 80, 5))
    sink.rules(channel, record_fail_once_ids=failing, record_retry_after=0)

    jobs = _run(manager, "dist_safety_api", params(jobs=2, size=40), "completed")

    assert_exactly_once(sink, channel, range(80))
    for job in jobs:  # eight of each job's forty failed once: three attempts were not enough
        assert job["stats"]["step_retries"] == {"destination:ApiDestination": 8}, job
    batches = sink.batches(channel)
    arrived = dict(zip(sink.ids(channel), (b["at"] for b in batches)))
    # Job 0's failed ids come at least min_wait_seconds (0.5) after its first arrivals.
    first = min(arrived[i] for i in range(40))
    assert min(arrived[i] for i in failing if i < 40) - first > 0.3, arrived


def test_a_cookie_is_not_sent_with_another_record_on_a_worker(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    sink.rules(channel, record_set_cookie=True)

    _run(manager, "dist_safety_api", params(jobs=6, size=30), "completed")

    assert_exactly_once(sink, channel, range(180))
    sent = [b["meta"]["cookie"] for b in sink.batches(channel)]
    assert len(sent) == 180 and set(sent) == {None}, sent


@pytest.mark.parametrize(
    "spoil, message",
    [
        ("not_json", "record 5 of 5 is not JSON serializable: a set value"),
        ("dots", "url path segment {id} is '..' on record 5 of 5"),
    ],
)
def test_a_record_that_cannot_be_sent_stops_a_workers_job_before_any_is(
    manager: Manager, sink: Sink, channel: str, params: Params, spoil: str, message: str
) -> None:
    (job,) = _run(manager, "dist_safety_api", params(spoil=spoil), "failed")

    assert message in (job["error_message"] or ""), job
    assert sink.ids(channel) == []


def test_a_host_filled_from_the_record_is_sent_by_a_worker(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    # "Destination health check failed": it probed a host named "{host}".
    _run(manager, "dist_safety_api", params(host_field=True), "completed")

    assert_exactly_once(sink, channel, range(5))


def test_a_kafka_message_too_large_is_not_retried_on_a_worker(
    manager: Manager, params: Params
) -> None:
    (job,) = _run(manager, "dist_safety_kafka", params(), "failed")

    message = job["error_message"] or ""
    assert "record 3 of 4 is" in message and "over max_request_size (4096)" in message, job
    stats: Dict[str, Any] = job["stats"] or {}
    assert stats["error_type"] == "PermanentDestinationError", stats
    assert "step_retries" not in stats, stats
