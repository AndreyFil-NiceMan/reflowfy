"""
E2E tests for ``ibm_mq_destination`` against a real IBM MQ queue manager.

Runs ``e2e_ibm_mq_test`` and reads the queue it writes to over MQ's REST API.

Prerequisites:
    - IBM MQ on localhost:1415 / 9444 (docker-compose.e2e-infra.yml)
    - ReflowManager on localhost:8002, its image holding IBM's client library

Run:
    pytest tests/e2e/destinations/test_ibm_mq_destination.py -v
"""

import os
import time
import uuid
from typing import Any, Dict, Iterator, List

import httpx
import pytest

from reflowfy import DestinationError, ibm_mq_destination
from reflowfy.testing.cassette import Session, UnmockedCallError, activate
from tests.e2e.ibm_mq_queue import Message, Queue
from tests.e2e.polling import POLL_INTERVAL
from tests.e2e.test_record_rate_limit import _manager_events

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
PIPELINE_NAME = "e2e_ibm_mq_test"
QUEUE = "DEV.REFLOWFY.E2E"
SECOND_QUEUE = "DEV.REFLOWFY.E2E.SECOND"
SMALL_QUEUE = "DEV.REFLOWFY.E2E.SMALL"  # 700 messages of at most 2000 bytes
MAX_WAIT = 120
HALVES = [list(range(1, 11)), list(range(11, 21))]  # the records of a run of two jobs


@pytest.fixture(scope="module")
def manager() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60.0) as client:
        yield client


def _open(name: str) -> Iterator[Queue]:
    queue = Queue(name)
    queue.take_all()  # what an earlier test left
    yield queue
    queue.close()


@pytest.fixture
def queue() -> Iterator[Queue]:
    yield from _open(QUEUE)


@pytest.fixture
def small_queue() -> Iterator[Queue]:
    yield from _open(SMALL_QUEUE)


@pytest.fixture
def second_queue() -> Iterator[Queue]:
    yield from _open(SECOND_QUEUE)


def _start(manager: httpx.Client, pipeline: str = PIPELINE_NAME, **params: Any) -> str:
    params = {"run": f"ibm-mq-{uuid.uuid4().hex[:8]}", **params}
    resp = manager.post("/run", json={"pipeline_name": pipeline, "runtime_params": params})
    assert resp.status_code == 202, f"/run failed {resp.status_code}: {resp.text}"
    return str(resp.json()["execution_id"])


def _state(manager: httpx.Client, execution_id: str) -> str:
    return str(manager.get(f"/executions/{execution_id}/stats").json()["state"])


def _finished(manager: httpx.Client, execution_id: str) -> bool:
    return _state(manager, execution_id) in ("completed", "failed")


def _jobs(manager: httpx.Client, execution_id: str, state: str) -> List[Dict[str, Any]]:
    """The run's jobs, once the run has ended in ``state``."""
    deadline = time.time() + MAX_WAIT
    while time.time() < deadline and not _finished(manager, execution_id):
        time.sleep(POLL_INTERVAL)
    jobs = list(manager.get(f"/executions/{execution_id}/jobs").json())
    assert {_state(manager, execution_id), *(job["state"] for job in jobs)} == {state}, jobs
    return jobs


def _job(manager: httpx.Client, execution_id: str, state: str) -> Dict[str, Any]:
    (job,) = _jobs(manager, execution_id, state)
    return job


def _ids(messages: List[Message]) -> List[int]:
    return [m.body["id"] for m in messages]


def test_every_record_arrives_once_in_order_with_its_properties(manager, queue):
    execution = _start(manager, run="ibm-mq-static", count=620)

    job = _job(manager, execution, "completed")

    messages = queue.take_all()
    assert _ids(messages) == list(range(1, 621))
    # Exactly these: no traceparent, though the job is traced.
    assert messages[4] == Message(
        {"run": "ibm-mq-static", "id": 5, "payload": {"n": 5}},
        {"source": "réflowfy-e2e", "run": "ibm-mq-static", "record_id": "5"},
        True,
    )
    assert all(m.properties["record_id"] == str(m.body["id"]) for m in messages)
    assert job["stats"]["records_output"] == 620, job


def test_tls_with_a_client_certificate_and_a_properties_function(manager, queue):
    _job(manager, _start(manager, scenario="tls"), "completed")

    messages = queue.take_all()
    assert _ids(messages) == list(range(1, 21))
    for message in messages:
        assert message.properties == {"parity": "odd" if message.body["id"] % 2 else "even"}


def test_value_field_and_messages_that_are_not_persistent(manager, queue):
    _job(manager, _start(manager, scenario="bare", count=3), "completed")

    assert queue.take_all() == [Message({"n": n}, {}, False) for n in (1, 2, 3)]


@pytest.mark.parametrize(
    "scenario, message",
    [
        ("missing", "property 'tenant' placeholder {tenant_id} has no matching field on record 1"),
        ("not_json", "record 20 of 20 is not JSON serializable"),
        ("bad_queue", "Could not open queue 'DEV.NOT.DEFINED': MQRC_UNKNOWN_OBJECT_NAME (2085)"),
        ("bad_password", "Could not connect to queue manager 'QM1': MQRC_NOT_AUTHORIZED (2035)"),
    ],
)
def test_a_job_that_cannot_be_sent_says_why_and_writes_nothing(manager, queue, scenario, message):
    job = _job(manager, _start(manager, scenario=scenario), "failed")

    assert message in job["error_message"], job
    assert "passw0rd" not in job["error_message"] and "wrong" not in job["error_message"]
    assert queue.take_all() == []


@pytest.mark.parametrize(
    "settings, message",
    [
        ({"queue": "NOT A QUEUE"}, "queue 'NOT A QUEUE' is not a valid queue name"),
        ({"password": None}, "give username and password together"),
        ({"cipher_spec": "ANY_TLS12"}, "give cipher_spec and key_repository together"),
        ({"password": "pässword"}, "password has a character that is not ASCII"),
        ({"channel": None}, "channel must be str, got NoneType"),
        ({"channel": "NOT A CHANNEL"}, "channel 'NOT A CHANNEL' is not a valid channel name"),
        ({"conn_name": "mq:1414"}, "conn_name 'mq:1414' is not 'host(port)'"),
        ({"conn_name": []}, "conn_name is empty"),
        ({"conn_name": ["q" * 140] * 2}, "conn_name has 281 characters; MQ takes at most 264"),
        ({"conn_name": None}, "conn_name must be a str or a list of str"),
        ({"properties": {"order-id": "{id}"}}, "property name 'order-id' is not one MQ takes"),
    ],
)
def test_a_wrong_setting_fails_the_job_with_what_is_wrong(manager, settings, message):
    execution = _start(manager, scenario="bad_settings", settings=settings)

    job = _job(manager, execution, "failed")

    assert message in job["error_message"], job
    assert "pässword" not in job["error_message"]


@pytest.mark.parametrize(
    "function, message",
    [
        ("raises", "properties function failed on record 1 of 20: KeyError"),
        ("list", "properties on record 1 of 20 must be a mapping of name to str, got list"),
        ("number", "property 'id' on record 1 of 20 is int; property values must be str"),
        ("text", "property 'name' on record 1 of 20 is not valid Unicode text"),
        ("nul", "property 'name' on record 1 of 20 has a NUL character"),
    ],
)
def test_a_properties_function_that_is_wrong_writes_nothing(manager, queue, function, message):
    job = _job(manager, _start(manager, scenario="bad_function", function=function), "failed")

    assert message in job["error_message"], job
    assert queue.take_all() == []


def test_a_server_that_never_answers_fails_the_job(manager):
    job = _job(manager, _start(manager, scenario="silent"), "failed")

    assert "Could not connect to queue manager 'QM1'" in job["error_message"], job
    assert "MQRC_Q_MGR_NOT_AVAILABLE (2059)" in job["error_message"], job


def test_a_connection_closed_between_two_jobs_is_replaced(manager, queue, second_queue):
    # Cut in the second job, which fails if there was no connection to cut.
    _jobs(manager, _start(manager, scenario="dropped"), "completed")

    jobs = [_ids(queue.take_all()), _ids(second_queue.take_all())]
    assert sorted(jobs) == HALVES, jobs  # either job may have been the first


def test_a_job_stopped_half_way_leaves_whole_units_and_its_retry_the_rest(
    manager, queue, second_queue
):
    execution = _start(manager, pipeline="e2e_ibm_mq_stopped", count=1500)
    job = _job(manager, execution, "failed")
    assert "stopped on purpose" in job["error_message"], job
    # One unit each; the one held half way was taken back, the one behind it never began.
    for q in (queue, second_queue):
        assert _ids(q.take_all()) == list(range(1, 501))

    # Forced: a slow ClickHouse is no part of this test, and answers it with a 409.
    resp = manager.post(f"/executions/{execution}/retry-failed", params={"force": "true"})
    assert resp.status_code == 200, resp.text

    _job(manager, execution, "completed")
    for q in (queue, second_queue):
        assert _ids(q.take_all()) == list(range(501, 1501))


def test_a_job_stopped_while_it_connects_leaves_nothing(manager, queue):
    job = _job(manager, _start(manager, scenario="connect_stopped"), "failed")

    assert "check broken on purpose" in job["error_message"], job
    assert queue.take_all() == []


def test_a_job_stopped_in_its_check_sends_nothing(manager, queue, second_queue):
    execution = _start(manager, scenario="check_stopped")
    deadline = time.time() + MAX_WAIT
    while time.time() < deadline and not _finished(manager, execution):
        time.sleep(POLL_INTERVAL)
    jobs = manager.get(f"/executions/{execution}/jobs").json()
    assert sorted(job["state"] for job in jobs) == ["completed", "failed"], jobs
    assert [e for e in (j["error_message"] for j in jobs) if e and "check broken" in e], jobs
    assert _ids(queue.take_all()) in HALVES
    assert second_queue.take_all() == []


def test_a_message_too_large_for_the_queue_is_named_and_not_retried(manager, small_queue):
    execution = _start(manager, scenario="large", queue=SMALL_QUEUE, attempts=3)

    job = _job(manager, execution, "failed")

    assert "records 1-20 of 20 not written (the largest is record 20, 30" in job["error_message"]
    assert "MQRC_MSG_TOO_BIG_FOR_Q (2030)" in job["error_message"], job
    assert "step_retries" not in job["stats"], job
    assert small_queue.take_all() == []  # the nineteen that fit were taken back


def test_retry_failed_sends_only_what_a_full_queue_refused(manager, small_queue):
    execution = _start(manager, queue=SMALL_QUEUE, count=1100)
    job = _job(manager, execution, "failed")
    assert "records 501-1000 of 1100 not written: MQRC_Q_FULL (2053)" in job["error_message"], job
    # Whole units of work only, though the queue had room for 200 more.
    assert _ids(small_queue.take_all()) == list(range(1, 501))

    # Forced: a slow ClickHouse is no part of this test, and answers it with a 409.
    resp = manager.post(f"/executions/{execution}/retry-failed", params={"force": "true"})
    assert resp.status_code == 200, resp.text

    messages = small_queue.take_until(lambda: _finished(manager, execution))
    _job(manager, execution, "completed")
    assert _ids(messages) == list(range(501, 1101))


def test_a_retried_send_goes_on_from_the_first_unit_not_written(manager, small_queue):
    execution = _start(manager, queue=SMALL_QUEUE, count=1600, attempts=60)

    # The queue is full after 500 of them; once the job has met that and retries, this
    # reader makes room. (After a fixed wait, a busy machine had not filled it yet.)
    _manager_events(execution, "step_retry")
    messages = small_queue.take_until(lambda: _finished(manager, execution))

    job = _job(manager, execution, "completed")
    assert _ids(messages) == list(range(1, 1601))
    assert job["stats"]["step_retries"]["destination:IBMMQDestination"] >= 1, job


async def test_a_replayed_test_never_reaches_the_queue_manager() -> None:
    destination = ibm_mq_destination(
        queue_manager="QM1", conn_name="127.0.0.1(1)", channel="DEV.REFLOWFY.PLAIN", queue=QUEUE
    )
    with activate(Session("replay")) as session:
        with pytest.raises(UnmockedCallError, match="an IBM MQ connection to"):
            await destination.send([{"id": 1}])
    assert len(session.refused) == 1

    # Allowed, it tries: nothing listens there (and the host may lack IBM's client).
    with activate(Session("passthrough")) as session:
        with pytest.raises(DestinationError, match="Could not connect|cannot be loaded"):
            await destination.send([{"id": 1}])
    assert session.refused == []
