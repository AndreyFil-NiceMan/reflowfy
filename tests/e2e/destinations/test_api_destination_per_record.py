"""
E2E tests for ``api_destination(per_record=True)``: 16 requests in flight per job by
default, or a ``@destination(per_record=True)``'s ``concurrency``.

Runs ``e2e_api_per_record_test`` and checks, on the mock webhook server, what each
record's request looked like: one ``PUT /items/<run>/<id>`` per record, the record's id
in the URL, the record (or only its ``payload``) as the body, and how many requests of
one job were open at once.

Each test passes its own ``run`` key, so the mock files its requests separately and a
delivery still in flight from another test can't land in this one's assertions.

Prerequisites:
    - Mock webhook server on localhost:8091 (tests.e2e.destinations.mock_api_server)
    - ReflowManager on localhost:8002

Run:
    pytest tests/e2e/destinations/test_api_destination_per_record.py -v
"""

import os
import time
import uuid
from typing import Any, Dict, List

import httpx
import pytest
from tests.e2e.polling import POLL_INTERVAL

REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
MOCK_API_URL = os.getenv("MOCK_HTTP_URL", "http://localhost:8091").removesuffix("/webhook")
PIPELINE_NAME = "e2e_api_per_record_test"
MAX_WAIT = 120


@pytest.fixture(scope="module")
def manager():
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60.0) as client:
        yield client


@pytest.fixture(scope="module", autouse=True)
def require_mock_server():
    try:
        r = httpx.get(f"{MOCK_API_URL}/health", timeout=5.0)
        if r.status_code != 200:
            pytest.skip(f"Mock API server unhealthy: {r.status_code}")
    except httpx.RequestError as exc:
        pytest.skip(f"Mock API server not available at {MOCK_API_URL}: {exc}")


@pytest.fixture
def run_key() -> str:
    return f"per-record-{uuid.uuid4().hex[:10]}"


def _run_and_wait(
    manager: httpx.Client, params: Dict[str, Any], pipeline: str = PIPELINE_NAME
) -> Dict[str, Any]:
    resp = manager.post("/run", json={"pipeline_name": pipeline, "runtime_params": params})
    assert resp.status_code == 202, f"/run failed {resp.status_code}: {resp.text}"
    execution_id = resp.json()["execution_id"]
    deadline = time.time() + MAX_WAIT
    stats: Dict[str, Any] = {}
    while time.time() < deadline:
        stats = manager.get(f"/executions/{execution_id}/stats").json()
        if stats.get("state") in ("completed", "failed"):
            break
        time.sleep(POLL_INTERVAL)
    stats["execution_id"] = execution_id
    return stats


def _items(run_key: str) -> Dict[str, Any]:
    return httpx.get(f"{MOCK_API_URL}/items/{run_key}", timeout=10.0).json()


def _ids(received: List[Dict[str, Any]]) -> List[int]:
    return [int(r["item_id"]) for r in received]


class TestPerRecordDelivery:
    def test_one_put_per_record_with_the_id_in_the_url(self, manager, run_key):
        stats = _run_and_wait(manager, {"run": run_key, "count": 30, "batch_size": 10})

        assert stats["state"] == "completed", stats
        assert (stats["total_jobs"], stats["jobs_completed"]) == (3, 3), stats
        received = _items(run_key)["received"]
        assert sorted(_ids(received)) == list(range(1, 31))  # each record once
        for request in received:
            assert request["method"] == "PUT"
            # The URL placeholder came from the same record that is the body.
            assert request["body"]["id"] == int(request["item_id"])
            assert set(request["body"]) == {"id", "name"}

    def test_by_default_requests_overlap(self, manager, run_key):
        stats = _run_and_wait(
            manager, {"run": run_key, "count": 20, "batch_size": 10, "delay_ms": 100}
        )

        assert stats["state"] == "completed", stats
        items = _items(run_key)
        assert sorted(_ids(items["received"])) == list(range(1, 21))
        # Up to 16 at once by default: a job of 10 has several open together.
        assert set(items["peak_by_job"]) == {"1", "11"}, items["peak_by_job"]
        assert all(2 <= peak <= 10 for peak in items["peak_by_job"].values()), items

    def test_concurrency_one_sends_one_at_a_time_in_order(self, manager, run_key):
        stats = _run_and_wait(
            manager,
            {"run": run_key, "count": 20, "batch_size": 10, "delay_ms": 30, "concurrency": 1},
        )

        assert stats["state"] == "completed", stats
        items = _items(run_key)
        assert items["peak_by_job"] == {"1": 1, "11": 1}
        # Each job's requests arrived in record order.
        for job in ("1", "11"):
            ids = [int(r["item_id"]) for r in items["received"] if r["job"] == job]
            assert ids == sorted(ids) and len(ids) == 10

    def test_body_field_sends_only_the_payload(self, manager, run_key):
        stats = _run_and_wait(
            manager, {"run": run_key, "count": 10, "batch_size": 10, "use_body_field": True}
        )

        assert stats["state"] == "completed", stats
        received = _items(run_key)["received"]
        assert sorted(_ids(received)) == list(range(1, 11))
        for request in received:
            # {"id", "payload", "internal"} on the record; only the payload went out.
            assert set(request["body"]) == {"id", "name"}
            assert request["body"]["id"] == int(request["item_id"])

    def test_a_body_function_chooses_what_is_sent(self, manager, run_key):
        stats = _run_and_wait(
            manager, {"run": run_key, "count": 10, "batch_size": 10, "body": "function"}
        )

        assert stats["state"] == "completed", stats
        received = _items(run_key)["received"]
        assert sorted(_ids(received)) == list(range(1, 11))
        assert all(set(request["body"]) == {"only"} for request in received), received

    def test_equal_requests_built_per_record_are_all_sent(self, manager, run_key):
        stats = _run_and_wait(
            manager, {"run": run_key, "count": 20, "batch_size": 10, "body": "same"}
        )

        assert stats["state"] == "completed", stats
        # Each of the 2 jobs sends 10 records, and its first one (the same object) again.
        assert [r["body"] for r in _items(run_key)["received"]] == [{"same": True}] * 22

    def test_a_body_value_is_sent_with_every_record(self, manager, run_key):
        stats = _run_and_wait(
            manager, {"run": run_key, "count": 10, "batch_size": 10, "body": "value"}
        )

        assert stats["state"] == "completed", stats
        received = _items(run_key)["received"]
        assert sorted(_ids(received)) == list(range(1, 11))
        assert all(request["body"] == {"state": "done"} for request in received), received

    @pytest.mark.parametrize(
        "params", [{"body": "per_job"}, {"body": "function", "use_body_field": True}]
    )
    def test_a_body_that_cannot_be_meant_fails_with_nothing_sent(self, manager, run_key, params):
        stats = _run_and_wait(manager, {"run": run_key, "count": 10, "batch_size": 10, **params})

        assert stats["state"] == "failed", stats
        assert _items(run_key)["received"] == []

    def test_query_parameters_of_the_record_stay_out_of_its_body(self, manager, run_key):
        stats = _run_and_wait(
            manager, {"run": run_key, "count": 10, "batch_size": 10, "body": "params"}
        )

        assert stats["state"] == "completed", stats
        received = _items(run_key)["received"]
        assert len(received) == 10
        assert all(r["job"] == "from-record" for r in received), received
        assert all(set(r["body"]) == {"id", "name"} for r in received), received

    def test_what_a_body_function_sends_counts_for_duplicates(self, manager, run_key):
        def sent(part: str, identity: str = "") -> List[Any]:
            before = len(_items(run_key)["received"])
            stats = _run_and_wait(
                manager,
                {"run": run_key, "part": part, "identity": identity},
                "e2e_api_body_dedup_test",
            )
            assert stats["state"] == ("failed" if part == "nope" else "completed"), stats
            return [r["body"] for r in _items(run_key)["received"][before:]]

        assert [set(body) for body in sent("id")] == [{"id"}] * 10
        assert [set(body) for body in sent("name")] == [{"name"}] * 10  # another part is new
        assert sent("id") == []  # the same again is not
        assert sent("nope") == []  # no such field: the job fails with nothing sent
        assert (sent(""), sent("")) == ([None] * 10, [])  # a request without a body is one too

        # dedup_identity says what the place is, whatever the body holds.
        assert len(sent("id", identity=run_key)) == 10
        assert sent("name", identity=run_key) == []


class TestPerRecordConcurrency:
    def test_requests_overlap_within_a_job_up_to_the_cap(self, manager, run_key):
        stats = _run_and_wait(
            manager,
            {
                "run": run_key,
                "count": 80,
                "batch_size": 40,
                "concurrency": 8,
                "delay_ms": 100,  # every request holds its slot long enough to overlap
            },
        )

        assert stats["state"] == "completed", stats
        items = _items(run_key)
        assert sorted(_ids(items["received"])) == list(range(1, 81))
        assert set(items["peak_by_job"]) == {"1", "41"}, items["peak_by_job"]
        assert all(2 <= peak <= 8 for peak in items["peak_by_job"].values()), items["peak_by_job"]

    def test_concurrency_is_faster_than_one_at_a_time(self, manager, run_key):
        params = {"count": 40, "batch_size": 40, "delay_ms": 100}

        started = time.time()
        sequential = _run_and_wait(manager, {**params, "run": f"{run_key}-seq", "concurrency": 1})
        sequential_s = time.time() - started

        started = time.time()
        concurrent = _run_and_wait(manager, {**params, "run": f"{run_key}-conc", "concurrency": 10})
        concurrent_s = time.time() - started

        assert sequential["state"] == concurrent["state"] == "completed"
        # 40 x 100 ms one at a time is >= 4 s of requests; ten at a time about 0.4 s.
        assert sequential_s - concurrent_s > 2.0, (sequential_s, concurrent_s)


class TestPerRecordFailure:
    def test_a_failed_record_fails_its_job_and_the_error_names_its_position(self, manager, run_key):
        stats = _run_and_wait(
            manager,
            {"run": run_key, "count": 20, "batch_size": 10, "fail_id": "7", "concurrency": 4},
        )

        assert stats["state"] == "failed", stats
        assert (stats["jobs_completed"], stats["jobs_failed"]) == (1, 1), stats
        errors = manager.get(f"/executions/{stats['execution_id']}/errors").json()
        assert len(errors) == 1
        message = errors[0]["error_message"]
        # id 7 is the 7th record of the first job (ids 1..10).
        assert "record 7 of 10: HTTP 503" in message, message
        # The other job delivered all of its records.
        delivered = set(_ids(_items(run_key)["received"]))
        assert set(range(11, 21)) <= delivered
        assert 7 not in delivered
