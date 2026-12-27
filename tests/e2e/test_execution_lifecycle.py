"""
E2E Tests for Execution Lifecycle.

Tests pause/resume functionality and stats progress tracking.

Prerequisites:
    - ReflowManager running on localhost:8002
    - Mock HTTP server running (for e2e_api_dest_test pipeline)

Run with:
    pytest tests/e2e/test_execution_lifecycle.py -v
"""

import os
import time
import uuid
from datetime import datetime

import pytest
import httpx
from tests.e2e.polling import POLL_INTERVAL

# Configuration
REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
TIMEOUT = 60.0


@pytest.fixture
def client(check_reflow_manager):
    """HTTP client for ReflowManager API.

    Cancels every execution the test started that is still open when it ends. These
    tests start throttled runs of crash_recovery_test (up to ~3 min at 18 jobs/min) and
    stop watching once paused/resumed/progressing; left alone, those runs kept writing
    into the shared mock sink and showed up as stray records in later tests.
    """
    started: list[str] = []

    def remember_run(response: httpx.Response) -> None:
        if response.request.url.path == "/run" and response.status_code == 202:
            response.read()
            started.append(response.json()["execution_id"])

    with httpx.Client(
        base_url=REFLOW_MANAGER_URL, timeout=TIMEOUT, event_hooks={"response": [remember_run]}
    ) as client:
        yield client
        for execution_id in started:
            # 409: already finished. Anything else is not this test's concern.
            client.post(f"/executions/{execution_id}/cancel")


def _start_slow_pipeline(client):
    """
    Start a pipeline with a slow rate limit to give time for pause/resume.

    Uses crash_recovery_test pipeline: 500 items / 10 batch = 50 jobs.
    At 1 job/sec, takes ~50 seconds — enough time to interact.
    """
    response = client.post(
        "/run",
        json={
            "pipeline_name": "crash_recovery_test",
            "rate_limit": 60.0,  # 1 job per second — slow enough to pause mid-flight
        },
    )
    assert response.status_code == 202
    return response.json()["execution_id"]


def _wait_for_state(client, execution_id, target_state, max_wait=30):
    """Wait until execution reaches the target state."""
    start = time.time()
    last_state = None

    while time.time() - start < max_wait:
        stats = client.get(f"/executions/{execution_id}/stats").json()
        last_state = stats.get("state")

        if last_state == target_state:
            return stats

        time.sleep(POLL_INTERVAL)

    raise AssertionError(
        f"Execution {execution_id} did not reach '{target_state}' "
        f"within {max_wait}s (last state: {last_state})"
    )


# ============================================================================
# Test: Pause Execution
# ============================================================================


class TestPauseExecution:
    """Tests for POST /executions/{id}/pause endpoint."""

    def test_pause_running_execution(self, client):
        """Pause a running pipeline and verify state changes to 'paused'."""
        # Start a slow pipeline
        execution_id = _start_slow_pipeline(client)

        # Wait for it to be running
        _wait_for_state(client, execution_id, "running", max_wait=30)

        # Pause it
        response = client.post(f"/executions/{execution_id}/pause")
        assert response.status_code == 200

        data = response.json()
        assert data["execution"]["state"] == "paused"

        # Verify stats also show paused
        stats = client.get(f"/executions/{execution_id}/stats").json()
        assert stats["state"] == "paused"

        print(f"✅ Execution {execution_id} paused successfully")

    def test_pause_nonexistent_execution(self, client):
        """Pause a non-existent execution returns 404."""
        fake_id = str(uuid.uuid4())
        response = client.post(f"/executions/{fake_id}/pause")
        assert response.status_code == 404

    def test_pause_already_completed_execution(self, client):
        """
        Pausing a completed execution is refused (409) and leaves it completed.

        It used to return 200 and flip the execution back to the non-terminal
        "paused" state.
        """
        # Start a fast pipeline (default high rate)
        response = client.post(
            "/run",
            json={
                "pipeline_name": "e2e_api_dest_test",
                "runtime_params": {"tenant_id": "lifecycle-test", "env": "staging"},
            },
        )
        assert response.status_code == 202
        execution_id = response.json()["execution_id"]

        # Wait for completion
        _wait_for_state(client, execution_id, "completed", max_wait=120)

        response = client.post(f"/executions/{execution_id}/pause")
        assert response.status_code == 409
        stats = client.get(f"/executions/{execution_id}/stats").json()
        assert stats["state"] == "completed"


# ============================================================================
# Test: Resume Execution
# ============================================================================


class TestResumeExecution:
    """Tests for POST /executions/{id}/resume endpoint."""

    def test_resume_paused_execution(self, client):
        """Pause then resume, and verify the pipeline eventually completes."""
        # Start a slow pipeline
        execution_id = _start_slow_pipeline(client)

        # Wait for running
        _wait_for_state(client, execution_id, "running", max_wait=30)

        # Pause
        pause_response = client.post(f"/executions/{execution_id}/pause")
        assert pause_response.status_code == 200

        # Wait a moment to confirm it stays paused
        time.sleep(3)
        stats = client.get(f"/executions/{execution_id}/stats").json()
        assert stats["state"] == "paused"

        # Resume
        resume_response = client.post(f"/executions/{execution_id}/resume")
        assert resume_response.status_code == 200

        data = resume_response.json()
        assert data["execution"]["state"] == "running"

        print(f"✅ Execution {execution_id} resumed successfully")

    def test_a_loop_standing_by_for_another_manager_stops_when_the_run_does(self, client):
        """A resumed run whose lease another manager holds is not dispatched twice: the new
        loop stands by, and when the run is cancelled meanwhile it ends without sending
        (``dispatch_skipped``) instead of taking the run over once the lease goes stale."""
        from sqlalchemy import create_engine, text

        from tests.e2e.test_kafka_down_at_start import _log_line
        from tests.e2e.test_reflow_manager import DATABASE_URL

        execution_id = _start_slow_pipeline(client)
        _wait_for_state(client, execution_id, "running", max_wait=30)
        assert client.post(f"/executions/{execution_id}/pause").status_code == 200
        time.sleep(3)  # the loop sees the pause and releases its lease

        engine = create_engine(DATABASE_URL)
        try:
            with engine.begin() as conn:  # a live lease of another manager's loop
                conn.execute(
                    text(
                        "UPDATE executions SET driver_id = 'another-manager:e2e',"
                        " driver_heartbeat_at = now() AT TIME ZONE 'utc'"
                        " WHERE execution_id = :id"
                    ),
                    {"id": execution_id},
                )
        finally:
            engine.dispose()

        assert client.post(f"/executions/{execution_id}/resume").status_code == 200
        _log_line("driver_standby", execution_id, timeout=30)
        assert client.post(f"/executions/{execution_id}/cancel").status_code == 200
        # The other manager's lease goes stale before the loop's next try: the loop must
        # not take the lease of a run that is no longer running (it took it, then saw the
        # cancel). Aged here, so the test does not hang on DRIVER_LEASE_SECONDS.
        engine = create_engine(DATABASE_URL)
        try:
            with engine.begin() as conn:
                conn.execute(
                    text(
                        "UPDATE executions SET driver_heartbeat_at ="
                        " now() AT TIME ZONE 'utc' - interval '1 hour'"
                        " WHERE execution_id = :id"
                    ),
                    {"id": execution_id},
                )
            # Within one retry (DRIVER_RETRY_SECONDS, 15 s) the loop sees the run stopped.
            _log_line("dispatch_skipped", execution_id, timeout=45)
            with engine.connect() as conn:
                driver = conn.execute(
                    text("SELECT driver_id FROM executions WHERE execution_id = :id"),
                    {"id": execution_id},
                ).scalar_one()
                # The run's job and record buckets are gone, not left by the loop.
                buckets = conn.execute(
                    text("SELECT pipeline_name FROM rate_limit_state WHERE pipeline_name LIKE :k"),
                    {"k": f"%:{execution_id}%"},
                ).all()
        finally:
            engine.dispose()
        assert driver == "another-manager:e2e"  # never claimed by the standing-by loop
        assert buckets == []
        assert client.get(f"/executions/{execution_id}/stats").json()["state"] == "cancelled"

    def test_resume_nonexistent_execution(self, client):
        """Resume a non-existent execution returns 400/404."""
        fake_id = str(uuid.uuid4())
        response = client.post(f"/executions/{fake_id}/resume")
        assert response.status_code in [400, 404]

    def test_resume_non_paused_execution(self, client):
        """Resume a running (not paused) execution returns 409, as /pause does."""
        # Start pipeline
        execution_id = _start_slow_pipeline(client)

        # Wait for running
        _wait_for_state(client, execution_id, "running", max_wait=30)

        # Try to resume without pausing first
        response = client.post(f"/executions/{execution_id}/resume")
        assert response.status_code == 409, response.text


# ============================================================================
# Test: Execution Stats Progress
# ============================================================================


class TestExecutionStatsProgress:
    """Tests for stats progression during pipeline execution."""

    def test_stats_show_progress_over_time(self, client):
        """
        Verify that jobs_completed increases over time while pipeline runs.

        Uses crash_recovery_test at very slow rate (18 jobs/min = 0.3/sec) so we
        can observe incremental progress over polling.
        """
        # Start with very slow rate: 500 items / 10 batch = 50 jobs at 0.3/sec = ~170s
        response = client.post(
            "/run",
            json={
                "pipeline_name": "crash_recovery_test",
                "rate_limit": 18.0,
            },
        )
        assert response.status_code == 202
        execution_id = response.json()["execution_id"]

        # Wait for running
        _wait_for_state(client, execution_id, "running", max_wait=30)

        # Capture baseline snapshot immediately after reaching running state
        baseline_stats = client.get(f"/executions/{execution_id}/stats").json()
        baseline_completed = baseline_stats.get("jobs_completed", 0)

        # Poll until we see progress or the pipeline finishes
        max_wait = 120
        start = time.time()
        progress_seen = False
        latest_completed = baseline_completed

        while time.time() - start < max_wait:
            time.sleep(POLL_INTERVAL)

            stats = client.get(f"/executions/{execution_id}/stats").json()
            latest_completed = stats.get("jobs_completed", 0)
            state = stats.get("state", "")

            if latest_completed > baseline_completed:
                progress_seen = True
                break

            # If pipeline reached final state, all progress happened already
            if state in ("completed", "failed"):
                progress_seen = latest_completed > 0
                break

        # Verify total_jobs was set
        assert stats.get("total_jobs", 0) > 0

        assert progress_seen, (
            f"Expected progress, but jobs_completed didn't increase from baseline: "
            f"baseline={baseline_completed}, latest={latest_completed}"
        )

        print(f"✅ Stats showed progress: {baseline_completed} → {latest_completed}")

    def test_stats_include_all_expected_fields(self, client):
        """Verify stats response contains all expected fields."""
        # Start a fast pipeline
        response = client.post(
            "/run",
            json={
                "pipeline_name": "e2e_api_dest_test",
                "runtime_params": {"tenant_id": "lifecycle-stats-test", "env": "staging"},
            },
        )
        assert response.status_code == 202
        execution_id = response.json()["execution_id"]

        # Wait for completion
        _wait_for_state(client, execution_id, "completed", max_wait=120)

        stats = client.get(f"/executions/{execution_id}/stats").json()

        # Verify all expected fields are present
        expected_fields = [
            "execution_id",
            "pipeline_name",
            "state",
            "total_jobs",
            "jobs_dispatched",
            "jobs_completed",
            "jobs_failed",
            "created_at",
            "updated_at",
        ]

        for field in expected_fields:
            assert field in stats, f"Missing field: {field}"

        # Verify final state consistency
        assert stats["execution_id"] == execution_id
        assert stats["state"] == "completed"
        assert stats["jobs_completed"] == stats["total_jobs"]
        assert stats["jobs_failed"] == 0

        print("✅ Stats contain all expected fields")


if __name__ == "__main__":
    pytest.main([__file__, "-v"])


# ============================================================================
# Test: Cancel execution / state override
# ============================================================================


class TestCancelExecution:
    """Tests for POST /executions/{id}/cancel and the restricted PATCH /executions/{id}/state."""

    def test_cancel_a_running_execution(self, client):
        execution_id = _start_slow_pipeline(client)
        _wait_for_state(client, execution_id, "running", max_wait=30)
        # "running" starts with planning: wait until jobs are saved, or a cancel that
        # lands first (a loaded stack) rightly cancels none.
        deadline = time.time() + 30
        while client.get(f"/executions/{execution_id}/stats").json()["jobs_pending"] == 0:
            assert time.time() < deadline, "no job was planned within 30s"
            time.sleep(POLL_INTERVAL)

        response = client.post(f"/executions/{execution_id}/cancel")

        assert response.status_code == 200, response.text
        assert response.json()["execution"]["state"] == "cancelled"
        stats = _wait_for_state(client, execution_id, "cancelled", max_wait=30)
        assert stats["jobs_cancelled"] > 0
        # nothing is dispatched afterwards, and the execution never turns completed
        time.sleep(5)
        assert client.get(f"/executions/{execution_id}/stats").json()["state"] == "cancelled"

    def test_cancelling_twice_or_an_unknown_execution_is_an_error(self, client):
        execution_id = _start_slow_pipeline(client)
        _wait_for_state(client, execution_id, "running", max_wait=30)
        assert client.post(f"/executions/{execution_id}/cancel").status_code == 200

        assert client.post(f"/executions/{execution_id}/cancel").status_code == 409
        assert client.post(f"/executions/{uuid.uuid4()}/cancel").status_code == 404

    def test_state_override_refuses_states_that_have_an_owner(self, client):
        execution_id = _start_slow_pipeline(client)
        _wait_for_state(client, execution_id, "running", max_wait=30)

        for state in ("completed", "running", "paused", "pending", "bogus"):
            response = client.patch(f"/executions/{execution_id}/state", json={"state": state})
            assert response.status_code == 422, f"{state}: {response.status_code} {response.text}"
        assert client.get(f"/executions/{execution_id}/stats").json()["state"] == "running"

        forced = client.patch(
            f"/executions/{execution_id}/state",
            json={"state": "failed", "error_message": "operator"},
        )
        assert forced.status_code == 200
        assert client.get(f"/executions/{execution_id}/stats").json()["state"] == "failed"


# ============================================================================
# Test: Retry failed jobs
# ============================================================================


class TestRetryFailed:
    """Tests for POST /executions/{id}/retry-failed."""

    def test_retry_requeues_failed_jobs_and_runs_them_again(self, client):
        """error_pipeline_test always fails: a retry must re-run the failed jobs
        (they fail again, so the execution ends failed a second time)."""
        response = client.post("/run", json={"pipeline_name": "error_pipeline_test"})
        if response.status_code == 404:
            pytest.skip("error_pipeline_test pipeline not registered")
        assert response.status_code == 202
        execution_id = response.json()["execution_id"]
        _wait_for_state(client, execution_id, "failed", max_wait=60)
        first = client.get(f"/executions/{execution_id}/stats").json()
        assert first["jobs_failed"] >= 1

        # Forced: a history not synced yet is a 409, and no part of this test.
        retry = client.post(f"/executions/{execution_id}/retry-failed", params={"force": "true"})

        assert retry.status_code == 200
        assert retry.json()["requeued"] == first["jobs_failed"]
        # the jobs run again to a terminal state; each was claimed once more
        _wait_for_state(client, execution_id, "failed", max_wait=60)
        again = client.get(f"/executions/{execution_id}/jobs").json()
        again_jobs = again["jobs"] if isinstance(again, dict) else again
        assert again_jobs and all(j["state"] == "failed" for j in again_jobs)
        assert all(j["attempts"] >= 1 for j in again_jobs)

    def test_the_time_before_a_retry_is_not_part_of_how_long_a_run_took(self, client):
        response = client.post("/run", json={"pipeline_name": "error_pipeline_test"})
        assert response.status_code == 202
        execution_id = response.json()["execution_id"]
        _wait_for_state(client, execution_id, "failed", max_wait=60)
        first = client.get(f"/executions/{execution_id}/stats").json()
        assert first["idle_periods"] == []
        time.sleep(3)  # what is measured: the run lies ended

        retry = client.post(f"/executions/{execution_id}/retry-failed", params={"force": "true"})
        assert retry.status_code == 200 and retry.json()["requeued"] >= 1
        _wait_for_state(client, execution_id, "failed", max_wait=60)

        params = {"id": execution_id, "sort": "duration"}
        (listed,) = client.get("/executions/page", params=params).json()["items"]
        (idle,) = listed["idle_periods"]
        ended, reopened = (datetime.fromisoformat(idle[key]) for key in ("ended_at", "reopened_at"))
        assert idle["ended_at"][:23] == first["completed_at"][:23]
        assert (reopened - ended).total_seconds() >= 3
        assert reopened <= datetime.fromisoformat(listed["completed_at"])

    def test_retry_with_filter_matching_nothing_requeues_nothing(self, client):
        response = client.post("/run", json={"pipeline_name": "error_pipeline_test"})
        if response.status_code == 404:
            pytest.skip("error_pipeline_test pipeline not registered")
        execution_id = response.json()["execution_id"]
        _wait_for_state(client, execution_id, "failed", max_wait=60)

        retry = client.post(
            f"/executions/{execution_id}/retry-failed", params={"error_contains": "no such text"}
        )

        assert retry.status_code == 200
        assert retry.json()["requeued"] == 0

    def test_retry_unknown_execution_is_404(self, client):
        response = client.post(f"/executions/{uuid.uuid4()}/retry-failed")
        assert response.status_code == 404
