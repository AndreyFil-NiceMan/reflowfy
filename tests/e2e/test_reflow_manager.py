"""
E2E Tests for ReflowManager.

These tests require running services:
- PostgreSQL on localhost:5432
- Kafka on localhost:9093
- ReflowManager on localhost:8001
- Worker(s)

Run with: pytest tests/e2e/test_reflow_manager.py -v
"""

import os
import time
from datetime import datetime, timezone
import uuid

import httpx
import pytest
from tests.e2e.jobs_indexes import assert_the_next_manager_builds_them
from tests.e2e.polling import POLL_INTERVAL

# Configuration
REFLOW_MANAGER_URL = os.getenv("REFLOW_MANAGER_URL", "http://localhost:8002")
TIMEOUT = 60.0


@pytest.fixture
def client():
    """HTTP client for ReflowManager API."""
    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=TIMEOUT) as client:
        yield client


@pytest.fixture
def unique_execution_id():
    """Generate unique execution ID for each test."""
    return f"test-{uuid.uuid4()}"


class TestHealthCheck:
    """Test health check endpoint."""

    def test_health_check_returns_healthy(self, client):
        """Test that health check returns healthy status."""
        response = client.get("/health")

        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "healthy"
        assert data["service"] == "reflow-manager"


class TestRateLimiting:
    """Test rate limiting functionality."""

    def test_rate_limit_override(self, client):
        """Test that rate limit override is accepted."""
        response = client.post(
            "/run",
            json={
                "pipeline_name": "e2e_api_dest_test",
                "runtime_params": {"tenant_id": "rate-limit-test", "env": "staging"},
                "rate_limit": 300,  # 5 jobs per second
            },
        )

        assert response.status_code == 202
        # Stop the run: left going, it kept posting e2e_api_dest_test records to the shared
        # webhook for a while, and test_runtime_params_flow (next when the serial restart
        # test is deselected) read them instead of its own.
        client.post(f"/executions/{response.json()['execution_id']}/cancel")


class TestErrorHandling:
    """Test error handling."""

    def test_run_nonexistent_pipeline_returns_404(self, client):
        """Test that running nonexistent pipeline returns 404."""
        response = client.post(
            "/run",
            json={
                "pipeline_name": "nonexistent_pipeline",
            },
        )

        assert response.status_code == 404

    def test_invalid_json_returns_422(self, client):
        """Test that invalid JSON returns 422."""
        response = client.post(
            "/run",
            content="not valid json",
            headers={"Content-Type": "application/json"},
        )

        assert response.status_code == 422

    def test_missing_required_field_returns_422(self, client):
        """Test that missing required field returns 422."""
        response = client.post(
            "/run",
            json={
                # Missing pipeline_name
            },
        )

        assert response.status_code == 422

    @pytest.mark.parametrize("options", [{"rate_limit": -1}, {"mode": "Local"}])
    def test_an_invalid_rate_or_mode_is_refused_before_anything_starts(
        self, client, unique_execution_id, options
    ):
        """Both used to answer 202: a negative rate then failed the run in the background,
        and an unknown mode silently ran distributed."""
        response = client.post(
            "/run",
            json={
                "pipeline_name": "e2e_stats_test",
                "execution_id": unique_execution_id,
                **options,
            },
        )

        assert response.status_code == 422, response.text
        assert client.get(f"/executions/{unique_execution_id}/stats").status_code == 404

    def test_get_nonexistent_execution_stats_returns_404(self, client):
        """Test that getting stats for nonexistent execution returns 404."""
        response = client.get("/executions/nonexistent-id/stats")

        assert response.status_code == 404


class TestCrashRecovery:
    """Test crash recovery mechanisms."""

    def test_pipeline_recovers_after_manager_restart(self, client):
        """
        Test that pipeline execution resumes after manager restart.

        1. Start a long-running pipeline (slow rate limit)
        2. Wait for it to start running
        3. Restart ReflowManager container
        4. Wait for ReflowManager to come back up
        5. Verify pipeline resumes and completes
        """
        # 1. Start pipeline with slow rate limit to allow time for restart
        # crash_recovery_test pipeline has 500 items / 10 batch_size = 50 jobs.
        # 480 jobs/min (8/sec) = ~6 seconds: the restart below happens within the first
        # second or two and the manager is back in about three, so most jobs are still
        # ahead of it (asserted after the restart). It was 30/min (~100 s), then 120/min.
        response = client.post(
            "/run",
            json={
                "pipeline_name": "crash_recovery_test",
                "rate_limit": 480,
            },
        )

        assert response.status_code == 202
        execution_id = response.json()["execution_id"]

        # 2. Wait for it to be running with jobs dispatched
        # We want to restart mid-execution to test recovery
        max_wait = 20
        start = time.time()
        can_proceed = False
        pipeline_state = None

        while time.time() - start < max_wait:
            time.sleep(POLL_INTERVAL)
            try:
                stats = client.get(f"/executions/{execution_id}/stats").json()
                pipeline_state = stats.get("state")
                jobs_dispatched = stats.get("jobs_dispatched", 0)
                jobs_completed = stats.get("jobs_completed", 0)
                print(
                    f"  [DEBUG] Stats: state={pipeline_state}, completed={jobs_completed}, dispatched={jobs_dispatched}, total={stats.get('total_jobs')}"
                )

                # Proceed when running with at least some jobs dispatched
                if pipeline_state == "running" and jobs_dispatched > 0:
                    can_proceed = True
                    break
            except Exception as e:
                print(f"  [DEBUG] Stats error: {e}")
                pass

        assert (
            can_proceed
        ), f"Pipeline did not reach running state with dispatched jobs (last state: {pipeline_state})"

        print("\n⚡ Restarting ReflowManager (simulating crash)...")

        # 3. Stop the manager as a rollout does (SIGTERM) and start it again. The run is
        # on a thread of its own, so the stop does not wait for it: the mid-run check
        # below fails if it did (it was a BackgroundTask, and -t 1 killed it instead,
        # losing everything the e2e coverage had measured in that process). Stopping, it
        # hands the run over (start.stop_runs): the job in hand finishes, none fails.
        restarted_at = datetime.now(timezone.utc).isoformat()
        _restart_manager()

        print("Waiting for ReflowManager to recover...")

        # 4. Wait for service to be healthy again
        # We need a new client or retry loop because connection was broken
        backoff = 1
        restored = False
        for _ in range(15):
            try:
                # Use a specific timeout for connection attempts
                response = httpx.get(f"{REFLOW_MANAGER_URL}/health", timeout=2.0)
                if response.status_code == 200:
                    restored = True
                    break
            except Exception:
                time.sleep(backoff)

        assert restored, "ReflowManager failed to recover after restart"
        print("✅ ReflowManager recovered!")

        # The restart must have landed mid-run, or this test proves nothing.
        after_restart = client.get(f"/executions/{execution_id}/stats").json()
        assert after_restart["jobs_completed"] < after_restart["total_jobs"], (
            "the execution finished before the manager came back; the restart was not "
            f"mid-run ({after_restart['jobs_completed']}/{after_restart['total_jobs']})"
        )

        # 5. Verify pipeline completes
        # With 50 jobs at 8/sec, completion takes about 6 seconds after restart
        max_wait = 180
        start = time.time()
        stats = None
        final_state = None

        while time.time() - start < max_wait:
            try:
                stats = client.get(f"/executions/{execution_id}/stats").json()
                final_state = stats.get("state")
                print(
                    f"Status: {final_state}, Completed: {stats.get('jobs_completed')}/{stats.get('total_jobs')}, Dispatched: {stats.get('jobs_dispatched')}"
                )

                if final_state in ["completed", "failed"]:
                    break
            except Exception as e:
                # Might have intermittent connection errors immediately after start
                print(f"Error fetching stats: {e}")
                pass

            time.sleep(POLL_INTERVAL)

        assert (
            final_state == "completed"
        ), f"Pipeline failed to complete after recovery (State: {final_state})"

        # Verify stats
        if stats is None:
            assert False, "Stats are None after recovery"
        assert stats["jobs_completed"] == stats["total_jobs"]
        assert stats["jobs_failed"] == 0
        handover = ("dispatch_handed_over", "runs_handed_over")
        assert _manager_events(restarted_at, handover) == set(handover)

    def test_a_jobs_table_from_before_the_dispatch_indexes_gets_them(self):
        """The dispatch loop's indexes of an upgraded deployment, which has the table without
        them: the manager builds them, with the definitions a new table has."""
        from sqlalchemy import create_engine

        def restart() -> None:
            _restart_manager()
            _wait_for_manager()

        engine = create_engine(DATABASE_URL)
        try:
            assert_the_next_manager_builds_them(engine, restart)
        finally:
            engine.dispose()

    def test_indexes_are_built_concurrently_while_the_manager_serves(self):
        """The manager builds the indexes an upgrade adds with CREATE INDEX CONCURRENTLY on a
        thread of its own: a plain CREATE INDEX blocked every write to the table while it
        built, and ran in startup, so a probe could kill the manager mid-build at every
        start. One restart into each state an upgrade can meet: an index missing (built), one
        left INVALID by a build that died (dropped and built again), and one whose build is
        held up by a lock (the manager answers meanwhile) and then dropped by the database
        with the builder's own session (left for the next start, which builds it, once another
        process holding the build lock lets it)."""
        from sqlalchemy import create_engine, text

        from reflowfy.reflow_manager.database import INDEX_BUILD_LOCK, INDEX_BUILD_LOCK_POLL_SECONDS

        engine = create_engine(DATABASE_URL, isolation_level="AUTOCOMMIT")
        waiting_build = (
            "FROM pg_stat_activity WHERE wait_event_type = 'Lock'"
            " AND query LIKE 'CREATE INDEX CONCURRENTLY idx_jobs_execution_completed_at %'"
        )

        def until(condition, what: str, timeout: float = 60.0) -> None:
            deadline = time.time() + timeout
            while not condition():
                assert time.time() < deadline, what
                time.sleep(POLL_INTERVAL)

        def state(name: str) -> object:
            with engine.connect() as conn:
                return conn.execute(
                    text(
                        "SELECT i.indisvalid FROM pg_class c JOIN pg_index i"
                        " ON i.indexrelid = c.oid WHERE c.relname = :name"
                    ),
                    {"name": name},
                ).scalar()

        def build_waiting() -> bool:
            with engine.connect() as conn:
                return bool(conn.execute(text(f"SELECT count(*) {waiting_build}")).scalar())

        try:
            with engine.connect() as conn:
                conn.execute(text("DROP INDEX IF EXISTS idx_executions_completed_at"))
                conn.execute(text("DROP INDEX IF EXISTS idx_jobs_execution_completed_at"))
                # What an interrupted CREATE INDEX CONCURRENTLY leaves behind
                conn.execute(
                    text(
                        "UPDATE pg_index SET indisvalid = false"
                        " WHERE indexrelid = 'idx_executions_created_at'::regclass"
                    )
                )
            assert state("idx_executions_created_at") is False

            with engine.connect() as locker:
                # An index build on jobs waits on this lock; writes to jobs do not
                locker.execute(text("BEGIN"))
                locker.execute(text("LOCK TABLE jobs IN SHARE UPDATE EXCLUSIVE MODE"))
                restarted_at = datetime.now(timezone.utc).isoformat()
                _restart_manager()
                _wait_for_manager()  # startup does not wait for the indexes
                until(build_waiting, "the manager never tried to build the jobs index")
                assert state("idx_executions_completed_at") is True  # built before it
                # The database drops the builder's lock session and the build (as in a
                # failover): both are logged, and the builds after it still run. The lock
                # session first: the builder is still waiting in the build then.
                with engine.connect() as conn:
                    conn.execute(
                        text(
                            "SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype ="
                            " 'advisory' AND granted AND classid = :high AND objid = :low"
                        ),
                        {"high": INDEX_BUILD_LOCK >> 32, "low": INDEX_BUILD_LOCK & 0xFFFFFFFF},
                    )
                    conn.execute(text(f"SELECT pg_terminate_backend(pid) {waiting_build}"))
                locker.execute(text("ROLLBACK"))

            until(
                lambda: state("idx_executions_created_at") is True,
                "the invalid index was not built again",
            )
            assert state("idx_jobs_execution_completed_at") is None  # failed: left for later
            # ... and both failures are in the manager's log, named
            until(
                lambda: {"index_build_skipped", "index_check_failed"}
                <= _manager_events(restarted_at),
                "the failed build and the lost lock session were not logged",
            )

            # Another process building indexes (two managers starting together) holds the
            # build lock: this one serves and waits for it, building nothing meanwhile.
            with engine.connect() as holder:
                holder.execute(text("SELECT pg_advisory_lock(:key)"), {"key": INDEX_BUILD_LOCK})
                _restart_manager()
                _wait_for_manager()
                time.sleep(2 * INDEX_BUILD_LOCK_POLL_SECONDS)
                assert state("idx_jobs_execution_completed_at") is None  # still waiting
                holder.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": INDEX_BUILD_LOCK})
            until(
                lambda: state("idx_jobs_execution_completed_at") is True,
                "the next start did not build the index left over once the lock was free",
            )
        finally:
            engine.dispose()


DATABASE_URL = (
    os.getenv("E2E_DATABASE_URL")
    or os.getenv("SQL_CONNECTION_URL")
    or "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy"
)


def _restart_manager() -> None:
    """``docker restart`` the manager: SIGTERM, which it exits on in about 2 s (the log
    shipper's last flush) without waiting for its runs, then a kill after 10 s."""
    import subprocess

    subprocess.run(
        ["docker", "restart", "reflofy-e2e-reflow-manager"],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


INDEX_EVENTS = ("index_built", "index_build_skipped", "index_check_failed")


def _manager_events(since: str, events: tuple = INDEX_EVENTS) -> set:
    """Which of ``events`` the manager logged since ``since`` (ISO time), as shipped to the
    stack's Elasticsearch (LOG_DESTINATION=elastic)."""
    from elasticsearch import Elasticsearch

    from tests.e2e.conftest import ELASTICSEARCH_URL

    es = Elasticsearch(hosts=[ELASTICSEARCH_URL])
    es.indices.refresh(index="reflowfy-logs*", ignore_unavailable=True)

    def logged(event: str) -> bool:
        query = {
            "bool": {
                "filter": [
                    {"match": {"service.name": "reflow-manager"}},
                    {"match_phrase": {"event.action": event}},
                    {"range": {"@timestamp": {"gte": since}}},
                ]
            }
        }
        found = es.search(index="reflowfy-logs*", query=query, size=0, ignore_unavailable=True)
        return bool(found["hits"]["total"]["value"])

    return {e for e in events if logged(e)}


def _wait_for_manager(timeout: float = 60.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if httpx.get(f"{REFLOW_MANAGER_URL}/health", timeout=2.0).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"the manager did not answer /health within {timeout:.0f} s")


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
