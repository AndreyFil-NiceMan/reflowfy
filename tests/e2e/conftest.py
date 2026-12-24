"""
E2E Test Configuration.

Provides fixtures and configuration for E2E tests.
"""

import os
import pytest
from tests.e2e.polling import POLL_INTERVAL

# ============================================================================
# Configuration
# ============================================================================

# Service URLs for E2E tests
REFLOW_MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
API_URL = os.getenv("E2E_API_URL", "http://localhost:8003")
ELASTICSEARCH_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9201")
SQL_CONNECTION_URL = os.getenv(
    "SQL_CONNECTION_URL", "postgresql://reflowfy:reflowfy@localhost:5433/reflowfy_e2e"
)
KAFKA_BOOTSTRAP_SERVERS = os.getenv("E2E_KAFKA_SERVERS", "localhost:9094")
MOCK_API_URL = os.getenv("MOCK_API_URL", "http://localhost:8092")
MOCK_HTTP_URL = os.getenv("MOCK_HTTP_URL", "http://localhost:8091")


# ============================================================================
# Pytest Configuration
# ============================================================================


def pytest_configure(config):
    """Add custom markers."""
    config.addinivalue_line("markers", "e2e: mark test as end-to-end (requires running services)")
    config.addinivalue_line("markers", "source: mark test as source connector test")
    config.addinivalue_line("markers", "destination: mark test as destination connector test")
    config.addinivalue_line("markers", "elasticsearch: mark test as requiring Elasticsearch")
    config.addinivalue_line("markers", "postgres: mark test as requiring PostgreSQL")
    config.addinivalue_line("markers", "kafka: mark test as requiring Kafka")
    config.addinivalue_line("markers", "dx: mark test as Developer Experience (DX) related")
    config.addinivalue_line("markers", "slow: mark test as slow-running")
    config.addinivalue_line("markers", "schedule: mark test as pipeline schedule related")
    config.addinivalue_line(
        "markers", "serial: restarts a service; run alone, after the parallel tests"
    )
    config.addinivalue_line(
        "markers", "webhook_reader: counts the mock /webhook; runs with no other test"
    )


# Parallel runs (scripts/e2e_dev.sh): each file is an xdist group of its own, so a file's
# tests never overlap each other. Two kinds of test cannot run beside others:
# - webhook readers: they reset and count what the mock HTTP server's /webhook received,
#   and most pipelines of this suite send there, so they run alone, one after another
#   (marker "webhook_reader"; /items and /gaps are per run and need nothing);
# - files that read the DLQ as a whole, which the manager's DLQ poller acts on: one
#   group. (test_schedule.py is the only file that changes schedules: its own group.)
# Each entry is a file or a test id; a prefix of the test id matches.
WEBHOOK_READERS = (
    "destinations/test_api_destination.py",
    "sources/test_elastic_composite.py",
    "sources/test_elastic_hits.py",
    "sources/test_elastic_source.py",
    "sources/test_elastic_range_planning.py",
    "test_advanced_transformations.py",
    "test_api_routes.py",
    "test_async_transform.py",
    "test_concurrent_pipelines.py",
    "test_elastic_routed_destinations.py",
    "test_push_define_jobs.py",
    "test_rate_limiting.py::TestRateLimiting::test_records_reach_destination",
    "test_record_dedup.py",
    "test_runtime_params_destination.py",
    "test_runtime_params_flow.py",
    "test_skip_job.py",
    "test_transformations.py",
    "test_typed_params.py",
    "test_typed_records.py",
    "test_worker_content_dedup.py",
)
SHARED_GROUPS = {
    "dlq": (
        "test_dlq.py",
        "test_stats_routes.py",
    ),
    # Both run e2e_ui_gateway, and one counts what it finished in a time range.
    "ui_gateway": (
        "test_ui_gateway.py",
        "test_live_updates.py",
    ),
}
# Tests that restart a service, or load it so that the timing of anything running beside
# them would fail.
SERIAL = (
    "test_reflow_manager.py::TestCrashRecovery::",
    "test_observability.py::test_the_api_restarts_quickly",
    "test_api_start.py::",
    "test_manager_never_locks_up.py::test_open_runs_leave_every_route_answering",
    "test_manager_never_locks_up.py::test_many_reads_at_once_leave_health_answering",
    "test_database_trouble.py::test_more_slow_plans_than_pooled_connections_leave_the_manager_answering",
    "test_database_trouble.py::test_a_manager_stopped_during_a_job_leaves_it_to_the_next_one",
    "test_database_trouble.py::test_runs_outlive_a_database_outage",
    "test_kafka_down_at_start.py::",
    # Counts the writes to every run's token bucket
    "test_rate_limiting.py::TestRateLimiting::test_a_fast_rate_takes_its_tokens_in_groups",
    "test_live_updates.py::TestServicesStop::",
    "test_live_updates.py::test_the_end_of_a_run_older",  # 200 rows in the list for a moment
    "test_live_updates.py::test_a_quiet_stream",  # any run would make it speak
    "test_history_housekeeping.py::test_the_retention_sweep",
    "test_analytics_history.py::test_history_outlives_the_postgres_purge",
    "test_analytics_history.py::test_a_retry_waits_for_history_unless_forced",
    "test_analytics_history.py::test_the_purge_holds_a_run_history_lacks_for_at_most_the_hold",
    "test_analytics_history.py::test_a_row_clickhouse_lost_is_sent_again",
    "test_analytics_history.py::test_a_batch_clickhouse_refused_is_resent_with_its_token",
    "test_analytics_history.py::test_a_history_table_gone_is_named_and_a_retry_waits",
    "test_analytics_history.py::test_a_manager_killed_and_restarted_copies_at_once",
    "test_job_traces.py::test_the_manager_says_what_it_keeps_and_flushes_when_it_stops",
    "test_analytics_history.py::test_a_retry_with_clickhouse_not_answering_is_a_409_in_time",
    "test_analytics_api.py::test_clickhouse_not_answering_is_a_503_and_the_status_says_why",
    # `reflowfy build` / `run -d` on the workspace: run -d replaces the stack's
    # containers (the full run only; e2e_dev.sh deselects them).
    "cli/test_cli_against_services.py::test_build_builds_the_three_images",
    "cli/test_cli_against_services.py::test_run_detached_leaves_the_stack_answering",
)
E2E_DIR = os.path.dirname(os.path.abspath(__file__))


@pytest.hookimpl(tryfirst=True)  # before xdist reads the groups
def pytest_collection_modifyitems(config, items):
    """Add e2e marker to all tests in this directory."""
    group_of = {path: name for name, paths in SHARED_GROUPS.items() for path in paths}
    for item in items:
        relative = os.path.relpath(str(item.fspath), E2E_DIR)
        item.add_marker(pytest.mark.xdist_group(group_of.get(relative, relative)))
        test_id = relative + "::" + "::".join(item.nodeid.split("::")[1:])
        if test_id.startswith(WEBHOOK_READERS):
            item.add_marker(pytest.mark.webhook_reader)
        if test_id.startswith(SERIAL):
            item.add_marker(pytest.mark.serial)

        if "e2e" in str(item.fspath):
            item.add_marker(pytest.mark.e2e)

        # Add specific markers based on test file
        fspath_str = str(item.fspath)
        if "sources" in fspath_str:
            item.add_marker(pytest.mark.source)
        if "destinations" in fspath_str:
            item.add_marker(pytest.mark.destination)
        if "elastic" in fspath_str:
            item.add_marker(pytest.mark.elasticsearch)
        if "sql" in fspath_str:
            item.add_marker(pytest.mark.postgres)
        if "kafka" in fspath_str:
            item.add_marker(pytest.mark.kafka)
        if "test_auto_registration" in fspath_str or "test_decorator" in fspath_str:
            item.add_marker(pytest.mark.dx)
        if "test_schedule" in fspath_str:
            item.add_marker(pytest.mark.schedule)


# ============================================================================
# Session-Scoped Fixtures
# ============================================================================


@pytest.fixture(scope="session")
def check_reflow_manager():
    """Check that ReflowManager is running."""
    import httpx

    try:
        response = httpx.get(f"{REFLOW_MANAGER_URL}/health", timeout=5.0)
        if response.status_code != 200:
            pytest.skip(f"ReflowManager unhealthy: {response.status_code}")

        print(f"✅ ReflowManager is running at {REFLOW_MANAGER_URL}")

    except httpx.RequestError as e:
        pytest.skip(f"ReflowManager not available at {REFLOW_MANAGER_URL}: {e}")


@pytest.fixture(scope="session")
def check_elasticsearch():
    """Check that Elasticsearch is available."""
    from elasticsearch import Elasticsearch

    try:
        es = Elasticsearch(hosts=[ELASTICSEARCH_URL])
        health = es.cluster.health()

        if health["status"] not in ["green", "yellow"]:
            pytest.skip(f"Elasticsearch cluster unhealthy: {health['status']}")

        print(f"✅ Elasticsearch is running at {ELASTICSEARCH_URL}")
        es.close()

    except Exception as e:
        pytest.skip(f"Elasticsearch not available at {ELASTICSEARCH_URL}: {e}")


@pytest.fixture(scope="session")
def check_postgres():
    """Check that PostgreSQL is available."""
    from sqlalchemy import create_engine, text

    try:
        engine = create_engine(SQL_CONNECTION_URL)
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))

        print("✅ PostgreSQL is running")
        engine.dispose()

    except Exception as e:
        pytest.skip(f"PostgreSQL not available: {e}")


@pytest.fixture(scope="session")
def check_kafka():
    """Check that Kafka is available."""
    from confluent_kafka.admin import AdminClient

    try:
        admin_client = AdminClient(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            }
        )

        admin_client.list_topics(timeout=5.0)
        print(f"✅ Kafka is running at {KAFKA_BOOTSTRAP_SERVERS}")

    except Exception as e:
        pytest.skip(f"Kafka not available at {KAFKA_BOOTSTRAP_SERVERS}: {e}")


@pytest.fixture(scope="session")
def check_mock_api():
    """Check that mock API server is running."""
    import httpx

    try:
        response = httpx.get(f"{MOCK_API_URL}/health", timeout=5.0)
        if response.status_code != 200:
            pytest.skip("Mock API server unhealthy")

        print(f"✅ Mock API server is running at {MOCK_API_URL}")

    except httpx.RequestError as e:
        pytest.skip(f"Mock API server not available at {MOCK_API_URL}: {e}")


@pytest.fixture(scope="session")
def check_mock_http():
    """Check that mock HTTP server is running."""
    import httpx

    try:
        response = httpx.get(f"{MOCK_HTTP_URL}/health", timeout=5.0)
        if response.status_code != 200:
            pytest.skip("Mock HTTP server unhealthy")

        print(f"✅ Mock HTTP server is running at {MOCK_HTTP_URL}")

    except httpx.RequestError as e:
        pytest.skip(f"Mock HTTP server not available at {MOCK_HTTP_URL}: {e}")


# ============================================================================
# Utility Fixtures
# ============================================================================


@pytest.fixture
def reflow_client(check_reflow_manager):
    """HTTP client for ReflowManager API."""
    import httpx

    with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60.0) as client:
        yield client


@pytest.fixture
def wait_for_pipeline_completion():
    """Factory fixture to wait for pipeline completion."""
    import time
    import httpx

    def _wait(execution_id: str, max_wait: int = 120, poll_interval: float = POLL_INTERVAL):
        """Wait for pipeline to complete and return final stats."""
        with httpx.Client(base_url=REFLOW_MANAGER_URL, timeout=60.0) as client:
            start = time.time()

            while time.time() - start < max_wait:
                stats = client.get(f"/executions/{execution_id}/stats").json()
                state = stats.get("state")

                if state in ["completed", "failed"]:
                    return stats

                time.sleep(poll_interval)

            raise TimeoutError(f"Pipeline {execution_id} did not complete within {max_wait}s")

    return _wait
