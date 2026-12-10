"""pytest plugin: run the distributed suite's long tests first (`-p tests.e2e_distributed.long_first`).

They take ~20-40 s even with the stack to themselves. Collected first, under xdist
(`--dist load`) they start at once and overlap with the short ones, instead of a late one
setting the end of the run. `scripts/e2e_dev.sh test dist` and the nightly workflow load it.
"""

from typing import Any

LONG_FIRST = (
    "test_many_tiny_jobs",
    "test_pause_stops_dispatch_and_resume_finishes_exactly_once",
    "test_pause_during_planning_defers_dispatch_until_resume",
    "test_a_failed_record_fails_its_job_and_retry_failed_finishes_it",
    "test_pause_and_resume_an_id_run",
    "test_a_callback_url_is_ignored",
    "test_a_long_async_step_does_not_get_the_worker_evicted",
    "test_a_paused_schedule_stops_cron_runs_only",
)


def pytest_collection_modifyitems(config: Any, items: Any) -> None:
    items.sort(key=lambda item: item.name.split("[")[0] not in LONG_FIRST)  # stable
