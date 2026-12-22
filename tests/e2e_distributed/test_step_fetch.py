"""Distributed E2E: sources read inside transformations, on real workers.

Pipeline: ``pipelines/dist_step_fetch_pipelines.py`` (``dist_step_fetch``).
"""

from typing import Any, Callable, Dict, List
from urllib.parse import quote

from .helpers import Manager, Sink, assert_exactly_once

Params = Callable[..., Dict[str, Any]]

#: Pushed values that used to run as templates on the worker, or read its environment.
ODD: List[Dict[str, Any]] = [
    {"id": "{{ 6*7 }}"},
    {"id": "{{ ''.__class__.__name__ }}"},
    {"id": "secret", "x": {"$secret": "HOSTNAME"}},
]


def test_every_job_looks_its_records_up_on_its_worker(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    records = [{"id": i} for i in range(1, 58)] + ODD
    sink.api_rules(channel, fail_first={"5": 2}, fail_first_status=503)

    execution = manager.run("dist_step_fetch", params(records=records))
    stats = manager.wait(execution)

    assert stats["state"] == "completed", stats
    assert stats["total_jobs"] == 6
    assert_exactly_once(sink, channel, [r["id"] for r in records])
    seen = [r for batch in sink.batches(channel) for r in batch["meta"]["seen"]]
    assert len(seen) == len(records)
    for record in seen:  # both lookups asked for the id itself
        key = str(record["id"])
        assert (record["name"], record["key"]) == (f"user-{quote(key, safe='')}", key)
    assert [r["x"] for r in seen if r["id"] == "secret"] == [{"$secret": "HOSTNAME"}]
    # One call per record, two retries of user 5, and one per job from
    # define_transformations, which runs before each of the two steps and once after.
    assert sink.api_stats(channel)["calls"] == len(records) + 2 + 6

    jobs = [job["stats"] for job in manager.jobs(execution)]
    assert all(j["source_fetches"]["IDBasedAPISource"]["calls"] == 11 for j in jobs)
    assert all(j["source_fetches"]["SqlSource"]["calls"] == 10 for j in jobs)
    retries = [j["step_retries"] for j in jobs if j.get("step_retries")]
    assert retries == [{"source:IDBasedAPISource": 2}]
