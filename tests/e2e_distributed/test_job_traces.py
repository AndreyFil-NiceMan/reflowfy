"""A job's trace over Kafka and a real worker pool.

The manager's ``plan`` span and each worker's ``process_job`` tree are separate traces
joined by a link that travels in the Kafka message. The workers keep half of the ordinary
jobs' traces (scripts/e2e-distributed.override.yml) and every failed one; a worker decides
when the job ends and writes the answer on the job row, so the rows and what the receiver
got must agree.
"""

from typing import Any, Callable, Dict

from tests.e2e.received_traces import attribute, children, job_traces, root, wait_for_span
from tests.e2e_distributed.helpers import Manager
from tests.e2e_distributed.test_start_pipelines import wait_children

Params = Callable[..., Dict[str, Any]]


def test_the_rows_say_which_traces_the_workers_exported(manager: Manager, params: Params) -> None:
    execution = manager.run("dist_abstract", params(total=200, per_job=10, fail_jobs="3"))
    stats = manager.wait(execution)
    assert stats["state"] == "failed" and stats["total_jobs"] == 20, stats

    jobs = manager.jobs(execution)
    traces = job_traces(jobs)  # a kept job's spans arrived, another's did not
    completed = [j for j in jobs if j["state"] == "completed"]
    kept = [j for j in completed if j["job_id"] in traces]
    assert len(completed) == 19 and 0 < len(kept) < 19  # 1 in 260 000 by chance

    [failed] = [j for j in jobs if j["state"] == "failed"]
    assert root(traces[failed["job_id"]])["failed"] is True

    spans = traces[kept[0]["job_id"]]
    top = root(spans)
    assert {s["service"] for s in spans} == {"worker"}
    steps = children(spans, top)
    assert steps[0] == "source.fetch" and steps[-1] == "destination.send", steps

    # Every job links to the one plan, a span of the manager's in a trace of its own.
    [traceparent] = {j["job_payload"]["metadata"]["traceparent"] for j in jobs}
    _, plan_trace, plan_span, _ = traceparent.split("-")
    assert {tuple(root(t)["links"]) for t in traces.values()} == {(f"{plan_trace}-{plan_span}",)}
    [plan] = [s for s in wait_for_span(plan_trace, "plan") if s["name"] == "plan"]
    assert (plan["span_id"], plan["service"]) == (plan_span, "reflow-manager")
    assert attribute(plan, "jobs_planned") == 20


def test_every_row_times_its_steps_and_names_the_failed_one(
    manager: Manager, params: Params
) -> None:
    """The workers keep half of the traces; the rows say it for all of the jobs."""
    execution = manager.run("dist_abstract", params(total=100, per_job=10, fail_jobs="3"))
    assert manager.wait(execution)["state"] == "failed"
    jobs = manager.jobs(execution)
    assert len(jobs) == 10
    failed_steps = []
    for job in jobs:
        timeline = job["stats"]["timeline"]
        assert (timeline[0]["step"], timeline[0]["records_out"]) == ("source.fetch", 10)
        starts = [s["start_ms"] for s in timeline]
        assert starts == sorted(starts) and all(s["duration_ms"] >= 0 for s in timeline)
        failed = [s["step"] for s in timeline if s.get("failed")]
        if job["state"] == "completed":
            assert failed == [] and timeline[-1]["step"] == "destination.send"
        else:
            failed_steps.append(failed)
            assert timeline[-1]["step"] == failed[0]  # nothing ran after it
    assert len(failed_steps) == 1 and failed_steps[0][0].startswith("transform ")


def test_a_child_runs_plan_links_to_the_workers_job_that_asked(
    manager: Manager, params: Params
) -> None:
    # Jobs of more than 5 s: their traces are kept whatever the sample.
    parent = manager.run(
        "dist_start_parent", params(total=40, per_job=20, via="destination", slow_s=5.5)
    )
    assert manager.wait(parent)["state"] == "completed"
    links = set()
    for child in wait_children(manager, parent, runs=2):
        carrier = manager.jobs(child["execution_id"])[0]["job_payload"]["metadata"]
        trace_id = carrier["traceparent"].split("-")[1]
        [plan] = [s for s in wait_for_span(trace_id, "plan") if s["name"] == "plan"]
        links.update(plan["links"])
    asked = set()
    for job in manager.jobs(parent):  # one child each
        trace_id = job["stats"]["trace_id"]
        [top] = [s for s in wait_for_span(trace_id, "process_job") if s["name"] == "process_job"]
        asked.add(f"{trace_id}-{top['span_id']}")
    assert links == asked
