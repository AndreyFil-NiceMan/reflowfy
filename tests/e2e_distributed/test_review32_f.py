"""Review 32, part F, over Kafka and real workers, and in a project holding the deployment's
pipelines.

Pipelines: ``pipelines/dist_review32_f_pipelines.py`` (and ``dist_r8_backlog`` of
``pipelines/dist_round8_fixes_pipelines.py``, ``dist_r10_optional_dedup`` of
``pipelines/dist_round10_fixes_pipelines.py``).

1. One ``fan_out`` instance returned by ``define_destination`` for every job a worker runs
   starts each job afresh: the first job a worker process sent the optional destination
   counts its failure, the later jobs of that process do not (they used to report it too);
2. a pause hands the backlog already in Kafka back on the workers, each logged as
   ``job_paused``; ``/resume`` delivers the rest once;
3. content dedup with an optional destination that failed (``dist_r10_optional_dedup``) or
   was skipped as unhealthy (``dist_r32f_unhealthy_dedup``): the worker gives its claims
   back, logged as ``dedup_optional_released``, and the next run writes the records there;
4. `reflowfy test` in a project holding these pipelines: a long ``🔌 Source:`` line is cut
   below ``-vv``; discovery's progress lines show only with ``-v``; the skip summary names
   only the steps that skipped — while the workers run the same pipelines.

Worker logs are read from the workers' output (``E2E_DIST_WORKER_LOGS_CMD``): the stack's
workers log text to stdout.
"""

import json
import os
import re
import subprocess
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Tuple

from tests.cli import conftest as cli_harness
from tests.cli.conftest import Project, Result
from tests.e2e.held_claim import refused_claims_held
from tests.e2e_distributed.conftest import SINK_URL
from tests.e2e_distributed.helpers import (
    Manager,
    Sink,
    assert_exactly_once,
    job_states,
    wait_until_nothing_in_flight,
)

# The CLI harness's fixtures, shared rather than copied.
_scaffold = vars(cli_harness)["_scaffold"]
base_env = cli_harness.base_env
cli_command = cli_harness.cli_command
import_root = cli_harness.import_root
project = cli_harness.project

WORKER_LOGS_CMD = os.getenv(
    "E2E_DIST_WORKER_LOGS_CMD",
    "for c in $(docker ps --format '{{.Names}}' | grep reflofy-e2e-worker); "
    'do docker logs --since 10m "$c" 2>&1; done',
)
DATABASE_URL = os.getenv("E2E_DIST_DATABASE_URL", "")
PIPELINES = Path(__file__).parent / "pipelines" / "dist_review32_f_pipelines.py"
TERMINAL = ("completed", "failed", "cancelled")
# The harness points every proxy at a dead port; the live sink is reached directly.
DIRECT = {"NO_PROXY": "*", "no_proxy": "*"}
CUT = re.compile(r"Source: (.*?)… \(\+(\d+) chars, -vv for full\)")

Params = Callable[..., Dict[str, Any]]


def flat(text: str) -> str:
    return " ".join(text.split())


def _one_job(
    manager: Manager, pipeline: str, params: Dict[str, Any], state: str = "completed"
) -> Tuple[str, Dict[str, Any]]:
    """Run a one-job pipeline on the workers; its execution id and job row."""
    execution = manager.run(pipeline, params)
    stats = manager.wait(execution, states=TERMINAL, timeout=180)
    assert stats["state"] == state, stats
    (job,) = manager.jobs(execution)
    assert job["state"] == state, job
    return execution, job


def _worker_lines(event: str, execution_id: str, timeout: float = 30) -> List[str]:
    """The workers' output lines of ``event`` for the execution (at least one)."""
    deadline = time.time() + timeout
    while True:
        output = subprocess.run(
            WORKER_LOGS_CMD, shell=True, capture_output=True, text=True, timeout=60
        ).stdout
        lines = [
            line
            for line in output.splitlines()
            if f"event={event}" in line and f"execution_id={execution_id}" in line
        ]
        if lines:
            return lines
        assert time.time() < deadline, f"no {event} line for {execution_id} in the workers' output"
        time.sleep(1)


def _with_pipelines(project: Project) -> None:
    project.write_pipeline("dist_review32_f_pipelines", PIPELINES.read_text())


def _test(project: Project, *args: str) -> Result:
    return project.cli("test", *args, env=DIRECT)


# --------------------------------------------------------------------------------
# 1. one fan_out instance for every job: each job starts afresh
# --------------------------------------------------------------------------------


def test_one_fan_out_instance_on_a_worker_starts_each_job_afresh(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    jobs = 12
    execution = manager.run("dist_r32f_reused_fan_out", params(jobs=jobs))
    stats = manager.wait(execution, states=TERMINAL, timeout=300)

    assert stats["state"] == "completed", stats
    rows = manager.jobs(execution)
    assert [j["state"] for j in rows] == ["completed"] * jobs, rows
    job_stats: List[Dict[str, Any]] = [dict(j["stats"] or {}) for j in rows]
    assert [s["destinations"] for s in job_stats] == [2] * jobs, job_stats
    failed = sorted(int(s["destinations_failed_optional"]) for s in job_stats)
    assert_exactly_once(sink, channel, range(1, jobs + 1))
    processes = {b["meta"]["query"]["host"][0] for b in sink.batches(channel)}
    # More jobs than worker processes: some process ran two jobs or more.
    assert len(processes) < jobs, processes
    # The optional destination refused the first job each process sent it, and only
    # that one: a later job of the same process used to report the failure again.
    assert failed == [0] * (jobs - len(processes)) + [1] * len(processes), (failed, processes)


# --------------------------------------------------------------------------------
# 2. a pause hands the Kafka backlog back on the workers: job_paused
# --------------------------------------------------------------------------------


def test_a_pause_hands_the_backlog_back_on_the_workers_and_logs_job_paused(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    total = 30
    execution = manager.run("dist_r8_backlog", params(total=total, slow_s=2.0))
    try:
        manager.wait_jobs(execution, at_least=3)
        assert manager.post(f"/executions/{execution}/pause").status_code == 200
        states = wait_until_nothing_in_flight(manager, execution)
        assert states.get("pending", 0) > 0, states  # handed back, not run

        lines = _worker_lines("job_paused", execution)
        assert all(
            "Execution is paused — job handed back unstarted; resume sends it" in line
            for line in lines
        ), lines

        assert manager.post(f"/executions/{execution}/resume").status_code == 200
        done = manager.wait(execution, states=TERMINAL, timeout=600)
    finally:
        manager.post(f"/executions/{execution}/cancel")  # 409 once finished

    assert done["state"] == "completed", done
    assert job_states(manager, execution) == {"completed": total}
    assert_exactly_once(sink, channel, range(1, total + 1))


def test_a_resume_that_lands_while_a_worker_hands_a_job_back_does_not_strand_it(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    """The worker's claim was refused for the pause, /resume committed, and the hand-back
    found no paused execution: the job stayed dispatched with its message used up, and the
    run waited out the hour-long dispatch lease."""
    assert (
        DATABASE_URL
    ), "set E2E_DIST_DATABASE_URL (the deployment's Postgres as the tests reach it)"
    total = 30
    execution = ""
    try:
        with refused_claims_held(DATABASE_URL, channel) as wait_for_refused_claim:
            execution = manager.run("dist_r8_backlog", params(total=total, slow_s=1.0))
            manager.wait_jobs(execution, at_least=3)
            assert manager.post(f"/executions/{execution}/pause").status_code == 200
            wait_for_refused_claim(60)
            assert manager.post(f"/executions/{execution}/resume").status_code == 200
        done = manager.wait(execution, states=TERMINAL, timeout=180)
    finally:
        manager.post(f"/executions/{execution}/cancel")  # 409 once finished

    assert done["state"] == "completed", done
    assert job_states(manager, execution) == {"completed": total}
    assert_exactly_once(sink, channel, range(1, total + 1))


# --------------------------------------------------------------------------------
# 3. content dedup: an optional destination's claims are given back
# --------------------------------------------------------------------------------


def test_a_failed_optional_destinations_claims_are_given_back_and_logged_on_the_worker(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    optional = f"{channel}.opt"
    sink.rules(optional, record_fail_ids=[1, 2, 3])  # 503 until the flag says "fixed"
    try:
        execution, job = _one_job(manager, "dist_r10_optional_dedup", params())

        assert job["stats"]["destinations_failed_optional"] == 1, job["stats"]
        (line,) = _worker_lines("dedup_optional_released", execution)
        assert "Gave back 3 content-dedup claims of failed optional destinations" in line, line
        assert sink.ids(optional) == []
    finally:
        sink.reset(optional)


def test_an_unhealthy_optional_destination_gives_back_its_claims_on_the_worker(
    manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    optional = f"{channel}.opt"
    try:
        first, first_job = _one_job(manager, "dist_r32f_unhealthy_dedup", params(opt_down=True))

        # Not sent to: its health probe answered 503.
        assert first_job["stats"]["destinations_failed_optional"] == 1, first_job["stats"]
        assert sink.ids(optional) == []
        assert_exactly_once(sink, channel, [1, 2, 3])
        (unhealthy,) = _worker_lines("destination_optional_unhealthy", first)
        assert "not sending to it" in unhealthy, unhealthy
        (released,) = _worker_lines("dedup_optional_released", first)
        assert "Gave back 3 content-dedup claims of failed optional destinations" in released

        _, second_job = _one_job(manager, "dist_r32f_unhealthy_dedup", params())

        # Kept, the claims made this run drop every record as already written there.
        assert second_job["stats"]["destinations_failed_optional"] == 0, second_job["stats"]
        assert_exactly_once(sink, optional, [1, 2, 3])
        assert_exactly_once(sink, channel, [1, 2, 3])  # each once over both runs
    finally:
        sink.reset(optional)


# --------------------------------------------------------------------------------
# 4. reflowfy test output, beside the workers
# --------------------------------------------------------------------------------


def test_reflowfy_test_cuts_a_long_source_unless_vv_and_the_workers_get_every_record(
    project: Project, manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _with_pipelines(project)
    args = ["dist_r32f_long_source", "--no-input", "-p", f"run={channel}"]
    args += ["-p", f"sink_url={SINK_URL}"]

    plain = _test(project, *args)
    verbose = _test(project, *args, "--dry-run", "-v")
    full = _test(project, *args, "--dry-run", "-vv")

    for cut in (plain, verbose):
        assert cut.code == 0, str(cut)
        match = CUT.search(flat(cut.out))
        assert match, str(cut)
        assert "tail-30" not in match.group(1), match.group(1)
        assert int(match.group(2)) > 500, match.group(2)
    assert full.code == 0, str(full)
    assert "-vv for full" not in full.text, str(full)
    shown = flat(full.out).split("Source:", 1)[1].split("Sample output", 1)[0]
    assert "'tail': 'tail-30'" in shown, str(full)
    # The preview sent every record (the dry runs none); the line alone is cut.
    assert_exactly_once(sink, channel, range(1, 31))

    workers = f"{channel}-svc"
    try:
        # mock_source plans batches of 10: three jobs on the workers.
        execution = manager.run("dist_r32f_long_source", params(run=workers))
        stats = manager.wait(execution, states=TERMINAL, timeout=180)
        assert stats["state"] == "completed", stats
        jobs = manager.jobs(execution)
        assert len(jobs) == 3 and all(j["state"] == "completed" for j in jobs), jobs
        assert_exactly_once(sink, workers, range(1, 31))
    finally:
        sink.reset(workers)


def test_reflowfy_test_shows_discovery_progress_only_with_v(project: Project) -> None:
    _with_pipelines(project)
    args = ["dist_r32f_skips", "--no-input", "--dry-run", "-p", "run=quiet"]

    quiet = _test(project, *args)
    loud = _test(project, *args, "-v")

    assert quiet.code == 0, str(quiet)
    assert loud.code == 0, str(loud)
    assert "Discovering components" not in quiet.text, str(quiet)
    assert "component file(s) total" not in quiet.text, str(quiet)
    assert "Discovering components" in loud.text, str(loud)
    assert "component file(s) total" in loud.text, str(loud)


def test_the_skip_summary_names_only_the_steps_that_skipped_as_the_workers_count_them(
    project: Project, manager: Manager, sink: Sink, channel: str, params: Params
) -> None:
    _with_pipelines(project)
    args = ["dist_r32f_skips", "--no-input", "-p", f"run={channel}", "-p", f"sink_url={SINK_URL}"]

    result = _test(project, *args)
    as_json = _test(project, *args, "--dry-run", "--json")

    assert result.code == 0, str(result)
    text = flat(result.text)
    assert "records sent successfully, 4 skipped (dist_r32f_skip_odd: 3, dist_r32f_route: 1)" in (
        text
    ), text
    assert "dist_r32f_keep_all:" not in text, text
    assert_exactly_once(sink, channel, [2, 4])
    report = json.loads(as_json.out)
    assert report["records_skipped"] == 4, report

    workers = f"{channel}-svc"
    try:
        _, job = _one_job(manager, "dist_r32f_skips", params(run=workers))
        assert job["stats"]["records_skipped"] == 4, job["stats"]
        assert job["stats"]["record_skip_reasons"] == {"odd id": 3, "no route for six": 1}
        assert_exactly_once(sink, workers, [2, 4])
    finally:
        sink.reset(workers)
