"""Plan row 9: what `reflowfy test` reports for each outcome, its --json and exit codes."""

import json

import pytest

from tests.cli import pipelines as P

#: The --json report's keys. A change here is a change to a contract scripts rely on.
REPORT_KEYS = {
    "records_failed",
    "pipeline",
    "params",
    "limit",
    "dry_run",
    "batches",
    "records_out",
    "records_skipped",
    "ok",
    "no_data",
}
BATCH_KEYS = {
    "failed_records",
    "label",
    "jobs",
    "records_fetched",
    "records_out",
    "records_skipped",
    "sent",
    "sent_count",
    "jobs_dropped",
    "started_pipelines",
    "steps",
    "ok",
    "tree_ok",
    "records_sent",
    "destinations_failed_optional",
}
STEP_KEYS = {
    "name",
    "records_in",
    "records_out",
    "mode",
    "duration_ms",
    "records_skipped",
    "skip_reasons",
}


@pytest.fixture
def proj(project):
    project.write_pipeline("outcomes", P.OUTCOMES)
    return project


def outcome(proj, name, *args):
    return proj.cli("test", "outcomes", "--no-input", "-p", f"outcome={name}", *args)


def sent(proj):
    path = proj.path / "sent.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def test_ok_sends(proj):
    result = outcome(proj, "ok")
    assert result.code == 0, str(result)
    assert "Sent 6 records" in result.out and "Test complete: 6 records" in result.out
    assert [len(batch) for batch in sent(proj)] == [6]


def test_dry_run_sends_nothing(proj):
    result = outcome(proj, "ok", "--dry-run")
    assert result.code == 0, str(result)
    assert "Dry run" in result.out
    assert sent(proj) == []


def test_limit_caps_the_fetch(proj):
    result = outcome(proj, "ok", "--dry-run", "--limit", "2", "--json")
    assert result.code == 0, str(result)
    assert result.json["batches"][0]["records_fetched"] == 2


def test_verbosity(proj):
    quiet = outcome(proj, "ok", "--dry-run")
    v = outcome(proj, "ok", "--dry-run", "-v")
    vv = outcome(proj, "ok", "--dry-run", "-vv")
    assert "ms, per_record" not in quiet.out and "ms, per_record" in v.out
    assert "runtime_params:" in v.out and "runtime_params:" not in quiet.out
    assert quiet.out.count("Record ") < vv.out.count("Record ")
    assert "Record 6:" in vv.out
    # The long form counts the same way.
    long = outcome(proj, "ok", "--dry-run", "--verbose", "--verbose")
    assert long.code == 0, str(long)
    assert long.out.count("Record ") == vv.out.count("Record ")


def test_skip_record_is_reported_with_its_reason(proj):
    result = outcome(proj, "skip_record", "--dry-run")
    assert result.code == 0, str(result)
    assert "skipped 3: even id" in result.out
    report = outcome(proj, "skip_record", "--dry-run", "--json").json
    step = report["batches"][0]["steps"][0]
    assert (step["records_skipped"], step["skip_reasons"]) == (3, {"even id": 3})


def test_skip_job_is_reported_and_sends_nothing(proj):
    result = outcome(proj, "skip_job")
    assert result.code == 0, str(result)
    assert "Job dropped by pipeline (SkipJob): nothing to do today" in result.out
    assert sent(proj) == []
    report = outcome(proj, "skip_job", "--json").json
    assert report["batches"][0]["jobs_dropped"] == ["nothing to do today"]


def test_a_declined_step_shows_not_applied(proj):
    result = outcome(proj, "decline", "--dry-run")
    assert result.code == 0, str(result)
    assert "maybe_fail  not applied (should_apply_transformation declined it)" in result.out
    steps = outcome(proj, "decline", "--dry-run", "--json").json["batches"][0]["steps"]
    assert [s["mode"] for s in steps] == ["per_record", "skipped"]


def test_a_failing_step_names_the_step_the_record_and_the_line(proj):
    result = outcome(proj, "fail_step", "--dry-run")
    assert result.code == 1, str(result)
    assert "Transformation #2 failed: maybe_fail" in result.out
    assert "KeyError: 'boom'" in result.out
    assert "src/pipelines/outcomes.py" in result.out
    assert sent(proj) == []


def test_an_unhealthy_destination(proj):
    result = outcome(proj, "unhealthy")
    assert result.code == 1, str(result)
    assert "Destination health check failed" in result.out
    assert sent(proj) == []


def test_a_failing_send(proj):
    result = outcome(proj, "send_fails")
    assert result.code == 1, str(result)
    assert "the endpoint said no" in result.out


def test_json_is_valid_with_a_stable_key_set(proj):
    report = outcome(proj, "skip_record", "--json").json
    assert set(report) == REPORT_KEYS
    (batch,) = report["batches"]
    assert set(batch) == BATCH_KEYS
    assert all(set(step) == STEP_KEYS for step in batch["steps"])
    assert report["ok"] is True and report["records_out"] == 3


def test_json_failure_adds_the_error_and_exits_1(proj):
    result = outcome(proj, "fail_step", "--json")
    assert result.code == 1, str(result)
    (batch,) = result.json["batches"]
    assert set(batch) == BATCH_KEYS | {"error"}
    assert batch["error"]["type"] == "TransformationError"
    assert result.json["ok"] is False


@pytest.mark.parametrize(
    "args, code",
    [
        (["outcomes", "--no-input", "--dry-run"], 0),
        (["outcomes", "--no-input", "-p", "outcome=fail_step"], 1),
        (["nope", "--no-input"], 1),
        (["outcomes", "--no-input", "-p", "rows=many"], 2),
        (["outcomes", "--no-input", "-p", "rows"], 2),
        (["outcomes", "--no-such-option"], 2),
        ([], 2),
    ],
)
def test_exit_codes(proj, args, code):
    result = proj.cli("test", *args)
    assert result.code == code, str(result)
