"""Plan rows 6 and 7: PushPipelines in `reflowfy test`, and what each hook sees."""

import json

import pytest

from tests.cli import pipelines as P

RESERVED = {
    "execution_id",
    "batch_id",
    "pipeline_name",
    "created_at",
    "batch_number",
    "total_batches",
    "retry_count",
    "is_retry",
}


@pytest.fixture
def proj(project):
    project.write_pipeline("record_seen", P.RECORDER, folder="transformations")
    project.write_pipeline("plain", P.PLAIN)
    project.write_pipeline("pushed", P.PUSH)
    project.write_pipeline("pushed_keys", P.PUSH_KEYS)
    project.write_pipeline("push_planned", P.PUSH_PLANNED)
    return project


FIVE = json.dumps([{"n": i} for i in range(5)])


# --- row 6: PushPipeline -----------------------------------------------------------


def test_records_from_a_json_flag_become_jobs_of_records_per_job(proj):
    result = proj.cli("test", "pushed", "--no-input", "--dry-run", "-p", f"records={FIVE}")
    assert result.code == 0, str(result)
    for label in ("Job 1/3: 2 record(s)", "Job 2/3: 2 record(s)", "Job 3/3: 1 record(s)"):
        assert label in result.out
    assert [len(s["records"]) for s in proj.seen()] == [2, 2, 1]


@pytest.mark.parametrize(
    "raw, expected",
    [("1,2,3", ["1", "2", "3"]), ('{"a": 1},{"a": 2}', [{"a": 1}, {"a": 2}])],
)
def test_records_as_a_plain_list(proj, raw, expected):
    result = proj.cli("test", "pushed", "--no-input", "--dry-run", "-p", f"records={raw}")
    assert result.code == 0, str(result)
    assert [r for s in proj.seen() for r in s["records"]] == expected


def test_records_from_the_prompt(proj):
    result = proj.cli("test", "pushed", "--dry-run", input='[{"n": 1}, {"n": 2}, {"n": 3}]\n')
    assert result.code == 0, str(result)
    assert "Job 2/2" in result.out


def test_no_records_is_a_usage_error(proj):
    result = proj.cli("test", "pushed", "--no-input", "--dry-run")
    assert result.code == 2, str(result)
    assert "records" in result.out


def test_records_as_keys_through_define_source(proj):
    result = proj.cli("test", "pushed_keys", "--no-input", "--dry-run", "-p", "records=a,b,c")
    assert result.code == 0, str(result)
    seen = proj.seen()
    # mock_source wraps each row as {"data": row}.
    assert [[r["data"]["key"] for r in s["records"]] for s in seen] == [["a", "b"], ["c"]]
    assert all(r["data"]["looked_up"] for s in seen for r in s["records"])


def test_a_define_jobs_override_plans_the_jobs(proj):
    result = proj.cli("test", "push_planned", "--no-input", "--dry-run", "-p", "records=x,y,z")
    assert result.code == 0, str(result)
    # Each planned job runs on its own, with its own params (one report for the run).
    seen = proj.seen()
    assert [(s["records"], s["params"]["slice"]) for s in seen] == [
        (["x"], 0),
        (["y"], 1),
        (["z"], 2),
    ]


def test_one_failing_job_of_one_fails_the_run(proj):
    proj.write_pipeline(
        "push_fails",
        P.PUSH.replace('"pushed"', '"push_fails"').replace(
            "return console_destination()", 'raise RuntimeError("no destination")'
        ),
    )
    result = proj.cli("test", "push_fails", "--no-input", "-p", "records=1")
    assert result.code == 1, str(result)
    assert "no destination" in result.text


def test_some_failing_jobs_of_several_need_fail_fast_to_fail_the_run(proj):
    proj.write_pipeline(
        "push_some_fail",
        P.PUSH.replace('"pushed"', '"push_some_fail"').replace(
            "return [record_seen]",
            "if records and records[0] == '2':\n"
            "            raise RuntimeError('bad job')\n"
            "        return [record_seen]",
        ),
    )
    args = ("test", "push_some_fail", "--no-input", "--dry-run", "-p", "records=1,1,2,2")
    tolerant = proj.cli(*args)
    assert tolerant.code == 0, str(tolerant)
    assert "bad job" in tolerant.text and "Finished with failures" in tolerant.out
    strict = proj.cli(*args, "--fail-fast")
    assert strict.code == 1, str(strict)


# --- row 7: what the hooks see --------------------------------------------------------


def test_every_reserved_key_is_there_as_on_a_worker(proj):
    assert proj.cli("test", "plain", "--no-input", "--dry-run").code == 0
    params = proj.seen()[0]["params"]
    assert RESERVED <= set(params), RESERVED - set(params)
    assert params["pipeline_name"] == "plain"
    assert (params["batch_number"], params["total_batches"]) == (1, 1)
    assert (params["retry_count"], params["is_retry"]) == (0, False)
    assert "pushed_records" not in params and "records" not in params


def test_push_default_mode_sees_pushed_records_and_never_records(proj):
    assert proj.cli("test", "pushed", "--no-input", "--dry-run", "-p", f"records={FIVE}").code == 0
    for s in proj.seen():
        assert RESERVED <= set(s["params"])
        assert "records" not in s["params"]
        assert s["params"]["pushed_records"] == s["records"]


def test_push_keys_mode_sees_its_own_keys(proj):
    assert (
        proj.cli("test", "pushed_keys", "--no-input", "--dry-run", "-p", "records=a,b,c").code == 0
    )
    assert [s["params"]["pushed_records"] for s in proj.seen()] == [["a", "b"], ["c"]]
    assert all("records" not in s["params"] for s in proj.seen())


def test_a_define_jobs_override_gets_no_pushed_records(proj):
    assert (
        proj.cli("test", "push_planned", "--no-input", "--dry-run", "-p", "records=x,y").code == 0
    )
    for s in proj.seen():
        assert "pushed_records" not in s["params"] and "records" not in s["params"]


def test_each_job_has_its_own_batch_id_and_shares_the_execution(proj):
    assert proj.cli("test", "pushed", "--no-input", "--dry-run", "-p", f"records={FIVE}").code == 0
    seen = [s["params"] for s in proj.seen()]
    assert len({p["execution_id"] for p in seen}) == 1
