"""E2E: a run sends its good records, sets the failed ones aside and runs only those again."""

import json
import os
import subprocess
import sys
import threading
import time
import uuid
from typing import Any, Dict, Iterator, List, cast

import httpx
import pytest

from reflowfy import AbstractPipeline, RetryConfig, SkipJob, console_destination, transformation
from reflowfy.sources.static import StaticSource
from reflowfy.testing import apply_transformation, record_fixture, run_fixture, run_pipeline

from tests.e2e.polling import POLL_INTERVAL

MANAGER_URL = os.getenv("E2E_REFLOW_MANAGER_URL", "http://localhost:8002")
API_URL = os.getenv("E2E_API_URL", "http://localhost:8003")
MOCK_URL = os.getenv("E2E_MOCK_HTTP_URL", "http://localhost:8091")
MAX_WAIT = 90


class Run:
    """One execution of ``e2e_failed_records``, read and retried through the public API."""

    def __init__(self, manager: httpx.Client, api: httpx.Client) -> None:
        self.manager, self.api = manager, api
        self.marker = f"failed-{uuid.uuid4().hex[:10]}"
        self.id = ""

    def start(self, **params: Any) -> "Run":
        limit = {k: params.pop(k) for k in ("record_rate_limit",) if k in params}
        body = {
            "pipeline_name": "e2e_failed_records",
            "runtime_params": {"marker": self.marker, **params},
            **limit,
        }
        answer = self.manager.post("/run", json=body)
        assert answer.status_code == 202, answer.text
        self.id = answer.json()["execution_id"]
        return self

    @property
    def stats(self) -> Dict[str, Any]:
        return dict(self.api.get(f"/executions/{self.id}/stats").json())

    @property
    def jobs(self) -> List[Dict[str, Any]]:
        return list(self.manager.get(f"/executions/{self.id}/jobs").json())

    @property
    def failed(self) -> List[Dict[str, Any]]:
        answer = self.api.get(f"/executions/{self.id}/failed-records")
        assert answer.status_code == 200, answer.text
        return list(answer.json())

    @property
    def sent(self) -> List[int]:
        got = httpx.get(f"{MOCK_URL}/items/{self.marker}").json()["received"]
        return sorted(int(item["item_id"]) for item in got)

    def hook_told(self, number: int) -> List[str]:
        """What the end hook was told, once it has run ``number`` times."""
        deadline = time.time() + MAX_WAIT
        while time.time() < deadline:
            got = httpx.get(f"{MOCK_URL}/items/{self.marker}-hook").json()["received"]
            if len(got) >= number:
                return [item["item_id"] for item in got]
            time.sleep(POLL_INTERVAL)
        raise TimeoutError(f"the hook of {self.id} ran {len(got)} times, not {number}")

    def ended(self) -> Dict[str, Any]:
        deadline = time.time() + MAX_WAIT
        while time.time() < deadline:
            stats = self.stats
            if stats["state"] in ("completed", "failed"):
                return stats
            time.sleep(POLL_INTERVAL)
        raise TimeoutError(f"{self.id} did not finish in {MAX_WAIT}s")

    def fix(self) -> None:
        httpx.post(f"{MOCK_URL}/gaps/{self.marker}/fixed").raise_for_status()

    def retry(self) -> httpx.Response:
        return self.api.post(f"/executions/{self.id}/retry-failed-records")


@pytest.fixture
def run(check_reflow_manager) -> Iterator[Run]:
    with httpx.Client(base_url=MANAGER_URL, timeout=60) as manager:
        with httpx.Client(base_url=API_URL, timeout=60) as api:
            yield Run(manager, api)


def test_only_the_records_that_timed_out_run_again(run: Run):
    stats = run.start(bad=[2, 6]).ended()

    assert (stats["state"], stats["records_failed"]) == ("completed", 2), stats
    assert run.sent == [1, 3, 4, 5]
    waiting = {row["record_key"]: row for row in run.failed}
    assert set(waiting) == {"data.order_id 2", "data.order_id 6"}, run.failed
    row = waiting["data.order_id 6"]
    assert (row["transformation"], row["error_type"]) == ("e2e_fr_lookup", "TimeoutError")
    assert "timed out after 0.5s" in row["error_message"]
    assert row["retry_job_id"] is None and "record" not in row
    assert sorted(job["stats"]["records_failed"] for job in run.jobs) == [1, 1]
    assert run.hook_told(1) == ["2-of-6"]

    run.fix()
    answer = run.retry()
    assert answer.status_code == 200, answer.text
    assert answer.json() == {"execution_id": run.id, "requeued": 2, "left": 0}

    stats = run.ended()
    assert (stats["state"], stats["records_failed"]) == ("completed", 0), stats
    assert (stats["total_jobs"], stats["records_in"], stats["records_out"]) == (4, 6, 6), stats
    [retry] = stats["idle_periods"]
    assert (retry["state"], retry["total_jobs"]) == ("completed", 2), retry
    assert (retry["jobs_requeued"], retry["records_requeued"]) == (0, 2), retry
    assert (retry["jobs_completed"], retry["jobs_failed"]) == (2, 0), retry
    assert run.sent == [1, 2, 3, 4, 5, 6]
    assert {row["retry_job_id"] for row in run.failed} < {job["job_id"] for job in run.jobs}
    assert run.retry().json() == {"execution_id": run.id, "requeued": 0, "left": 0}
    assert run.stats["state"] == "completed"
    assert run.hook_told(2) == ["2-of-6", "0-of-6"]


def test_a_job_whose_every_record_failed_is_a_failed_job(run: Run):
    stats = run.start(bad=[1, 2, 3]).ended()

    assert (stats["state"], stats["jobs_failed"], stats["records_failed"]) == ("failed", 1, 0)
    assert run.sent == [4, 5, 6]
    assert run.failed == []
    (failed,) = [job for job in run.jobs if job["state"] == "failed"]
    assert "data.order_id 1" in failed["error_message"], failed


@pytest.mark.parametrize("mode", ["keep", "batch"])
def test_a_job_sent_in_parts_keeps_the_ones_of_every_part(run: Run, mode: str):
    """14 records in one job at one a second: more than the 10 s after which a job parks."""
    run.start(mode=mode, bad=[2, 13], total=14, per_job=14, record_rate_limit=60)
    stats = run.ended()

    assert (stats["state"], stats["records_failed"]) == ("completed", 2), stats
    assert stats["record_rate"]["parks"] >= 1, stats
    good = [i for i in range(1, 15) if i not in (2, 13)]
    assert run.sent == good
    assert (stats["records_in"], stats["records_out"]) == (12, 12), stats

    run.fix()
    assert run.retry().json()["requeued"] == 2
    assert run.ended()["records_failed"] == 0
    assert run.sent == list(range(1, 15))


def test_a_job_sent_in_parts_whose_every_record_failed_is_a_failed_job(run: Run):
    stats = run.start(bad=list(range(1, 15)), total=14, per_job=14, record_rate_limit=60).ended()

    assert (stats["state"], stats["jobs_failed"]) == ("failed", 1), stats
    assert run.sent == []
    assert "every record of the job failed" in run.jobs[0]["error_message"], run.jobs


def test_a_job_that_was_dropped_still_sets_them_aside(run: Run):
    stats = run.start(mode="drop", bad=[2], total=3).ended()

    assert (stats["state"], stats["records_failed"]) == ("completed", 1), stats
    assert run.jobs[0]["stats"]["skip_reason"] == "nothing to do today"
    assert [row["record_key"] for row in run.failed] == ["data.order_id 2"]


def test_a_failed_record_starts_no_run_until_it_runs_again(run: Run):
    """The job parks with the runs its records asked for."""
    run.start(mode="starts", bad=[2], total=14, per_job=14, record_rate_limit=60)
    stats = run.ended()
    assert stats["records_failed"] == 1 and stats["record_rate"]["parks"] >= 1, stats
    (child,) = stats["child_pipelines"]["runs"]
    assert (child["pipeline_name"], child["records"]) == ("e2e_start_child", 13), child

    run.fix()
    assert run.retry().json()["requeued"] == 1
    children = run.ended()["child_pipelines"]["runs"]
    assert sorted(child["records"] for child in children) == [1, 13], children


@pytest.mark.parametrize(
    "params, why",
    [
        ({"pad": 1_100_000}, "bytes, more than 1,048,576"),
        ({"mode": "rebuilt"}, "cannot keep it"),
    ],
)
def test_a_record_that_cannot_be_set_aside_fails_the_job(run: Run, params: Any, why: str):
    stats = run.start(bad=[2], **params).ended()

    assert (stats["state"], stats["records_failed"]) == ("failed", 0), stats
    assert run.sent == [4, 5, 6]
    (failed,) = [job for job in run.jobs if job["state"] == "failed"]
    assert "data.order_id 2" in failed["error_message"]
    assert why in failed["error_message"]


def test_a_run_that_is_paused_or_unknown_retries_nothing(run: Run):
    run.start(bad=[2], total=9, per_job=3, record_rate_limit=60)
    assert run.manager.post(f"/executions/{run.id}/pause").status_code == 200
    answer = run.retry()
    assert answer.status_code == 409, answer.text
    assert run.manager.post(f"/executions/{run.id}/cancel").status_code == 200

    run.id = "no-such-run"
    assert run.retry().status_code == 404
    assert run.api.get("/executions/no-such-run/failed-records").status_code == 404


def test_reflowfy_test_lists_them(run: Run):
    command = [sys.executable, "-m", "reflowfy.cli.main", "test", "e2e_failed_records"]
    params = [
        "-p",
        f"marker={run.marker}",
        "-p",
        "bad=[1,2,3,4,5,6,7]",
        "-p",
        "total=9",
        "-p",
        "per_job=9",
        "--no-input",
        "--dry-run",
    ]
    env = {
        **os.environ,
        "PIPELINE_MODULE": "tests.e2e.test_pipelines",
        "MOCK_HTTP_URL": f"{MOCK_URL}/webhook",
    }
    if os.environ.get("E2E_CLI_COVERAGE_RCFILE"):  # the e2e gate measures the command too
        env["COVERAGE_PROCESS_START"] = os.environ["E2E_CLI_COVERAGE_RCFILE"]

    shown = subprocess.run(command + params, capture_output=True, text=True, env=env, timeout=120)
    assert shown.returncode == 0, shown.stdout + shown.stderr
    assert "data.order_id 2" in shown.stdout, shown.stdout
    assert "7 failed and set aside" in shown.stdout
    assert "--json lists them all" in shown.stdout

    told = subprocess.run(
        [*command, *params, "--json"], capture_output=True, text=True, env=env, timeout=120
    )
    report = json.loads(told.stdout)
    assert report["records_failed"] == 7, told.stdout
    assert len(report["batches"][0]["failed_records"]) == 7


NO_PRICE: List[int] = []


@transformation("e2e_fr_price", per_record=True, on_error="keep")
def e2e_fr_price(record: Any, params: Any) -> Any:
    if record["id"] in NO_PRICE:
        raise ValueError("no price")
    return record


@transformation("e2e_fr_copy")
def e2e_fr_copy(records: Any, params: Any) -> Any:
    copies: List[Any] = []
    for record in records:
        copies.append({**record, "total": record["amount"] * 2})
    return copies


@transformation("e2e_fr_nameless", per_record=True, on_error="keep")
def e2e_fr_nameless(record: Any, params: Any) -> Any:
    return {"price": 10 / record["amount"]}


NO_STOCK: List[int] = []


@transformation("e2e_fr_stock", per_record=True, on_error="keep")
def e2e_fr_stock(record: Any, params: Any) -> Any:
    if record["id"] in NO_STOCK:
        raise ValueError("no stock")
    return record


@transformation("e2e_fr_add_up")
def e2e_fr_add_up(records: Any, params: Any) -> Any:
    records[0]["total"] = sum(record["amount"] for record in records)
    return records[:1]


@transformation("e2e_fr_adds_a_step")
def e2e_fr_adds_a_step(records: Any, params: Any) -> Any:
    LocalPipeline.steps = [e2e_fr_adds_a_step, e2e_fr_price]
    return records


@transformation("e2e_fr_asks_another")
async def e2e_fr_asks_another(records: Any, params: Any) -> Any:
    await e2e_fr_stock().apply_async([{"id": 900 + i} for i in range(9)], params)
    return records


@transformation("e2e_fr_drops_at_three", per_record=True, on_error="keep")
def e2e_fr_drops_at_three(record: Any, params: Any) -> Any:
    if record["id"] == 3:
        raise SkipJob("the tenant is off")
    return e2e_fr_price().apply([record], params)[0]


@transformation("e2e_fr_drops")
def e2e_fr_drops(records: Any, params: Any) -> Any:
    raise SkipJob("not today")


class Box:
    """A value with no ``==`` of its own."""

    def __init__(self, inside: Any) -> None:
        self.inside = inside


class Table:
    """Like a DataFrame: ``==`` answers no plain yes or no."""

    def __init__(self, inside: Any = None) -> None:
        self.inside = inside

    def __eq__(self, other: object) -> bool:
        raise ValueError("the truth value of a table is ambiguous")


TRIES: List[int] = []


@transformation("e2e_fr_second_try", retry=RetryConfig(max_attempts=2, min_wait_seconds=0.01))
def e2e_fr_second_try(records: Any, params: Any) -> Any:
    TRIES.append(len(records))
    if len(TRIES) == 1:
        records.clear()
        raise ConnectionError("the service was away")
    return records


HELD: List[Any] = []


@transformation("e2e_fr_holds", per_record=True)
def e2e_fr_holds(record: Any, params: Any) -> Any:
    return {**record, "value": HELD[0]}


@transformation("e2e_fr_looks")
def e2e_fr_looks(records: Any, params: Any) -> Any:
    return records


@transformation("e2e_fr_writes_ids_out")
def e2e_fr_writes_ids_out(records: Any, params: Any) -> Any:
    for record in records:
        record["amount"] = str(record["amount"])
    return records


class LocalPipeline(AbstractPipeline[Any]):
    name = "e2e_fr_local"
    record_key = "id"
    steps: List[Any] = []
    rows: List[Any] = []

    def define_source(self, runtime_params: Any) -> Any:
        return StaticSource(self.rows)

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return self.steps

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return console_destination()


class TestInAProjectsOwnTests:
    """The installed package's ``reflowfy.testing``, with no service."""

    @pytest.fixture(autouse=True)
    def local(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(LocalPipeline, "steps", [e2e_fr_price])
        monkeypatch.setattr(LocalPipeline, "rows", [{"id": i, "amount": 5} for i in range(1, 6)])
        NO_PRICE[:] = [2]
        NO_STOCK.clear()

    def test_a_run_and_a_step_hand_over_the_failed_records(self) -> None:
        LocalPipeline.steps = [e2e_fr_price, e2e_fr_copy]
        result = run_pipeline("e2e_fr_local")
        assert result.ok, result
        assert [kept.record for kept in result.failed_records] == [{"id": 2, "amount": 5}]
        assert result.failed_records[0].error.culprit_key == "id 2"
        assert [record["id"] for record in result.sent] == [1, 3, 4, 5]

        step = apply_transformation(e2e_fr_price, [{"id": 1}, {"id": 2}])
        assert [kept.position for kept in step.failed_records] == [1]

    def test_a_fixture_fails_when_other_records_do(self) -> None:
        fixture = record_fixture("e2e_fr_local")
        run_fixture(fixture)
        NO_PRICE[:] = [2, 3]
        with pytest.raises(AssertionError, match="failed_records"):
            run_fixture(fixture)

    def test_a_fixture_with_a_frozen_step_before_sets_the_same_ones_aside(
        self, tmp_path: Any
    ) -> None:
        LocalPipeline.steps = [e2e_fr_holds, e2e_fr_looks, e2e_fr_price]
        HELD[:] = [1]
        fixture = record_fixture("e2e_fr_local", freeze_steps=["e2e_fr_holds", "e2e_fr_looks"])
        path = fixture.save(tmp_path / "frozen.json")
        HELD.clear()  # a frozen step does not run again
        run_fixture(path)
        NO_PRICE[:] = [3]
        with pytest.raises(AssertionError, match="failed_records.*position: 1 → 2"):
            run_fixture(path)

    def test_the_error_of_a_failed_job_says_which_record_and_why(self) -> None:
        LocalPipeline.steps = [e2e_fr_copy, e2e_fr_copy, e2e_fr_price]
        lost = run_pipeline("e2e_fr_local")
        assert "(id 2)" in str(lost.error) and "made new records" in str(lost.error)

        LocalPipeline.rows = [{"id": 6}]
        batch = run_pipeline("e2e_fr_local")
        assert "(id 6)" in str(batch.error), batch.error

    def test_too_many_of_two_steps_together_fail_the_job(self) -> None:
        LocalPipeline.rows = [{"id": i, "amount": 5} for i in range(200)]
        LocalPipeline.steps = [e2e_fr_price, e2e_fr_stock]
        NO_PRICE[:] = range(60)
        assert len(run_pipeline("e2e_fr_local").failed_records) == 60
        NO_STOCK[:] = range(60, 120)
        lost = run_pipeline("e2e_fr_local")
        assert "more than 100" in str(lost.error), lost.error

        NO_PRICE[:] = range(101)
        LocalPipeline.steps = [e2e_fr_price]
        assert "more than 100" in str(run_pipeline("e2e_fr_local").error)

    def test_a_step_that_adds_records_up_or_is_listed_late_says_so(self) -> None:
        LocalPipeline.steps = [e2e_fr_add_up, e2e_fr_price]
        NO_PRICE[:] = [1]
        assert "changed them or runtime_params" in str(run_pipeline("e2e_fr_local").error)

        LocalPipeline.steps = [e2e_fr_adds_a_step]
        assert "did not list the step before" in str(run_pipeline("e2e_fr_local").error)

    @pytest.mark.parametrize(
        "value, step, followed",
        [
            (Box([1]), e2e_fr_looks, True),
            (Table(), e2e_fr_looks, True),
            ((threading.Lock(), [1]), e2e_fr_looks, True),
            (Table(lambda: 1), e2e_fr_looks, False),
            (None, e2e_fr_writes_ids_out, False),
        ],
        ids=["object", "table", "lock", "cannot be compared", "changed"],
    )
    def test_a_record_is_followed_through_a_batch_step_that_only_looks(
        self, value: Any, step: Any, followed: bool
    ) -> None:
        HELD[:] = [value]
        LocalPipeline.steps = [e2e_fr_holds, step, e2e_fr_price]
        result = run_pipeline("e2e_fr_local")
        if followed:
            assert [kept.record["id"] for kept in result.failed_records] == [2], result.error
        else:
            assert "changed them or runtime_params" in str(result.error)

    def test_and_through_one_that_worked_on_its_second_try(self) -> None:
        TRIES.clear()
        LocalPipeline.steps = [e2e_fr_second_try, e2e_fr_price]
        result = run_pipeline("e2e_fr_local")
        assert TRIES == [5, 5] and result.ok, result
        assert [kept.record["id"] for kept in result.failed_records] == [2]

    def test_a_record_without_the_key_is_named_by_its_place(self) -> None:
        LocalPipeline.steps = [e2e_fr_nameless]
        LocalPipeline.rows = [{"amount": 5}, {"amount": 0}]
        (kept,) = run_pipeline("e2e_fr_local").failed_records
        assert (kept.position, kept.error.culprit_key) == (1, None)

    def test_a_step_that_drops_the_job_keeps_what_it_failed_on(self) -> None:
        LocalPipeline.steps = [e2e_fr_drops_at_three]
        result = run_pipeline("e2e_fr_local")
        assert result.ok and result.sent == []
        assert [kept.record["id"] for kept in result.failed_records] == [2]

    def test_a_step_may_call_another_on_records_of_its_own(self) -> None:
        LocalPipeline.steps = [e2e_fr_asks_another, e2e_fr_price]
        result = run_pipeline("e2e_fr_local")
        assert [kept.record["id"] for kept in result.failed_records] == [2]

    def test_a_job_whose_failed_records_leave_nothing_to_drop_fails(self) -> None:
        LocalPipeline.steps = [e2e_fr_price, e2e_fr_drops]
        NO_PRICE[:] = [2, 3]
        assert run_pipeline("e2e_fr_local").ok
        NO_PRICE[:] = [1, 2, 3, 4, 5]
        assert "(id 1)" in str(run_pipeline("e2e_fr_local").error)

    def test_a_setting_that_cannot_work_is_refused(self) -> None:
        with pytest.raises(ValueError, match="'fail', 'skip' or 'keep'"):
            transformation(per_record=True, on_error=cast(Any, "kep"))(e2e_fr_untouched)
        with pytest.raises(ValueError, match="record_key must be the name of a field"):
            type("Wrong", (LocalPipeline,), {"name": "e2e_fr_wrong", "record_key": 3})()


def e2e_fr_untouched(record: Any, params: Any) -> Any:
    return record
