"""``on_error="keep"``: a job sends its good records and sets the failed ones aside.

The steps (which fetched record failed, and what must be held back with it), the worker on a
real (SQLite) database, and the manager that lists the records and runs only them again.
"""

import asyncio
import json
import threading
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Any, Dict, List

import pytest
from fastapi.testclient import TestClient

import reflowfy.reflow_manager.app as app_module
from reflowfy import SkipJob, SkipRecord, transformation
from reflowfy.core import record_steps
from reflowfy.core.exceptions import TransformationError
from reflowfy.core.job_retry import JobRetryConfig
from reflowfy.core.literal import LiteralStr
from reflowfy.core.pipeline_starts import start_pipeline
from reflowfy.core.registry import pipeline_registry
from reflowfy.core.retry import RetryConfig, copied
from reflowfy.core.start_buffer import collect_starts
from reflowfy.execution import transformation_runner
from reflowfy.execution.content_dedup import RecordsInFlight
from reflowfy.execution.kept_records import _unchanged
from reflowfy.execution.job_runner import run_job_records
from reflowfy.execution.transformation_runner import AppliedStep
from reflowfy.observability import metrics
from reflowfy.reflow_manager.content_dedup_scheduler import purge_expired_executions
from reflowfy.reflow_manager import failed_records as manager_records
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.failed_records import retry_failed_records
from reflowfy.reflow_manager.lifecycle import build_summary
from reflowfy.reflow_manager.manager import ReflowManager
from reflowfy.sources.static import StaticSource
from reflowfy.store.db_clock import utc_now
from reflowfy.store.models import Execution, FailedRecord, Job, PipelineStart, ProcessedRecord
from reflowfy.testing import apply_transformation
from reflowfy.worker import failed_records as storage
from reflowfy.worker.executor import WorkerExecutor
from reflowfy.worker.job_stats import JobStats, add_steps, step_entry

# As pytest names it (no package here): a second name would register its steps twice.
import test_record_rate_parking as parking_tests

pytestmark = pytest.mark.real_claim

PIPE = parking_tests.PIPE
_events = parking_tests._events
_ids = parking_tests._ids
_job = parking_tests._job
_payload = parking_tests._payload
_propagate_logs = parking_tests._propagate_logs
_PushChild = parking_tests._PushChild
_run = parking_tests._run
_Sent = parking_tests._Sent
_short_slices = parking_tests._short_slices
db = parking_tests.db
db_file = parking_tests.db_file

#: The ids the steps below fail on.
bad: List[int] = []


def _fails(record: Any) -> None:
    if record["id"] in bad:
        raise ValueError(f"no price for postgresql://u:hunter2@h/{record['id']}")


@transformation("fr_price", per_record=True, on_error="keep")
def price(record: Any, params: Any) -> Any:
    record["touched"] = True  # in place: the record set aside must be as it was fetched
    _fails(record)
    return record


@transformation("fr_price_async", per_record=True, on_error="keep")
async def price_async(record: Any, params: Any) -> Any:
    _fails(record)
    return record


@transformation("fr_price_part", per_record=True, on_error="keep")
def price_part(record: Any, params: Any) -> Any:
    if record["id"] in bad and record.get("part") == 1:
        raise ValueError("no price")
    return record


@transformation("fr_explode", per_record=True)
def explode(record: Any, params: Any) -> Any:
    return [{**record, "part": part} for part in range(2)]


@transformation("fr_reverse")
def reverse(records: Any, params: Any) -> Any:
    return list(reversed(records))


@transformation("fr_rebuild")
def rebuild(records: Any, params: Any) -> Any:
    return [dict(record) for record in records]


class Table:
    """As an array: it compares its items, and that has no truth value."""

    def __init__(self, items: List[int]) -> None:
        self.items = items

    def __eq__(self, other: object) -> Any:
        raise ValueError("the truth value of an array is ambiguous")


class Slots:
    __slots__ = ("value",)

    def __init__(self, value: int) -> None:
        self.value = value


@transformation("fr_drop_job")
def drop_job(records: Any, params: Any) -> Any:
    raise SkipJob("not today")


@transformation("fr_drop_first", per_record=True)
def drop_first(record: Any, params: Any) -> Any:
    return None if record["id"] == 0 else record


@transformation("fr_order_lines", per_record=True)
def order_lines(record: Any, params: Any) -> Any:
    return [record] * 40 if record["id"] == 11 else record


@transformation("fr_ask", per_record=True)
def ask(record: Any, params: Any) -> Any:
    start_pipeline(_PushChild.name, records=[{"id": record["id"]}])
    return record


@pytest.fixture(autouse=True)
def _nothing_fails():
    bad.clear()
    yield
    bad.clear()


def _pipe(steps: Any, destination: Any = None, **attributes: Any) -> Any:
    return SimpleNamespace(
        name=PIPE,
        define_transformations=steps if callable(steps) else lambda records, params: steps,
        define_destination=lambda records, params: destination,
        **{"record_key": "id", **attributes},
    )


def _use(monkeypatch: Any, destination: Any, steps: Any, **attributes: Any) -> None:
    pipe = _pipe(steps, destination, **attributes)
    real_get = pipeline_registry.get
    monkeypatch.setattr(
        pipeline_registry, "get", lambda name: pipe if name == PIPE else real_get(name)
    )


def _steps_on(records: List[Any], *steps: Any, params: Any = None, **attributes: Any) -> Any:
    """The records that came out, and those set aside."""
    source = StaticSource(records)
    _, out, applied, _ = run_job_records(
        source, _pipe(list(steps), _Sent(), **attributes), params or {}
    )
    return out, [kept for step in applied for kept in step.kept]


def _records(count: int) -> List[Dict[str, Any]]:
    return [{"id": i} for i in range(count)]


class TestTheSteps:
    @pytest.mark.parametrize("step", [price, price_async])
    def test_the_others_go_on_and_the_failed_one_is_kept_as_it_was_fetched(self, step) -> None:
        bad[:] = [1]
        out, (kept,) = _steps_on(_records(3), step)
        assert _ids(out) == [0, 2]
        assert (kept.position, kept.record) == (1, {"id": 1})
        assert "record 2 (id 1): ValueError: no price for" in str(kept.error)
        assert kept.error.culprit_key == "id 1"

    def test_it_is_traced_through_steps_that_reorder_drop_and_multiply(self) -> None:
        bad[:] = [2]
        out, (kept,) = _steps_on(_records(4), drop_first, reverse, explode, price_part)
        # Its other part is held back with it: run again, it makes both.
        assert [(r["id"], r["part"]) for r in out] == [(3, 0), (3, 1), (1, 0), (1, 1)]
        assert (kept.position, kept.record) == (2, {"id": 2})

    def test_after_a_step_that_made_new_records_the_job_fails_and_says_why(self) -> None:
        bad[:] = [1]
        with pytest.raises(TransformationError, match="made new records") as failed:
            _steps_on(_records(3), rebuild, price)
        assert failed.value.culprit_key == "id 1"

    def test_one_that_others_were_added_up_into_is_not_kept_alone(self) -> None:
        @transformation("fr_add_up")
        def add_up(records: Any, params: Any) -> Any:
            records[1]["total"] = sum(r["id"] for r in records)
            return records[1:2]

        bad[:] = [1]
        with pytest.raises(TransformationError, match="made new records, or changed them"):
            _steps_on(_records(3), add_up, price)

    def test_a_batch_step_that_leaves_records_out_is_followed(self) -> None:
        @transformation("fr_batch_followed")
        def followed(records: Any, params: Any) -> Any:
            return records[1:]

        bad[:] = [1]
        _, (kept,) = _steps_on(_records(3), followed, price)
        assert (kept.position, kept.record) == (1, {"id": 1})

    @pytest.mark.parametrize("failing", [1, 2])
    @pytest.mark.parametrize("at", [1, 2])
    def test_lines_added_up_are_not_lost_wherever_they_are_left_out(
        self, failing: int, at: int
    ) -> None:
        @transformation("fr_add_and_mark")
        def add_and_mark(records: Any, params: Any) -> Any:
            records[1]["total"] = 3
            records[2]["merged"] = True
            return records

        @transformation("fr_unmarked")
        def unmarked(records: Any, params: Any) -> Any:
            return [r for r in records if not r.get("merged") or failing == 2 and at == 1]

        bad[:] = [failing]
        steps = [add_and_mark, price]
        steps.insert(at, unmarked)
        with pytest.raises(TransformationError, match="made new records, or changed them"):
            _steps_on(_records(4), *steps)

    def test_a_sum_made_after_the_step_leaves_the_failed_one_whole(self) -> None:
        @transformation("fr_add_up_later")
        def add_up_later(records: Any, params: Any) -> Any:
            records[0]["total"] = sum(r["id"] for r in records)
            return records[:1]

        bad[:] = [2]
        out, (kept,) = _steps_on(_records(4), price, add_up_later)
        assert (out[0]["total"], kept.record) == (4, {"id": 2})

    def test_a_total_put_in_the_params_ends_it_too(self) -> None:
        @transformation("fr_total_in_params")
        def total(records: Any, params: Any) -> Any:
            params["total"] = sum(r["id"] for r in records)
            return records[1:2]

        bad[:] = [1]
        with pytest.raises(TransformationError, match="changed them or runtime_params"):
            _steps_on(_records(3), total, price)

    def test_a_client_in_the_params_hides_no_sum(self) -> None:
        @transformation("fr_client_first")
        def client_first(records: Any, params: Any) -> Any:
            return tuple(records)

        @transformation("fr_sum_beside_a_client")
        def add_up(records: Any, params: Any) -> Any:
            records[1]["total"] = sum(r["id"] for r in records)
            return records[1:2]

        bad[:] = [1]
        client = {"client": threading.Lock()}
        _, (kept,) = _steps_on(_records(3), client_first, client_first, price, params=client)
        assert kept.record == {"id": 1}
        with pytest.raises(TransformationError, match="made new records, or changed them"):
            _steps_on(_records(3), client_first, add_up, price, params=client)

    def test_what_counts_as_changed(self) -> None:
        class Plain:
            def __init__(self, value: Any) -> None:
                self.value = value

        class Odd:
            def __eq__(self, other: object) -> bool:
                raise TypeError("no")

        nan, lock = float("nan"), threading.Lock()
        kinds = [{"a": [1, (2.5, nan)]}, {"a": Plain([1])}, {"a": lock}, {"a": datetime.now()}]
        kinds += [{"a": Table([1])}, {"a": Slots(1)}]
        assert _unchanged(kinds, copied(kinds))
        assert _unchanged((kinds, {}), copied((kinds, {})))
        for now, was in [
            ({"a": 1}, {"a": True}),
            ({"a": 1}, {"b": 1}),
            ([1], [1, 2]),
            (Plain(1), Plain(2)),
            (Odd(), Odd()),
            (Table([1]), Table([2])),
            (Slots(1), Slots(2)),
        ]:
            assert not _unchanged([now], [was])

    def test_a_batch_step_that_was_retried_is_followed(self) -> None:
        tries: List[int] = []

        @transformation(
            "fr_flaky_filter",
            retry=RetryConfig(max_attempts=2, multiplier=0, min_wait_seconds=0),
        )
        def flaky(records: Any, params: Any) -> Any:
            tries.append(1)
            if len(tries) == 1:
                raise TimeoutError
            return records[1:]

        bad[:] = [2]
        out, (kept,) = _steps_on(_records(4), flaky, price)
        assert (kept.position, _ids(out)) == (2, [1, 3])

    def test_a_step_listed_after_the_first_one_ran_says_so(self) -> None:
        def later(records: Any, params: Any) -> Any:
            first, params["asked"] = "asked" not in params, True
            return [drop_first] if first else [drop_first, price]

        bad[:] = [1]
        pipe = _pipe(later, _Sent())
        with pytest.raises(TransformationError, match="did not list the step before"):
            run_job_records(StaticSource(_records(3)), pipe, {})

    def test_a_step_that_calls_another_on_records_of_its_own(self) -> None:
        @transformation("fr_batch_calls")
        async def calls(records: Any, params: Any) -> Any:
            await price_async().apply_async([{"id": 50 + i} for i in range(9)], params)
            return records

        @transformation("fr_record_calls", per_record=True)
        async def record_calls(record: Any, params: Any) -> Any:
            await price_async().apply_async([{"id": 50 + i} for i in range(9)], params)
            start_pipeline(_PushChild.name, records=[{"id": record["id"]}])
            return record

        bad[:] = [1]
        with collect_starts() as starts:
            out, (kept,) = _steps_on(_records(3), calls, record_calls, price)
        assert (kept.position, _ids(out)) == (1, [0, 2])
        assert [r.records for r in starts.requests] == [[{"id": 0}], [{"id": 2}]]

    def test_the_limit_is_the_jobs_and_not_a_steps(self, monkeypatch) -> None:
        @transformation("fr_second", per_record=True, on_error="keep")
        def second(record: Any, params: Any) -> Any:
            if record["id"] == 3:
                raise KeyError("sku")
            return record

        monkeypatch.setattr(transformation_runner, "MAX_KEPT_PER_JOB", 1)
        bad[:] = [0]
        with pytest.raises(TransformationError, match="more than"):
            _steps_on(_records(5), price, second)

    def test_a_login_in_its_name_is_masked(self) -> None:
        bad[:] = [1]
        records = [{"id": 1, "url": "https://u:hunter2@h/1"}, {"id": 2, "url": "https://h/2"}]
        _, (kept,) = _steps_on(records, price, record_key="url")
        assert kept.error.culprit_key == "url https://u:***@h/1"

    def test_records_that_are_one_object_cannot_be_told_apart(self) -> None:
        bad[:] = [1]
        one = {"id": 1}

        @transformation("fr_twice")
        def twice(records: Any, params: Any) -> Any:
            return [records[0], records[0]]

        out, kept = _steps_on([one, {"id": 2}], twice, price)
        assert out == []  # both are the first one's
        assert [k.position for k in kept] == [0]

    def test_a_job_whose_every_record_failed_fails(self) -> None:
        bad[:] = [0, 1]
        with pytest.raises(TransformationError, match=r"record 1 \(id 0\)"):
            _steps_on(_records(2), price)

    @pytest.mark.parametrize("step", [price, price_async])
    def test_with_too_many_failed_records_the_job_fails(self, monkeypatch, step) -> None:
        monkeypatch.setattr(record_steps, "MAX_KEPT_PER_JOB", 2)
        bad[:] = [0, 1, 2]
        with pytest.raises(TransformationError, match="more than"):
            _steps_on(_records(9), step)

    def test_a_wrong_return_type_is_no_bad_record(self) -> None:
        @transformation("fr_wrong", per_record=True, on_error="keep")
        def wrong(record: Any, params: Any) -> Any:
            return "text" if record["id"] else record

        with pytest.raises(TransformationError, match="RecordContractError") as failed:
            _steps_on(_records(2), wrong)
        assert "more than" not in str(failed.value)

    def test_two_steps_may_each_keep_one(self) -> None:
        @transformation("fr_later", per_record=True, on_error="keep")
        def later(record: Any, params: Any) -> Any:
            if record["id"] == 3:
                raise KeyError("sku")
            return record

        bad[:] = [0]
        out, kept = _steps_on(_records(5), price, later)
        assert _ids(out) == [1, 2, 4]
        assert [(k.position, k.error.transformation_name) for k in kept] == [
            (0, "fr_price"),
            (3, "fr_later"),
        ]

    def test_a_position_in_a_slice_becomes_its_position_in_the_job(self) -> None:
        bad[:] = [1]
        _, (kept,) = _steps_on(_records(2), price)
        step = AppliedStep("s", 0.0, 2, 1, kept=(kept,))
        assert step.moved(5).kept[0].position == 6
        assert step.moved(0) is step

    def test_apply_transformation_shows_them(self) -> None:
        bad[:] = [1]
        result = apply_transformation(price(), _records(2))
        records, skip_reasons = result
        assert (_ids(records), skip_reasons) == ([0], {})
        assert [kept.position for kept in result.failed_records] == [1]


def _failed(db: Any) -> List[Any]:
    db.expire_all()
    return db.query(FailedRecord).order_by(FailedRecord.position).all()


def _execution(db: Any) -> Any:
    db.expire_all()
    return db.query(Execution).filter(Execution.execution_id == "e").one()


class TestTheWorker:
    async def test_the_job_completes_and_its_failed_records_are_stored(
        self, db, db_file, monkeypatch, caplog
    ) -> None:
        bad[:] = [1, 3]
        out = _Sent()
        _use(monkeypatch, out, [price])
        count = metrics.records_failed_total.labels(pipeline=PIPE, transformation="fr_price")
        before = count._value.get()

        assert await _run(db_file, _payload(5, rate=None)) is True

        job = _job(db)
        assert (job.state, _ids(out.sent)) == ("completed", [0, 2, 4])
        assert (job.stats["records_failed"], job.stats["records_output"]) == (2, 3)
        assert job.stats["steps"][0]["records_failed"] == 2
        first, second = _failed(db)
        assert (first.job_id, first.position, first.record) == ("j", 1, {"id": 1})
        assert (first.record_key, first.transformation) == ("id 1", "fr_price")
        assert (first.error_type, first.size_bytes) == ("ValueError", len('{"id": 1}'))
        assert "hunter2" not in first.error_message and "no price" in first.error_message
        assert second.position == 3
        # The job that runs them again counts them in records_in.
        run = _execution(db)
        assert (run.records_in, run.records_out, run.records_failed) == (3, 3, 2)
        assert count._value.get() - before == 2
        logs = _events(caplog, "record_failed")
        assert [(log.record_key, log.error_type) for log in logs] == [
            ("id 1", "ValueError"),
            ("id 3", "ValueError"),
        ]
        assert "hunter2" not in caplog.text

    async def test_the_line_of_a_failed_job_names_the_record(
        self, db, db_file, monkeypatch, caplog
    ) -> None:
        bad[:] = [0]
        _use(monkeypatch, _Sent(), [price])
        assert await _run(db_file, _payload(1, rate=None)) is False
        (log,) = _events(caplog, "job_failed")
        assert log.record_key == "id 0"
        assert "(id 0)" in _job(db).error_message

    async def test_a_job_that_fails_later_keeps_none_apart(self, db, db_file, monkeypatch) -> None:
        """All of it runs again, the failed record too: stored, it would be sent twice."""
        bad[:] = [1]
        _use(monkeypatch, _Sent(fail_after=0, error=RuntimeError("down")), [price])
        assert await _run(db_file, _payload(3, rate=None)) is False
        assert (_job(db).state, _failed(db)) == ("failed", [])
        assert "records_failed" not in _job(db).stats
        assert _execution(db).records_failed == 0

    async def test_nor_one_that_job_retry_runs_again(self, db, db_file, monkeypatch) -> None:
        bad[:] = [1]
        _use(monkeypatch, _Sent(fail_after=0, error=TimeoutError()), [price])
        retry = JobRetryConfig(max_retries=1, backoff_seconds=0).to_dict()
        payload = _payload(3, rate=None)
        payload["metadata"]["job_retry"] = retry
        assert await _run(db_file, payload) is False
        assert (_job(db).state, _failed(db)) == ("pending", [])

    async def test_a_job_dropped_without_them_still_stores_them(
        self, db, db_file, monkeypatch
    ) -> None:
        bad[:] = [1]
        _use(monkeypatch, _Sent(), [price, drop_job])
        assert await _run(db_file, _payload(3, rate=None)) is True
        assert (_job(db).state, [r.position for r in _failed(db)]) == ("completed", [1])
        assert _job(db).stats["skip_reason"] == "not today"
        assert db.query(Execution).one().records_in == 0  # the job that runs it again counts it

    @pytest.mark.parametrize("sync", [True, False])
    async def test_a_step_that_drops_the_job_stores_what_it_had_failed_on(
        self, db, db_file, monkeypatch, sync: bool
    ) -> None:
        def look_up(record: Any, params: Any) -> Any:
            if record["id"] == 2:
                raise SkipJob("the tenant is off")
            if record["id"] == 0:
                raise TimeoutError
            return record

        async def look_up_async(record: Any, params: Any) -> Any:
            return look_up(record, params)

        step = transformation("fr_drops", per_record=True, on_error="keep")(look_up)
        if not sync:
            step = transformation(
                "fr_drops_async", per_record=True, on_error="keep", concurrency=1
            )(look_up_async)
        _use(monkeypatch, _Sent(), [step])
        assert await _run(db_file, _payload(4, rate=None)) is True
        assert (_job(db).state, [r.position for r in _failed(db)]) == ("completed", [0])
        assert _job(db).stats["records_failed"] == 1

    async def test_a_drop_does_not_hide_that_every_record_failed(
        self, db, db_file, monkeypatch
    ) -> None:
        bad[:] = [0, 1, 2]
        _use(monkeypatch, _Sent(), [price, drop_job])
        assert await _run(db_file, _payload(3, rate=None)) is False
        assert (_job(db).state, _failed(db)) == ("failed", [])

    async def test_a_drop_in_a_later_slice_stores_the_place_in_the_job(
        self, db, db_file, monkeypatch
    ) -> None:
        bad[:] = [7]

        @transformation("fr_drop_nine", per_record=True)
        def drop_nine(record: Any, params: Any) -> Any:
            if record["id"] == 8:
                raise SkipJob("the rest is not wanted")
            return record

        _use(monkeypatch, _Sent(), [price, drop_nine])
        for _ in range(5):
            if _job(db).state == "pending":
                assert await _run(db_file, _payload()) is True
        assert (_job(db).state, [r.position for r in _failed(db)]) == ("completed", [7])

    async def test_a_job_sent_in_slices_whose_every_record_failed_fails(
        self, db, db_file, monkeypatch
    ) -> None:
        bad[:] = range(12)
        _use(monkeypatch, _Sent(), [price])
        ran = [await _run(db_file, _payload())]
        while _job(db).state == "pending":
            ran.append(await _run(db_file, _payload()))
        assert (ran[-1], _job(db).state) == (False, "failed")
        assert "every record of the job failed" in _job(db).error_message

    async def test_the_limit_is_the_jobs_and_not_a_slices(self, db, db_file, monkeypatch) -> None:
        monkeypatch.setattr(storage, "MAX_KEPT_PER_JOB", 1)
        bad[:] = [1, 7]
        _use(monkeypatch, _Sent(), [price])
        assert await _run(db_file, _payload()) is True
        while _job(db).state == "pending":
            await _run(db_file, _payload())
        assert (_job(db).state, [r.position for r in _failed(db)]) == ("failed", [1])
        assert "more than 1 of the job's records failed" in _job(db).error_message

    async def test_a_failed_record_starts_no_pipeline(self, db, db_file, monkeypatch) -> None:
        bad[:] = [1]
        _use(monkeypatch, _Sent(), [ask, price])
        assert await _run(db_file, _payload(3, rate=None)) is True
        (start,) = db.query(PipelineStart).all()
        assert start.records == [{"id": 0}, {"id": 2}]

    async def test_a_deduplicated_job_stores_them_and_claims_none(
        self, db, db_file, monkeypatch
    ) -> None:
        bad[:] = [1]
        _use(monkeypatch, _Sent(), [price], enable_duplicate_records=False)
        payload = _payload(3, rate=None, dedup_check=True)
        assert await _run(db_file, payload) is True
        assert db.query(ProcessedRecord).count() == 2
        db.add(Job(job_id="k", execution_id="e", job_payload={}, state="pending"))
        db.commit()
        assert await _run(db_file, payload, job_id="k") is True
        assert _job(db, "k").state == "deduplicated"
        assert [(r.job_id, r.position) for r in _failed(db)] == [("j", 1), ("k", 1)]

    async def test_a_job_that_waits_for_another_ones_records_keeps_none_apart(
        self, db, db_file, monkeypatch
    ) -> None:
        bad[:] = [1]
        _use(monkeypatch, _Sent(), [price], enable_duplicate_records=False)
        payload = _payload(3, rate=None, dedup_check=True)
        assert await _run(db_file, payload) is True
        db.query(Job).filter(Job.job_id == "j").update(
            {"state": "running", "updated_at": datetime.utcnow() + timedelta(hours=1)}
        )
        db.query(FailedRecord).delete()
        db.add(Job(job_id="k", execution_id="e", job_payload={}, state="pending"))
        db.commit()
        assert await _run(db_file, payload, job_id="k") is True
        assert (_job(db, "k").state, _failed(db)) == ("pending", [])
        assert "records_failed" not in _job(db, "k").stats

    async def test_a_job_sent_in_slices_stores_each_slices(self, db, db_file, monkeypatch) -> None:
        bad[:] = [1, 7]
        out = _Sent()
        _use(monkeypatch, out, [price])
        assert await _run(db_file, _payload()) is True
        assert (_job(db).state, [r.position for r in _failed(db)]) == ("pending", [1])
        for _ in range(5):
            if _job(db).state == "pending":
                assert await _run(db_file, _payload()) is True
        assert (_job(db).state, _ids(out.sent)) == ("completed", [0, 2, 3, 4, 5, 6, 8, 9, 10, 11])
        assert [(r.position, r.record) for r in _failed(db)] == [(1, {"id": 1}), (7, {"id": 7})]
        assert _job(db).stats["records_failed"] == 2
        assert (_execution(db).records_in, _execution(db).records_failed) == (10, 2)

    async def test_a_job_saved_transformed_stores_them_with_its_plan(
        self, db, db_file, monkeypatch
    ) -> None:
        """The later deliveries do not transform again: stored at the end, they were gone."""
        bad[:] = [7]
        out = _Sent(fail_after=0, error=RuntimeError("down"))
        _use(monkeypatch, out, [reverse, price])
        assert await _run(db_file, _payload()) is False
        assert ([r.position for r in _failed(db)], _execution(db).records_failed) == ([7], 1)
        assert _job(db).stats["records_failed"] == 1

        db.query(Job).update({"state": "pending"})
        db.commit()
        out.fail_after = None
        for _ in range(5):
            if _job(db).state == "pending":
                assert await _run(db_file, _payload()) is True
        assert (_job(db).state, len(out.sent)) == ("completed", 11)
        assert (len(_failed(db)), _execution(db).records_failed) == (1, 1)
        assert (_job(db).stats["records_failed"], _execution(db).records_in) == (1, 11)

    async def test_stored_once_however_often_it_is_written(self, db, db_file, monkeypatch) -> None:
        """The answer to a commit can be lost, and the write done again."""
        bad[:] = [1]
        _, kept = _steps_on(_records(2), price)
        executor = parking_tests.WorkerExecutor(database_url=f"sqlite+aiosqlite:///{db_file}")
        try:
            for _ in range(2):
                async with executor._async_session() as session:
                    await storage.insert_failed(session, "e", "j", kept)
                    await session.commit()
        finally:
            await executor.close()
        assert (len(_failed(db)), _execution(db).records_failed) == (1, 1)

    @pytest.mark.parametrize(
        "limit, fits",
        [
            ("0.00002", False),  # 20 bytes: the other run has 15 of them
            ("0.00003", True),
            ("0", True),  # no limit
            (" ", True),  # 1024
        ],
    )
    async def test_all_runs_together_have_a_limit(
        self, db, db_file, monkeypatch, limit, fits
    ) -> None:
        failed = {"transformation": "t", "error_type": "E", "error_message": "m"}
        other = {"execution_id": "other", "job_id": "o", **failed}
        db.add(FailedRecord(position=0, record={"id": 9}, size_bytes=15, **other))
        # Ran again and went well: it takes nothing any more.
        db.add(Job(job_id="r", execution_id="other", job_payload={}, state="completed"))
        db.add(FailedRecord(position=1, record={}, size_bytes=900, retry_job_id="r", **other))
        db.commit()
        monkeypatch.setenv("FAILED_RECORDS_MAX_MB", limit)
        bad[:] = [1]
        out = _Sent()
        _use(monkeypatch, out, [price])
        assert await _run(db_file, _payload(3, rate=None)) is fits
        assert _ids(out.sent) == ([0, 2] if fits else [])
        if not fits:
            why = "the failed records of all runs already take 15 bytes"
            assert f"{why} (at most 21: FAILED_RECORDS_MAX_MB)" in _job(db).error_message
            assert _execution(db).records_failed in (None, 0)

    @pytest.mark.parametrize(
        "limit, value, why",
        [
            ("MAX_JOB_BYTES", 5, "the job's failed records take 9 bytes, more than 5"),
            ("MAX_RUN_RECORDS", 1, "the run already keeps 1 failed records"),
            ("MAX_RUN_BYTES", 10, "the run's failed records already take 9 bytes"),
        ],
    )
    async def test_past_a_limit_the_job_fails_before_it_sends(
        self, db, db_file, monkeypatch, limit, value, why
    ) -> None:
        db.add(
            FailedRecord(
                job_id="other",
                position=0,
                execution_id="e",
                transformation="t",
                error_type="E",
                error_message="m",
                record={"id": 9},
                size_bytes=9,
            )
        )
        db.commit()
        monkeypatch.setattr(storage, limit, value)
        bad[:] = [1]
        out = _Sent()
        _use(monkeypatch, out, [price])
        assert await _run(db_file, _payload(3, rate=None)) is False
        assert out.sent == []
        job = _job(db)
        assert (job.state, job.stats["error_type"]) == ("failed", "ValueError")
        assert "(id 1)" in job.error_message and why in job.error_message

    def test_a_record_that_is_not_json_fails_the_job(self) -> None:
        bad[:] = [1]
        _, (kept,) = _steps_on(_records(2), price)
        kept.record["price"] = float("nan")
        with pytest.raises(TransformationError, match=r"it is not JSON \(ValueError\)"):
            storage.check_room([kept], storage.Stored(), None)

    def test_two_deliveries_of_a_job_add_up(self) -> None:
        entry = step_entry(AppliedStep("s", 0.0, 3, 1, records_failed=2))
        assert add_steps([entry], [entry])[0]["records_failed"] == 4
        assert "records_failed" not in step_entry(AppliedStep("s", 0.0, 3, 3))
        assert "records_failed" not in JobStats().to_dict()


# ----- the manager ---------------------------------------------------------------------------


@pytest.fixture
def client(db):
    app_module.app.dependency_overrides[app_module.get_reflow_manager] = lambda: ReflowManager(
        db, execution_mode="local"
    )
    yield TestClient(app_module.app)
    app_module.app.dependency_overrides.clear()


@pytest.fixture
def resumed(monkeypatch) -> List[str]:
    started: List[str] = []
    monkeypatch.setattr(app_module, "_resume_on_thread_of_its_own", started.append)
    return started


async def _ran(db: Any, db_file: str, monkeypatch: Any, out: Any, *ids: int, **more: Any) -> None:
    """The run's one job ran, and set ``ids`` aside; then the run ended."""
    bad[:] = ids
    _use(monkeypatch, out, [price])
    payload = _payload(5, rate=None, job_params={"region": "eu"}, **more)
    db.query(Job).update({"job_payload": payload})
    db.commit()
    assert await _run(db_file, payload) is True
    db.query(Execution).update({"state": "completed", "total_jobs": 1, "completed_at": utc_now()})
    db.commit()


async def _retry_fails_to_send(db: Any, db_file: str, monkeypatch: Any, client: Any, *steps: Any):
    """Ten failed records run again under a record rate, and two of them fail again. The
    destination goes down once it has the first slice; its job, and what arrived."""
    bad[:] = range(2, 12)
    out = _Sent()
    _use(monkeypatch, out, list(steps))
    db.query(Job).update({"job_payload": _payload()})
    db.commit()
    while _job(db).state == "pending":
        assert await _run(db_file, _payload()) is True
    db.query(Execution).update({"state": "completed", "total_jobs": 1})
    db.commit()
    client.post("/executions/e/retry-failed-records")
    (retry,) = db.query(Job).filter(Job.state == "pending").all()
    job_id, payload = retry.job_id, retry.job_payload
    bad[:] = [5, 7]
    out.sent.clear()
    out.fail_after, out.error = (0 if reverse in steps else 4), RuntimeError("down")
    while _job(db, job_id).state == "pending":
        await _run(db_file, payload, job_id=job_id)
    row = _job(db, job_id)
    assert (row.state, row.parked_sent) == ("failed", 0)
    db.query(Execution).update({"state": "failed"})
    db.commit()
    return job_id, out


class TestRunningThemAgain:
    async def test_only_they_run_again_in_the_same_run(
        self, db, db_file, monkeypatch, client, resumed, caplog
    ) -> None:
        caplog.set_level("INFO")
        out = _Sent()
        await _ran(db, db_file, monkeypatch, out, 1, 3)

        rows = client.get("/executions/e/failed-records").json()
        assert [(r["position"], r["record_key"]) for r in rows] == [(1, "id 1"), (3, "id 3")]
        assert "record" not in rows[0] and rows[0]["retry_job_id"] is None
        assert client.get("/executions/e/stats").json()["records_failed"] == 2

        answer = client.post("/executions/e/retry-failed-records")
        assert answer.json() == {"execution_id": "e", "requeued": 2, "left": 0}
        assert resumed == ["e"]
        run = _execution(db)
        assert (run.state, run.total_jobs, run.records_failed) == ("running", 2, 0)
        (kept,) = client.get("/executions/e/stats").json()["idle_periods"]
        assert (kept["state"], kept["total_jobs"]) == ("completed", 1)
        assert (kept["jobs_completed"], kept["jobs_failed"]) == (1, 0)
        assert (kept["jobs_requeued"], kept["records_requeued"]) == (0, 2)
        (new,) = db.query(Job).filter(Job.job_id != "j").all()
        assert (new.state, new.batch_number, new.attempts) == ("pending", 1, 0)
        assert new.job_payload["job_id"] == new.job_id
        assert new.job_payload["job_params"] == {"region": "eu"}
        assert [r.retry_job_id for r in _failed(db)] == [new.job_id] * 2
        (log,) = _events(caplog, "failed_records_requeued")
        assert (log.records, log.jobs) == (2, 1)

        bad.clear()  # what made them fail is fixed
        out.sent.clear()
        assert await _run(db_file, new.job_payload, job_id=new.job_id) is True
        assert _ids(out.sent) == [1, 3]
        run = _execution(db)
        assert (run.records_in, run.records_out) == (5, 5)  # each counted once

        # Nothing is left: the run stays as it is.
        db.query(Execution).update({"state": "completed"})
        db.commit()
        again = client.post("/executions/e/retry-failed-records").json()
        assert (again["requeued"], resumed, _execution(db).state) == (0, ["e"], "completed")

    async def test_a_retry_needs_no_room_for_what_it_runs_again(
        self, db, db_file, monkeypatch, client, resumed
    ) -> None:
        """The limit is reached, and running them again is how to make room."""
        out = _Sent()
        await _ran(db, db_file, monkeypatch, out, 1, 3)
        first = {"execution_id": "e", "job_payload": _job(db).job_payload, "state": "completed"}
        failed = {"transformation": "t", "error_type": "E", "error_message": "m", "size_bytes": 9}
        for name in ("j2", "j3"):
            db.add(Job(job_id=name, batch_number=1, **first))
            for i in (1, 3):
                row = {"job_id": name, "position": i, "execution_id": "e", "record": {"id": i}}
                db.add(FailedRecord(**row, **failed))
        db.commit()
        monkeypatch.setenv("FAILED_RECORDS_MAX_MB", "0.000001")  # lowered since: 1 byte
        client.post("/executions/e/retry-failed-records")
        retries = db.query(Job).filter(Job.state == "pending").all()
        assert len(retries) == 3
        bad[:] = [3]
        out.sent.clear()
        for job_id, payload in [(job.job_id, job.job_payload) for job in retries]:
            assert await _run(db_file, payload, job_id=job_id) is True
        assert _ids(out.sent) == [1, 1, 1]
        assert len([r for r in _failed(db) if r.retry_job_id is None]) == 3

    async def test_the_contents_of_those_a_job_before_had_sent_are_deleted_too(
        self, db, db_file, monkeypatch, client, resumed
    ) -> None:
        monkeypatch.setattr("reflowfy.store.failed_rows._JOBS_AT_ONCE", 1)
        await _ran(db, db_file, monkeypatch, _Sent(), 1, 3)
        client.post("/executions/e/retry-failed-records")
        db.query(Job).filter(Job.job_id != "j").update({"state": "deduplicated"})
        db.commit()
        assert ExecutionManager(db).end_execution("e", "completed") is not None
        assert [r.record for r in _failed(db)] == [None, None]

    async def test_the_contents_of_those_that_went_well_are_deleted_as_the_run_ends(
        self, db, db_file, monkeypatch, client, resumed, caplog
    ) -> None:
        caplog.set_level("INFO")
        await _ran(db, db_file, monkeypatch, _Sent(), 1, 3)
        client.post("/executions/e/retry-failed-records")
        (new,) = db.query(Job).filter(Job.job_id != "j").all()
        new_id, payload = new.job_id, new.job_payload
        bad[:] = [3]
        assert await _run(db_file, payload, job_id=new_id) is True
        db.expire_all()
        assert ExecutionManager(db).end_execution("e", "completed") is not None

        contents = {(r.job_id, r.position): r.record for r in _failed(db)}
        assert contents == {("j", 1): None, ("j", 3): None, (new_id, 1): {"id": 3}}
        db.expire_all()
        again = db.get(Job, new_id).job_payload
        assert again["source"] == {"type": "StaticSource", "config": {"records": []}}
        assert {**again, "source": None} == {**payload, "source": None}
        (log,) = _events(caplog, "failed_records_deleted")
        assert log.records == 2

        # The one that failed twice still runs again, with its record.
        assert client.post("/executions/e/retry-failed-records").json()["requeued"] == 1
        (last,) = db.query(Job).filter(Job.state == "pending").all()
        assert last.job_payload["source"]["config"]["records"] == [{"id": 3}]
        assert last.job_payload["job_params"] == {"region": "eu"}

    @pytest.mark.parametrize("state", ["failed", "cancelled", "running"])
    async def test_but_not_of_those_whose_retry_did_not_complete(
        self, db, db_file, monkeypatch, client, resumed, state
    ) -> None:
        await _ran(db, db_file, monkeypatch, _Sent(), 1)
        client.post("/executions/e/retry-failed-records")
        db.query(Job).filter(Job.job_id != "j").update({"state": state})
        db.commit()
        ExecutionManager(db).end_execution("e", "failed")
        assert [r.record for r in _failed(db)] == [{"id": 1}]

    async def test_a_run_ends_also_when_they_cannot_be_deleted(
        self, db, monkeypatch, caplog
    ) -> None:
        def broken(*_: Any) -> int:
            raise RuntimeError("the database is away")

        told: List[str] = []
        monkeypatch.setattr("reflowfy.reflow_manager.execution.forget_sent", broken)
        monkeypatch.setattr(
            ExecutionManager, "_notify_terminal", lambda self, run, state: told.append(state)
        )
        db.query(Execution).update({"state": "running"})
        db.commit()
        assert ExecutionManager(db).end_execution("e", "completed") is not None
        assert (_execution(db).state, told) == ("completed", ["completed"])
        assert len(_events(caplog, "failed_records_not_deleted")) == 1

    async def test_one_that_fails_again_is_set_aside_again(
        self, db, db_file, monkeypatch, client, resumed
    ) -> None:
        await _ran(db, db_file, monkeypatch, _Sent(), 1, 3)
        client.post("/executions/e/retry-failed-records")
        (new,) = db.query(Job).filter(Job.job_id != "j").all()
        new_id = new.job_id
        bad[:] = [3]
        assert await _run(db_file, new.job_payload, job_id=new_id) is True
        assert _execution(db).records_failed == 1
        rows = client.get("/executions/e/failed-records").json()  # the one waiting first
        assert [(r["record_key"], r["retry_job_id"]) for r in rows] == [
            ("id 3", None),
            ("id 1", new_id),
            ("id 3", new_id),
        ]
        assert [
            r["position"]
            for r in client.get("/executions/e/failed-records?limit=1&offset=1").json()
        ] == [1]

    async def test_a_run_still_going_needs_no_new_loop(
        self, db, db_file, monkeypatch, client, resumed
    ) -> None:
        await _ran(db, db_file, monkeypatch, _Sent(), 1)
        db.query(Execution).update({"state": "running"})
        db.commit()
        assert client.post("/executions/e/retry-failed-records").json()["requeued"] == 1
        assert resumed == []
        assert db.query(Job).filter(Job.state == "pending").count() == 1

    async def test_more_than_one_call_takes_are_one_retry(
        self, db, db_file, monkeypatch, client, resumed
    ) -> None:
        """The answer's ``left`` asks to call again: the run is open by then."""
        for limit in ("MAX_RETRIED", "_READ_AT_ONCE"):
            monkeypatch.setattr(manager_records, limit, 1)
        await _ran(db, db_file, monkeypatch, _Sent(), 1, 3)
        for left in (1, 0):
            answer = client.post("/executions/e/retry-failed-records").json()
            assert (answer["requeued"], answer["left"]) == (1, left)
        (kept,) = client.get("/executions/e/stats").json()["idle_periods"]
        assert (kept["total_jobs"], kept["records_requeued"]) == (1, 2)
        assert _execution(db).total_jobs == 3

    @pytest.mark.parametrize(
        "state, planned, why", [("paused", True, "paused"), ("running", False, "planning")]
    )
    def test_not_while_it_is_paused_or_planned(
        self, db, client, resumed, state, planned, why
    ) -> None:
        db.query(Execution).update({"state": state, "plan_complete": planned})
        db.commit()
        answer = client.post("/executions/e/retry-failed-records")
        assert answer.status_code == 409 and why in answer.json()["detail"]

    def test_of_an_unknown_run_and_of_one_without_any(self, client, resumed) -> None:
        assert client.get("/executions/nope/failed-records").status_code == 404
        assert client.post("/executions/nope/retry-failed-records").status_code == 404
        assert client.get("/executions/e/failed-records").json() == []

    @pytest.mark.parametrize("parked_sent", [None, 0])
    async def test_a_cancelled_retry_gives_them_back(
        self, db, db_file, monkeypatch, client, resumed, caplog, parked_sent
    ) -> None:
        caplog.set_level("INFO")
        out = _Sent()
        await _ran(db, db_file, monkeypatch, out, 1, 3)
        text = {"id": 3, "q": "{{ 6*7 }}"}
        db.query(FailedRecord).filter_by(position=3).update({"record": text})
        db.commit()
        client.post("/executions/e/retry-failed-records")
        db.query(Job).filter(Job.job_id != "j").update({"parked_sent": parked_sent})
        db.commit()
        assert client.post("/executions/e/cancel").json()["cancelled_jobs"] == 1

        assert _execution(db).records_failed == 2
        rows = [(r.position, r.record, r.retry_job_id) for r in _failed(db)]
        assert rows == [(1, {"id": 1}, None), (3, text, None)]
        (log,) = _events(caplog, "failed_records_returned")
        assert log.records == 2

        assert client.post("/executions/e/retry-failed-records").json()["requeued"] == 2
        (new,) = db.query(Job).filter(Job.state == "pending").all()
        bad.clear()
        out.sent.clear()
        assert await _run(db_file, new.job_payload, job_id=new.job_id) is True
        assert _ids(out.sent) == [1, 3] and out.sent[1]["q"] == "{{ 6*7 }}"

    @pytest.mark.parametrize("tokens", [0, 5])
    async def test_a_retry_in_hand_as_its_run_ends_gives_them_back_if_it_sent_none(
        self, db, db_file, monkeypatch, client, resumed, tokens
    ) -> None:
        await _ran(db, db_file, monkeypatch, _Sent(), 1, 3)
        client.post("/executions/e/retry-failed-records")
        (new,) = db.query(Job).filter(Job.job_id != "j").all()
        worker = WorkerExecutor(database_url=f"sqlite+aiosqlite:///{db_file}")
        db.query(Job).filter(Job.job_id != "j").update({"state": "running", "claimed_by": "w"})
        db.commit()
        stats = JobStats()
        stats.claim_token = "w"
        stats.ending = metrics.JobOutcome.RECORD_RATE_STOPPED
        stats.records_output = tokens
        await worker._save_outcome("e", new.job_id, stats)
        await worker.close()
        assert db.query(Job).filter(Job.state == "cancelled").count() == 1
        assert _execution(db).records_failed == (2 if tokens == 0 else 0)
        waiting = [r.position for r in _failed(db) if r.retry_job_id is None]
        assert waiting == ([1, 3] if tokens == 0 else [])

    async def test_one_cancelled_half_way_sends_none_twice(
        self, db, db_file, monkeypatch, client, resumed
    ) -> None:
        await _ran(db, db_file, monkeypatch, _Sent(), 1, 3)
        client.post("/executions/e/retry-failed-records")
        db.query(Job).filter(Job.job_id != "j").update({"parked_sent": 1, "processed_records": 1})
        db.commit()
        client.post("/executions/e/cancel")
        assert _execution(db).records_failed == 0
        states = {r["retry_state"] for r in client.get("/executions/e/failed-records").json()}
        assert states == {"cancelled"}

    async def test_a_cancelled_retry_gives_each_back_once(
        self, db, db_file, monkeypatch, client, resumed
    ) -> None:
        """A job transformed whole stores what fails again with its plan, before it sends."""
        _, out = await _retry_fails_to_send(db, db_file, monkeypatch, client, reverse, price)
        assert _execution(db).records_failed == 2

        answer = client.post("/executions/e/retry-failed-records")  # that job has them all still
        assert answer.status_code == 409 and "not sent anything yet" in answer.json()["detail"]
        assert client.post("/executions/e/retry-failed").json()["requeued"] == 1
        assert client.post("/executions/e/cancel").json()["cancelled_jobs"] == 1
        waiting = [r.record["id"] for r in _failed(db) if r.retry_job_id is None]
        assert (out.sent, sorted(waiting)) == ([], list(range(2, 12)))
        assert (_execution(db).records_failed, len(_failed(db))) == (10, 10)
        assert client.post("/executions/e/retry-failed-records").json()["requeued"] == 10

    async def test_also_when_a_worker_had_it_in_hand(
        self, db, db_file, monkeypatch, client, resumed
    ) -> None:
        steps = (reverse, price)
        job_id, _ = await _retry_fails_to_send(db, db_file, monkeypatch, client, *steps)
        db.query(Job).filter_by(job_id=job_id).update({"state": "running", "claimed_by": "w"})
        db.commit()
        stats = JobStats()
        stats.claim_token, stats.parked_sent = "w", 0
        stats.ending = metrics.JobOutcome.RECORD_RATE_STOPPED
        worker = WorkerExecutor(database_url=f"sqlite+aiosqlite:///{db_file}")
        await worker._save_outcome("e", job_id, stats)
        await worker.close()
        waiting = [r.record["id"] for r in _failed(db) if r.retry_job_id is None]
        assert (sorted(waiting), _execution(db).records_failed) == (list(range(2, 12)), 10)

    async def test_once_it_sent_what_failed_again_runs_alone(
        self, db, db_file, monkeypatch, client, resumed
    ) -> None:
        steps = (reverse, price)
        job_id, out = await _retry_fails_to_send(db, db_file, monkeypatch, client, *steps)
        out.fail_after = 5
        client.post("/executions/e/retry-failed")
        while _job(db, job_id).state == "pending":
            await _run(db_file, _job(db, job_id).job_payload, job_id=job_id)
        row = _job(db, job_id)
        assert row.state == "failed" and 0 < row.processed_records < 8
        assert client.post("/executions/e/retry-failed-records").json()["requeued"] == 2

    async def test_a_retry_whose_worker_died_runs_on_in_the_run_opened_again(
        self, db, db_file, monkeypatch, client, resumed
    ) -> None:
        steps = (reverse, price)
        job_id, out = await _retry_fails_to_send(db, db_file, monkeypatch, client, *steps)
        db.query(Job).filter_by(job_id=job_id).update({"state": "running", "claimed_by": "gone"})
        db.commit()
        resumed.clear()
        answer = client.post("/executions/e/retry-failed-records")
        assert answer.status_code == 409 and "is open again" in answer.json()["detail"]
        assert (_execution(db).state, resumed) == ("running", ["e"])
        answer = client.post("/executions/e/retry-failed-records")
        assert answer.status_code == 409 and "let it finish" in answer.json()["detail"]
        assert resumed == ["e"]
        # The run's loop takes it back, and it runs on from its plan.
        db.query(Job).filter_by(job_id=job_id).update({"state": "pending", "claimed_by": None})
        db.commit()
        out.fail_after = None
        while _job(db, job_id).state == "pending":
            assert await _run(db_file, _job(db, job_id).job_payload, job_id=job_id) is True
        assert sorted(_ids(out.sent)) == [2, 3, 4, 6, 8, 9, 10, 11]
        assert client.post("/executions/e/retry-failed-records").json()["requeued"] == 2

    async def test_a_plan_that_could_not_be_read_forgets_no_slice_it_sent(
        self, db, db_file, monkeypatch, client, resumed
    ) -> None:
        bad[:] = range(2, 12)
        out = _Sent()
        _use(monkeypatch, out, [price])
        db.query(Job).update({"job_payload": _payload()})
        db.commit()
        while _job(db).state == "pending":
            assert await _run(db_file, _payload()) is True
        db.query(Execution).update({"state": "completed", "total_jobs": 1})
        db.commit()
        client.post("/executions/e/retry-failed-records")
        (retry,) = db.query(Job).filter(Job.state == "pending").all()
        job_id, payload = retry.job_id, retry.job_payload
        bad.clear()
        out.sent.clear()
        assert await _run(db_file, payload, job_id=job_id) is True
        first = _ids(out.sent)
        assert first and _job(db, job_id).state == "pending"

        async def unread(*_: Any) -> None:
            raise RuntimeError("statement timeout")

        with monkeypatch.context() as patched:
            patched.setattr(WorkerExecutor, "_load_park_plan", unread)
            assert await _run(db_file, payload, job_id=job_id) is False
        assert _job(db, job_id).processed_records == len(first)
        assert client.post("/executions/e/retry-failed").json()["requeued"] == 1
        client.post("/executions/e/cancel")
        assert [r for r in _failed(db) if r.retry_job_id is None] == []
        assert (_execution(db).records_failed, _ids(out.sent)) == (0, first)

    async def test_an_ordinary_job_cancelled_keeps_what_it_set_aside(
        self, db, db_file, monkeypatch, client
    ) -> None:
        await _ran(db, db_file, monkeypatch, _Sent(), 1, 3)
        db.query(Job).update({"state": "pending", "processed_records": 0})
        db.query(Execution).update({"state": "running"})
        db.commit()
        assert client.post("/executions/e/cancel").json()["cancelled_jobs"] == 1
        assert [r.position for r in _failed(db)] == [1, 3]
        assert _execution(db).records_failed == 2

    @pytest.mark.parametrize("sent", [0, 4])
    @pytest.mark.parametrize("by", ["cancel", "its rate", "another job"])
    async def test_a_slice_another_job_had_sent_is_not_one_it_sent(
        self, db, db_file, monkeypatch, client, resumed, by, sent
    ) -> None:
        """Its position moved on over it; what the job sent itself is what counts."""
        await _ran(db, db_file, monkeypatch, _Sent(), 1, 3)
        client.post("/executions/e/retry-failed-records")
        (new,) = db.query(Job).filter(Job.job_id != "j").all()
        job_id, so_far = new.job_id, {"records_output": sent}
        db.query(Job).filter_by(job_id=job_id).update(
            {"parked_sent": 5, "processed_records": sent, "stats": so_far}
        )
        db.commit()
        if by == "cancel":
            client.post("/executions/e/cancel")
        else:
            db.query(Job).filter_by(job_id=job_id).update({"state": "running", "claimed_by": "w"})
            db.query(Execution).update({"state": "cancelled"})
            db.commit()
            stats = JobStats()
            stats.claim_token, stats.parked_sent, stats.previous_stats = "w", 5, so_far
            worker = WorkerExecutor(database_url=f"sqlite+aiosqlite:///{db_file}")
            if by == "its rate":
                stats.ending = metrics.JobOutcome.RECORD_RATE_STOPPED
                await worker._save_outcome("e", job_id, stats)
            else:
                await worker._wait_for_other_job(job_id, stats, RecordsInFlight(1, ["o"]))
            await worker.close()
        assert _job(db, job_id).state == "cancelled"
        waiting = [r.position for r in _failed(db) if r.retry_job_id is None]
        assert (waiting, _execution(db).records_failed) == (([], 0) if sent else ([1, 3], 2))

    @pytest.mark.parametrize("in_hand", [False, True])
    async def test_a_retry_that_went_whole_after_its_first_slice_sends_none_twice(
        self, db, db_file, monkeypatch, client, resumed, in_hand
    ) -> None:
        """Its position is 0 again, though a slice was sent."""
        steps = (price, order_lines)
        job_id, out = await _retry_fails_to_send(db, db_file, monkeypatch, client, *steps)
        assert _ids(out.sent) == [2, 3, 4, 6]
        if in_hand:
            db.query(Job).filter_by(job_id=job_id).update({"state": "running"})
            db.commit()
            stats = JobStats()
            row = _job(db, job_id)
            stats.claim_token, stats.parked_sent, stats.previous_stats = (
                row.claimed_by,
                0,
                row.stats,
            )
            stats.ending = metrics.JobOutcome.RECORD_RATE_STOPPED
            worker = WorkerExecutor(database_url=f"sqlite+aiosqlite:///{db_file}")
            await worker._save_outcome("e", job_id, stats)
            await worker.close()
        else:
            client.post("/executions/e/retry-failed")
            client.post("/executions/e/cancel")
        assert _job(db, job_id).state == "cancelled"
        waiting = [r.record["id"] for r in _failed(db) if r.retry_job_id is None]
        assert (waiting, _execution(db).records_failed) == ([5, 7], 2)

    async def test_a_large_number_goes_in_parts(self, db, db_file, monkeypatch) -> None:
        from reflowfy.reflow_manager import failed_records

        monkeypatch.setattr(failed_records, "MAX_RETRIED", 2)
        monkeypatch.setattr(failed_records, "_READ_AT_ONCE", 1)
        await _ran(db, db_file, monkeypatch, _Sent(), 1, 2, 3)
        assert retry_failed_records(db, "e") == (2, 1, True, 0)
        assert _execution(db).records_failed == 1
        assert retry_failed_records(db, "e") == (1, 0, False, 0)

    async def test_a_record_is_data_and_never_a_template(self, db, db_file, monkeypatch) -> None:
        out = _Sent()
        await _ran(db, db_file, monkeypatch, out, 1)
        text = {"id": 1, "q": "{{ 6*7 }}"}
        db.query(FailedRecord).update({"record": text})
        db.commit()
        retry_failed_records(db, "e")
        (new,) = db.query(Job).filter(Job.job_id != "j").all()
        assert "$literal" in json.dumps(new.job_payload["source"])
        bad.clear()
        out.sent.clear()
        assert await _run(db_file, new.job_payload, job_id=new.job_id) is True
        assert out.sent[0]["q"] == "{{ 6*7 }}" and not isinstance(out.sent[0]["q"], LiteralStr)

    async def test_the_end_hook_is_told(self, db, db_file, monkeypatch) -> None:
        await _ran(db, db_file, monkeypatch, _Sent(), 1)
        summary = build_summary(db, _execution(db))
        assert (summary.records_in, summary.records_out, summary.records_failed) == (4, 4, 1)

    async def test_a_run_with_some_is_kept_as_long_as_a_failed_one(
        self, db, db_file, monkeypatch
    ) -> None:
        await _ran(db, db_file, monkeypatch, _Sent(), 1)
        ended = datetime(2026, 12, 20)
        db.query(Execution).update({"completed_at": ended})
        db.commit()

        def purge(hours: int) -> int:
            now = ended + timedelta(hours=hours)
            return purge_expired_executions(db, 24, now=now, failed_retention_hours=168).executions

        assert (purge(30), len(_failed(db))) == (0, 1)
        assert (purge(200), len(_failed(db))) == (1, 0)


def test_a_skip_is_not_a_failure() -> None:
    @transformation("fr_skip", per_record=True, on_error="keep")
    async def skip(record: Any, params: Any) -> Any:
        await asyncio.sleep(0)
        if record["id"] == 1:
            raise SkipRecord("test order")
        return record

    out, kept = _steps_on(_records(3), skip)
    assert (_ids(out), kept) == ([0, 2], [])
