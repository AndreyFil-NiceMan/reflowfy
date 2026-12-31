"""A rate-limited job transformed one slice at a time (``JobSlices``, ``worker/parking.py``).

The case it was built for: 200 ids a job, each turned into a 5 MB record by a
transformation, at a few records a minute. Transforming the job first saved 1 GB in one
row, read back for every slice. Now the row holds the ids. Same worker, database and
helpers as ``test_record_rate_parking.py``: slices of 5 records.
"""

import json
from datetime import date, timedelta
from types import SimpleNamespace
from typing import Any, Dict, List

import pytest
from typing_extensions import Required

from reflowfy import (
    RuntimeParams,
    SkipJob,
    SkipRecord,
    elastic_source,
    mock_source,
    transformation,
)
from reflowfy.core.abstract_pipeline import params_from_typeddict
from reflowfy.core.pipeline_starts import start_pipeline
from reflowfy.core.delivery import report_sent
from reflowfy.core.registry import pipeline_registry
from reflowfy.destinations.decorators import destination as record_destination
from reflowfy.destinations.pipeline import pipeline_destination
from reflowfy.execution.job_runner import JobSlices, _copy, run_job_records_async
from reflowfy.execution.transformation_runner import AppliedStep, add_pass, per_record_steps
from reflowfy.sources.static import StaticSource
from reflowfy.transformations.base import RecordTransformation
from reflowfy.store.models import Job, JobRecordChunk, PipelineStart
from reflowfy.worker import parking
from reflowfy.worker.executor import WorkerExecutor, _Resume
from reflowfy.worker.job_stats import JobStats, merge_parked_stats, step_entry
from reflowfy.worker.parking import ParkPlan
from reflowfy.worker.record_claims import RecordClaims

# As pytest names it (no package here): a second name would register its steps twice.
import test_record_rate_parking as parking_tests

pytestmark = pytest.mark.real_claim

# Its helpers and fixtures: pytest finds a fixture by its name in this module.
PIPE = parking_tests.PIPE
RATE = parking_tests.RATE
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

BIG = "x" * 10_000
calls: List[Any] = []


@transformation("slice_enlarge", per_record=True)
def enlarge(record: Any, params: Any) -> Any:
    calls.append(record["id"])
    record["body"] = BIG  # in place: the saved id must not grow
    params["seen"] = params.get("seen", 0) + 1
    return record


def _use(monkeypatch, destination: Any, steps: Any, **attributes: Any) -> List[int]:
    """Register the test pipeline; returns how many records each define_destination saw."""
    calls.clear()
    seen: List[int] = []

    def define_destination(records: Any, params: Any) -> Any:
        seen.append(len(records))
        return destination

    pipe = SimpleNamespace(
        name=PIPE,
        define_transformations=steps if callable(steps) else lambda records, params: steps,
        define_destination=define_destination,
        **attributes,
    )
    real_get = pipeline_registry.get
    monkeypatch.setattr(
        pipeline_registry, "get", lambda name: pipe if name == PIPE else real_get(name)
    )
    return seen


async def _finish(db, db_file, payload: Dict[str, Any], most: int = 12) -> Any:
    for _ in range(most):
        assert await _run(db_file, payload) is True
        if _job(db).state != "pending":
            break
    return _job(db)


def _steps(job: Any) -> List[Any]:
    """What the job's row says each step did."""
    return [
        (s["name"], s["records_in"], s["records_out"], s.get("skip_reasons"))
        for s in job.stats["steps"]
    ]


@pytest.mark.parametrize("chunks", ["0", "1"])
async def test_only_the_slice_being_sent_is_transformed(db, db_file, monkeypatch, caplog, chunks):
    monkeypatch.setenv("REFLOWFY_PARK_CHUNKS", chunks)
    caplog.set_level("INFO")
    out = _Sent()
    seen = _use(monkeypatch, out, [enlarge])

    assert await _run(db_file, _payload()) is True
    job = _job(db)
    assert (job.state, job.parked_sent, calls) == ("pending", 5, [0, 1, 2, 3, 4])
    saved = json.dumps(job.parked_records) + json.dumps(
        [c.records for c in db.query(JobRecordChunk).all()]
    )
    assert "body" not in saved and '"id": 11' in saved
    assert "seen" not in job.parked_records["runtime_params"]
    assert job.stats["transformed_per_slice"] is True

    job = await _finish(db, db_file, _payload())
    assert (job.state, job.parked_records, job.parked_sent) == ("completed", None, None)
    assert db.query(JobRecordChunk).count() == 0
    assert _ids(out.sent) == calls == list(range(12))  # each once, in order
    assert all(r["body"] == BIG for r in out.sent)
    assert seen == [5, 5, 2]
    assert _steps(job) == [("slice_enlarge", 12, 12, None)]  # one step, not one a slice
    assert (job.stats["records_input"], job.stats["records_output"]) == (12, 12)
    assert job.stats["record_rate_parks"] == 2
    (plan,) = _events(caplog, "record_rate_plan_saved")
    assert plan.transformed_per_slice is True and plan.plan_records == 12
    assert plan.plan_bytes < 1000


async def test_a_crash_mid_slice_transforms_and_sends_that_slice_again(db, db_file, monkeypatch):
    out = _Sent(fail_after=7, error=parking_tests.WORKER_DIES)
    _use(monkeypatch, out, [enlarge])
    await _run(db_file, _payload())
    await parking_tests._dies(out, _run(db_file, _payload()))
    job = _job(db)
    assert job.parked_sent == 5
    job.state = "pending"  # the lease sweep
    db.commit()
    out.fail_after = None

    assert (await _finish(db, db_file, _payload())).state == "completed"
    assert _ids(out.sent) == [0, 1, 2, 3, 4, 5, 6, 5, 6, 7, 8, 9, 10, 11]


@pytest.mark.parametrize("choice, per_slice", [(None, False), (True, True)])
async def test_a_batch_step_is_sliced_only_when_the_pipeline_says_so(
    db, db_file, monkeypatch, choice, per_slice
):
    sizes: List[int] = []

    @transformation("slice_batch")
    def batch(records: Any, params: Any) -> Any:
        sizes.append(len(records))
        return records

    out = _Sent()
    _use(monkeypatch, out, [batch], transform_per_slice=choice)
    job = await _finish(db, db_file, _payload())
    assert job.state == "completed" and _ids(out.sent) == list(range(12))
    assert sizes == ([5, 5, 2] if per_slice else [12])


async def test_a_pipeline_can_keep_transforming_the_whole_job(db, db_file, monkeypatch, caplog):
    monkeypatch.setattr(parking, "LARGE_PLAN_BYTES", 1000)
    out = _Sent()
    _use(monkeypatch, out, [enlarge], transform_per_slice=False)
    await _run(db_file, _payload())
    assert calls == list(range(12))
    assert _job(db).parked_records["records"][11]["body"] == BIG
    (plan,) = _events(caplog, "record_rate_plan_saved")  # a warning: it is large
    assert plan.levelname == "WARNING" and "transform_per_slice" in plan.getMessage()


async def test_slices_whose_records_are_all_skipped_are_passed_over(db, db_file, monkeypatch):
    @transformation("slice_filter", per_record=True)
    def only_last(record: Any, params: Any) -> Any:
        if record["id"] < 11:
            raise SkipRecord("early")
        return record

    out = _Sent()
    seen = _use(monkeypatch, out, [only_last])
    assert await _run(db_file, _payload()) is True
    job = _job(db)
    assert (job.state, _ids(out.sent), seen) == ("completed", [11], [1])
    assert job.stats["record_skip_reasons"] == {"early": 11}


async def test_a_router_that_skips_a_whole_slice_goes_on_to_the_next(db, db_file, monkeypatch):
    out = _Sent()

    @record_destination(per_record=True)
    def router(record: Any, params: Any) -> Any:
        if record["id"] < 5:
            raise SkipRecord("not wanted")
        return out

    _use(monkeypatch, router, [enlarge])
    assert await _run(db_file, _payload()) is True
    assert (_job(db).parked_sent, _ids(out.sent)) == (10, [5, 6, 7, 8, 9])
    job = await _finish(db, db_file, _payload())
    assert _steps(job) == [
        ("slice_enlarge", 12, 12, None),
        (router().name, 12, 7, {"not wanted": 5}),
    ]


def _dropping(at: int) -> Any:
    @transformation("slice_drop", per_record=True)
    def drop(record: Any, params: Any) -> Any:
        if record["id"] == at:
            raise SkipJob("enough", extra={"at": at})
        start_pipeline(_PushChild.name, records=[{"id": record["id"]}])
        return record

    return drop


async def test_a_job_dropped_after_a_slice_keeps_what_was_sent(db, db_file, monkeypatch):
    out = _Sent()
    _use(monkeypatch, out, [_dropping(7)])
    job = await _finish(db, db_file, _payload())
    assert (job.state, job.parked_records, _ids(out.sent)) == ("completed", None, [0, 1, 2, 3, 4])
    assert (job.stats["skip_reason"], job.stats["records_output"]) == ("enough", 5)
    assert job.stats["transformed_per_slice"] is True
    (start,) = db.query(PipelineStart).all()
    assert _ids(start.records) == [0, 1, 2, 3, 4]


async def test_a_job_dropped_in_its_first_slice_sends_and_starts_nothing(db, db_file, monkeypatch):
    out = _Sent()
    _use(monkeypatch, out, [_dropping(3)])
    job = await _finish(db, db_file, _payload())
    assert (job.state, out.sent, db.query(PipelineStart).count()) == ("completed", [], 0)


async def test_the_starts_of_every_slice_are_saved_once(db, db_file, monkeypatch):
    out = _Sent(fail_after=7, error=parking_tests.WORKER_DIES)
    _use(monkeypatch, out, [_dropping(99)])
    await _run(db_file, _payload())
    await parking_tests._dies(out, _run(db_file, _payload()))
    _job(db).state = "pending"
    db.commit()
    out.fail_after = None
    assert (await _finish(db, db_file, _payload())).state == "completed"
    (start,) = db.query(PipelineStart).all()
    assert sorted(_ids(start.records)) == list(range(12))


async def test_a_crash_in_the_first_slice_does_not_double_its_starts(db, db_file, monkeypatch):
    out = _Sent(fail_after=2, error=parking_tests.WORKER_DIES)
    _use(monkeypatch, out, [_dropping(99)])
    await parking_tests._dies(out, _run(db_file, _payload()))
    job = _job(db)
    assert (job.parked_sent, job.parked_records["starts"]) == (0, [])
    job.state = "pending"
    db.commit()
    out.fail_after = None
    await _finish(db, db_file, _payload())
    (start,) = db.query(PipelineStart).all()
    assert sorted(_ids(start.records)) == list(range(12))


@pytest.mark.parametrize("many", [0, 6])
async def test_records_a_step_multiplies_are_saved_as_transformed(db, db_file, monkeypatch, many):
    # Record ``many`` becomes 12: more than one delivery may send.
    @transformation("slice_explode", per_record=True)
    def explode(record: Any, params: Any) -> Any:
        calls.append(record["id"])
        copies = 12 if record["id"] == many else 1
        return [{"id": record["id"], "n": n} for n in range(copies)]

    out = _Sent()
    _use(monkeypatch, out, [explode])
    job = await _finish(db, db_file, _payload())
    assert job.state == "completed"
    assert calls == list(range(12))
    assert [(r["id"], r["n"]) for r in out.sent] == [
        (i, n) for i in range(12) for n in range(12 if i == many else 1)
    ]
    assert (job.stats["records_input"], job.stats["records_output"]) == (12, 23)


async def test_a_job_sending_to_a_pipeline_is_transformed_whole(db, db_file, monkeypatch):
    seen = _use(monkeypatch, pipeline_destination(_PushChild.name), [enlarge])
    assert await _run(db_file, _payload()) is True
    assert (_job(db).state, seen) == ("completed", [5, 12])
    (start,) = db.query(PipelineStart).all()
    assert _ids(start.records) == list(range(12)) == calls


async def test_a_batch_step_that_turns_up_later_starts_the_job_over(db, db_file, monkeypatch):
    sizes: List[int] = []

    @transformation("slice_late_batch")
    def late(records: Any, params: Any) -> Any:
        sizes.append(len(records))
        return records

    out = _Sent()
    _use(
        monkeypatch,
        out,
        lambda records, params: [enlarge, late] if params.get("seen") else [enlarge],
    )
    job = await _finish(db, db_file, _payload())
    assert job.state == "completed" and _ids(out.sent) == list(range(12))
    assert sizes == [5, 12]
    assert "transformed_per_slice" not in job.stats


async def test_a_plan_that_cannot_be_saved_sends_nothing(db, db_file, monkeypatch):
    out = _Sent()
    _use(monkeypatch, out, [enlarge])

    async def refuse(*_: Any, **__: Any) -> bool:
        return False

    monkeypatch.setattr(WorkerExecutor, "_save_park_plan", refuse)
    assert await _run(db_file, _payload()) is False
    assert (_job(db).state, out.sent) == ("failed", [])
    assert "without saving the records it has left" in _job(db).error_message


async def test_a_lifted_limit_transforms_and_sends_the_rest(db, db_file, monkeypatch):
    from reflowfy.reflow_manager.rate_limiter import RateLimiter
    from reflowfy.store.token_bucket import record_bucket_key

    out = _Sent()
    seen = _use(monkeypatch, out, [enlarge])
    await _run(db_file, _payload())
    RateLimiter(db).set_bucket_rate(record_bucket_key(PIPE, "e"), 0)
    db.commit()
    assert await _run(db_file, _payload()) is True
    assert (_job(db).state, seen, _ids(out.sent)) == ("completed", [5, 7], list(range(12)))


async def test_a_window_past_the_loaded_chunk_is_read(db, db_file, monkeypatch):
    # A resumed slice that skips all its records reads the next one from the chunks.
    monkeypatch.setenv("REFLOWFY_PARK_CHUNKS", "1")

    @transformation("slice_middle", per_record=True)
    def not_the_middle(record: Any, params: Any) -> Any:
        return None if 5 <= record["id"] < 10 else record

    out = _Sent()
    _use(monkeypatch, out, [not_the_middle])
    await _run(db_file, _payload())
    assert await _run(db_file, _payload()) is True
    assert (_job(db).state, _ids(out.sent)) == ("completed", [0, 1, 2, 3, 4, 10, 11])


async def test_saved_records_gone_between_two_slices_fail_the_job(db, db_file, monkeypatch):
    monkeypatch.setenv("REFLOWFY_PARK_CHUNKS", "1")
    dropped: List[Any] = []

    @transformation("slice_gone", per_record=True)
    def gone(record: Any, params: Any) -> Any:
        return None if dropped else record

    out = _Sent()
    _use(monkeypatch, out, [gone])
    await _run(db_file, _payload())
    dropped.append(1)
    load = WorkerExecutor._load_park_plan

    async def once(self: Any, job_id: str, offset: int = 0, limit: Any = None) -> Any:
        return await load(self, job_id, offset, limit) if offset == 5 else None

    monkeypatch.setattr(WorkerExecutor, "_load_park_plan", once)
    assert await _run(db_file, _payload()) is False
    assert "saved records are gone" in _job(db).error_message


def _slices() -> JobSlices:
    return JobSlices(size=2, whole_job=lambda *_: False, can_save=parking.can_save_untransformed)


def _pipe(steps: Any, **attributes: Any) -> Any:
    return SimpleNamespace(
        name=PIPE,
        define_transformations=steps,
        define_destination=lambda records, params: _Sent(),
        **attributes,
    )


async def test_what_is_not_sliced() -> None:
    from reflowfy.core.abstract_pipeline import AbstractPipeline

    class Decides(AbstractPipeline[Any]):
        name = "slice_decides"

        def should_apply_transformation(self, *_: Any) -> bool:
            return True

        def define_source(self, params: Any) -> Any: ...
        def define_transformations(self, records: Any, params: Any) -> Any:
            return [enlarge]

        def define_destination(self, records: Any, params: Any) -> Any: ...

    def broken(records: Any, params: Any) -> Any:
        raise KeyError("x")

    three = [{"id": i} for i in range(3)]
    assert await _slices().begin(_pipe(lambda r, p: [enlarge]), three, {}) is True
    assert await _slices().begin(_pipe(lambda r, p: [enlarge]), three[:2], {}) is False  # short
    assert await _slices().begin(_pipe(lambda r, p: []), three, {}) is False  # no steps
    assert await _slices().begin(_pipe(broken), three, {}) is False  # the run raises it
    assert await _slices().begin(Decides(), three, {}) is False  # decides on the batch
    # What JSON cannot hold cannot be saved: sent whole.
    assert await _slices().begin(_pipe(lambda r, p: [enlarge]), three, {"o": object()}) is False
    assert await _slices().begin(_pipe(lambda r, p: [enlarge]), [float("nan")] * 3, {}) is False


async def test_the_record_check_sees_the_whole_job_first() -> None:
    from typing_extensions import TypedDict

    class Row(TypedDict):
        id: int

    slices = _slices()
    pipe = _pipe(lambda r, p: [enlarge], record_type=Row, on_invalid_record="skip")
    records = [{"id": 0}, {"id": "bad"}, {"id": 2}, {"id": 3}]
    _, sent, applied, _ = await run_job_records_async(
        StaticSource(records), pipe, {}, slices=slices
    )
    assert _ids(sent) == [0, 2] and slices.active and slices.total == 3
    assert [s.name for s in applied] == ["record_type", "slice_enlarge"]


def test_a_worker_from_before_refuses_the_plan() -> None:
    # It reads "records", and the format "chunks-v1": neither is there.
    plan = ParkPlan([{"id": 1}], {}, [], untransformed=True)
    assert "records" not in plan.to_json()
    assert plan.to_json(chunked=True)["format"] == "source-chunks-v1"
    back = ParkPlan.from_json(plan.to_json())
    assert back is not None and back.untransformed and back.records == [{"id": 1}]
    assert back.with_starts([]) is None


def test_step_times_add_up_over_the_slices() -> None:
    before = {"transformation_times": {"a": 1.0}, "skip_reason": None}
    now = JobStats()
    now.transformation_times = {"a": 0.5, "b": 0.25}
    assert merge_parked_stats(before, now.to_dict())["transformation_times"] == {"a": 1.0}
    now.transformed_per_slice = True
    merged = merge_parked_stats(before, now.to_dict())
    assert merged["transformation_times"] == {"a": 1.5, "b": 0.25}


def _ran(name: str, records: int, mode: str = "sync", **more: Any) -> AppliedStep:
    return AppliedStep(name, 0.5, records, records, mode=mode, **more)


def test_the_steps_of_two_passes_are_one_chain() -> None:
    first = [_ran("a", 5), _ran("b", 5, skip_reasons={"x": 1}), _ran("a", 5)]
    second = [_ran("a", 2), _ran("c", 2), _ran("b", 2, skip_reasons={"x": 2}), _ran("a", 2)]
    total = add_pass(first, second)
    assert [(s.name, s.records_in, s.duration) for s in total] == [
        ("a", 7, 1.0),  # listed twice in the chain: still two
        ("c", 2, 0.5),  # only the second pass had it: after the step it followed
        ("b", 7, 1.0),
        ("a", 7, 1.0),
    ]
    assert total[2].skip_reasons == {"x": 3}
    # Declined in one pass: not the same as having run.
    assert [s.mode for s in add_pass([_ran("a", 5)], [_ran("a", 2, "skipped")])] == [
        "skipped",
        "sync",
    ]
    assert add_pass([], second) == second and add_pass(first, []) == first


def test_a_failed_slice_leaves_its_steps_to_the_retry() -> None:
    stats = JobStats()
    stats.transformed_per_slice = True
    stats.steps = [step_entry(_ran("a", 2))]
    before = {"steps": [step_entry(_ran("a", 5))]}
    assert merge_parked_stats(before, stats.to_dict())["steps"] == before["steps"]
    stats.success = True
    assert merge_parked_stats(before, stats.to_dict())["steps"][0]["records_in"] == 7


# ----- what a review found ----------------------------------------------------------------------


async def test_define_destination_starts_cover_every_slice(db, db_file, monkeypatch):
    out = _Sent()

    def define_destination(records: Any, params: Any) -> Any:
        start_pipeline(_PushChild.name, records=[{"id": r["id"]} for r in records])
        return out

    _use(monkeypatch, out, [enlarge])
    monkeypatch.setattr(pipeline_registry.get(PIPE), "define_destination", define_destination)
    assert (await _finish(db, db_file, _payload())).state == "completed"
    (start,) = db.query(PipelineStart).all()
    assert _ids(start.records) == list(range(12))  # in the order they were sent


async def test_dedup_resolving_again_keeps_the_earlier_slices_starts(db, db_file, monkeypatch):
    from reflowfy.store.models import ProcessedRecord

    out = _Sent()

    def define_destination(records: Any, params: Any) -> Any:
        start_pipeline(_PushChild.name, records=[{"id": r["id"]} for r in records])
        return out

    _use(monkeypatch, out, [enlarge], enable_duplicate_records=False, dedup_key="id")
    monkeypatch.setattr(pipeline_registry.get(PIPE), "define_destination", define_destination)
    payload = _payload(dedup_check=True)
    await _run(db_file, payload)
    # As if another job sent record 7 meanwhile.
    claim = RecordClaims.claim

    async def without_seven(self: Any, *args: Any) -> Any:
        kept, sent_before = await claim(self, *args)
        return [r for r in kept if r["id"] != 7], sent_before

    monkeypatch.setattr(RecordClaims, "claim", without_seven)
    assert (await _finish(db, db_file, payload)).state == "completed"
    assert db.query(ProcessedRecord).count() == 12
    (start,) = db.query(PipelineStart).all()
    assert _ids(start.records) == [i for i in range(12) if i != 7] == _ids(out.sent)


@pytest.mark.parametrize("sent_of_slice", [2, 5], ids=["partly_sent", "all_sent"])
async def test_a_slice_that_failed_is_retried_without_what_it_had_sent(
    db, db_file, monkeypatch, sent_of_slice
):
    class Acknowledges(_Sent):
        async def send(self, records: Any, metadata: Any = None) -> Any:
            for record in records:
                if fail_at and len(self.sent) == fail_at[0]:
                    raise RuntimeError("gone")
                self.sent.append(record)
                await report_sent(self, [record], metadata)
            if fail_at and len(self.sent) == fail_at[0]:
                raise RuntimeError("gone after the last record")

    fail_at = [5 + sent_of_slice]
    out = Acknowledges()
    _use(monkeypatch, out, [enlarge], enable_duplicate_records=False)
    payload = _payload(dedup_check=True)
    assert await _run(db_file, payload) is True
    assert await _run(db_file, payload) is False
    job = _job(db)
    assert (job.state, job.parked_sent) == ("failed", 5)
    job.state = "pending"  # /retry-failed
    db.commit()
    fail_at.clear()

    job = await _finish(db, db_file, payload)

    assert job.state == "completed"
    assert _ids(out.sent) == list(range(12))  # each once, over the failed slice too
    assert job.stats["transformed_per_slice"] is True


async def test_a_last_slice_with_nothing_left_asks_for_no_destination(db, db_file, monkeypatch):
    @transformation("slice_not_the_last", per_record=True)
    def not_the_last(record: Any, params: Any) -> Any:
        return record if record["id"] < 10 else None

    out = _Sent()
    seen = _use(monkeypatch, out, [not_the_last])
    job = await _finish(db, db_file, _payload())
    assert (job.state, seen, _ids(out.sent)) == ("completed", [5, 5], list(range(10)))


async def test_steps_chosen_by_the_records_keep_the_job_whole(db, db_file, monkeypatch):
    @transformation("slice_mark", per_record=True)
    def mark(record: Any, params: Any) -> Any:
        return {**record, "marked": True}

    out = _Sent()
    _use(
        monkeypatch,
        out,
        lambda records, params: (
            [enlarge, mark] if any(r["id"] == 11 for r in records) else [enlarge]
        ),
    )
    assert (await _finish(db, db_file, _payload())).state == "completed"
    assert [r.get("marked") for r in out.sent] == [True] * 12


async def test_a_later_slice_that_runs_other_steps_fails_loudly(db, db_file, monkeypatch):
    @transformation("slice_flags_seven", per_record=True)
    def flags(record: Any, params: Any) -> Any:
        if record["id"] == 7:
            params["flag"] = True
        return record

    out = _Sent()
    _use(monkeypatch, out, lambda r, params: [flags, enlarge] if params.get("flag") else [flags])
    await _run(db_file, _payload())
    assert await _run(db_file, _payload()) is False
    job = _job(db)
    assert (job.state, _ids(out.sent)) == ("failed", [0, 1, 2, 3, 4])
    assert "transform_per_slice = False" in job.error_message


async def test_starting_over_does_not_double_the_starts(db, db_file, monkeypatch):
    @transformation("slice_starts_then_filters", per_record=True)
    def step(record: Any, params: Any) -> Any:
        start_pipeline(_PushChild.name, records=[{"id": record["id"]}])
        if record["id"] < 5:
            return None
        params["more"] = True
        return record

    out = _Sent()
    _use(monkeypatch, out, lambda r, params: [step, enlarge] if params.get("more") else [step])
    assert (await _finish(db, db_file, _payload())).state == "completed"
    (start,) = db.query(PipelineStart).all()
    assert sorted(_ids(start.records)) == list(range(12))


async def test_a_raised_rate_sets_when_the_job_resumes(db, db_file, monkeypatch):
    _use(monkeypatch, _Sent(), [enlarge])
    await _run(db_file, _payload(rate=1.0))  # planned at 1 a minute, now RATE
    assert _job(db).stats["resume_in_seconds"] == 0


async def test_a_large_fetched_record_is_not_chunked_but_transformed(db, db_file, monkeypatch):
    from reflowfy.worker import record_chunks

    monkeypatch.setenv("REFLOWFY_PARK_CHUNKS", "1")
    monkeypatch.setattr(record_chunks, "MAX_BYTES", 600)

    @transformation("slice_reduce", per_record=True)
    def reduce(record: Any, params: Any) -> Any:
        return {"id": record["id"]}

    out = _Sent()
    _use(monkeypatch, out, [reduce])
    payload = _payload()
    payload["source"]["config"]["records"][3]["document"] = "x" * 1000
    assert (await _finish(db, db_file, payload)).state == "completed"
    assert _ids(out.sent) == list(range(12))


async def test_records_that_shrink_are_saved_transformed(db, db_file, monkeypatch):
    @transformation("slice_shrink", per_record=True)
    def shrink(record: Any, params: Any) -> Any:
        return {"id": record["id"]}

    out = _Sent()
    _use(monkeypatch, out, [shrink])
    payload = _payload()
    for record in payload["source"]["config"]["records"]:
        record["document"] = "x" * 20_000
    await _run(db_file, payload)
    assert len(json.dumps(_job(db).parked_records)) < 5000
    assert (await _finish(db, db_file, payload)).state == "completed"
    assert _ids(out.sent) == list(range(12))
    assert parking.shrinks([{"d": "x" * 100_000}], []) is False


async def test_a_failed_slice_counts_its_skips_once(db, db_file, monkeypatch):
    @transformation("slice_skips_one", per_record=True)
    def skip_one(record: Any, params: Any) -> Any:
        if record["id"] == 1:
            raise SkipRecord("one")
        return record

    out = _Sent(fail_after=2, error=ValueError("no"))
    _use(monkeypatch, out, [skip_one])
    assert await _run(db_file, _payload()) is False
    db.query(Job).update({"state": "pending"})
    db.commit()
    out.fail_after = None
    job = await _finish(db, db_file, _payload())
    assert (job.stats["records_skipped"], job.stats["records_output"]) == (1, 11)
    assert _steps(job) == [("slice_skips_one", 12, 11, {"one": 1})]


async def test_a_destination_the_limit_does_not_count_is_sent_whole(db, db_file, monkeypatch):
    out = _Sent()
    out.record_pacing = "none"
    _use(monkeypatch, out, [enlarge])
    assert await _run(db_file, _payload()) is True
    assert (_job(db).state, _ids(out.sent)) == ("completed", list(range(12)))


async def test_the_whole_job_fallback_reports_the_first_slices_skips(db, db_file, monkeypatch):
    @transformation("slice_triple", per_record=True)
    def triple(record: Any, params: Any) -> Any:
        return [dict(record) for _ in range(3)]

    out = _Sent()

    @record_destination("slice_skips_zero", per_record=True)
    def router(record: Any, params: Any) -> Any:
        if record["id"] == 0:
            raise SkipRecord("zero")
        return out

    _use(monkeypatch, router, [triple])
    job = await _finish(db, db_file, _payload(), most=20)
    assert job.state == "completed" and len(out.sent) == 33
    assert job.stats["record_skip_reasons"] == {"zero": 3}


async def test_a_later_slice_that_runs_no_steps_says_so(db, db_file, monkeypatch):
    deliveries: List[int] = []
    _use(monkeypatch, _Sent(), lambda records, params: [] if deliveries else [enlarge])
    await _run(db_file, _payload())
    deliveries.append(1)
    assert await _run(db_file, _payload()) is False
    assert "transform_per_slice = False" in _job(db).error_message


async def test_resuming_a_slice_outside_a_job_has_no_start_buffer(db, db_file, monkeypatch):
    _use(monkeypatch, _Sent(), [enlarge])
    worker = WorkerExecutor(database_url=f"sqlite+aiosqlite:///{db_file}")
    stats = JobStats()
    stats.parked_sent = 0
    plan = ParkPlan([{"id": 1}, {"id": 2}], {}, [], untransformed=True, steps=["slice_enlarge"])
    resume = _Resume(window=1, rate=RATE, seconds=1.0)
    _, sent, _, _, slices = await worker._resume_untransformed(
        "j", plan, stats, pipeline_registry.get(PIPE), {}, resume
    )
    assert (_ids(sent), slices.taken) == ([1], 1)
    await worker.close()


@pytest.mark.parametrize("nested", [False, True])
async def test_steps_taken_from_the_first_record_keep_the_job_whole(
    db, db_file, monkeypatch, nested
):
    # Kept in the params: the answer for the whole job must not answer for its slices.
    @transformation("slice_head", per_record=True)
    def head(record: Any, params: Any, *, first: int) -> Any:
        return {**record, "first": first}

    def steps(records: Any, params: Any) -> Any:
        kept = params["kept"] if nested else params
        return [head(first=kept.setdefault("first", records[0]["id"]))]

    out = _Sent()
    _use(monkeypatch, out, steps)
    payload = _payload()
    payload["metadata"]["runtime_params"] = {"kept": {}, "pushed_records": [{"id": 0}]}
    assert (await _finish(db, db_file, payload)).state == "completed"
    assert [r["first"] for r in out.sent] == [0] * 12


class _Unique(RecordTransformation):
    """Keeps state across the records of the step: not for slices."""

    name = "slice_unique"

    async def setup(self, runtime_params: Any) -> None:
        self.seen: set = set()

    async def apply_record(self, record: Any, runtime_params: Any) -> Any:
        key = record["id"] % 6
        if key in self.seen:
            return None
        self.seen.add(key)
        return record


@transformation("slice_unique_option", per_record=True)
def unique_option(record: Any, params: Any, *, seen: Any) -> Any:
    key = record["id"] % 6
    if key in seen:
        return None
    seen.add(key)
    return record


@pytest.mark.parametrize("step", [_Unique, lambda: unique_option(seen=set())])
async def test_a_step_that_remembers_records_keeps_the_job_whole(db, db_file, monkeypatch, step):
    out = _Sent()
    steps = [step()]
    _use(monkeypatch, out, lambda records, params: steps)
    assert (await _finish(db, db_file, _payload())).state == "completed"
    assert _ids(out.sent) == list(range(6))


async def test_a_class_that_extends_a_decorated_step_keeps_the_job_whole():
    """It may keep state across the records; the function alone does not."""

    @transformation("ut_slice_extended", per_record=True)
    def plain(record, runtime_params):
        return record

    class Extended(plain):
        pass

    async def names(step):
        pipeline = SimpleNamespace(define_transformations=lambda records, params: [step])
        return await per_record_steps(pipeline, [{"id": 1}, {"id": 2}], {}, 1)

    assert await names(plain) == ["ut_slice_extended"]
    assert await names(Extended) is None


async def test_an_answer_kept_in_the_pushed_records_keeps_the_job_whole(db, db_file, monkeypatch):
    @transformation("slice_pushed_head", per_record=True)
    def head(record: Any, params: Any, *, first: int) -> Any:
        return {**record, "first": first}

    def steps(records: Any, params: Any) -> Any:
        return [head(first=params["pushed_records"][0].setdefault("first", records[0]["id"]))]

    out = _Sent()
    _use(monkeypatch, out, steps)
    payload = _payload()
    payload["metadata"]["runtime_params"] = {"pushed_records": [{"id": 0}]}
    assert (await _finish(db, db_file, payload)).state == "completed"
    assert [r["first"] for r in out.sent] == [0] * 12


def test_what_json_changes_is_not_saved_untransformed() -> None:
    assert parking.can_save_untransformed([{"a": 1}], {"p": [1]}) is True
    assert parking.can_save_untransformed([{"a": {1: "one"}}], {}) is False
    assert parking.can_save_untransformed([{"a": 1}], {"p": (1, 2)}) is False


async def test_the_whole_job_fallback_calls_define_destination_afresh(db, db_file, monkeypatch):
    @transformation("slice_double", per_record=True)
    def double(record: Any, params: Any) -> Any:
        return [record, dict(record)]

    out, counted = _Sent(), []

    def define_destination(records: Any, params: Any) -> Any:
        counted.append(params.setdefault("n", len(records)))
        return out

    _use(monkeypatch, out, [double])
    monkeypatch.setattr(pipeline_registry.get(PIPE), "define_destination", define_destination)
    assert (await _finish(db, db_file, _payload())).state == "completed"
    assert set(counted[1:]) == {24} and len(out.sent) == 24


async def test_params_counted_from_the_batch_keep_the_job_whole(db, db_file, monkeypatch):
    @transformation("slice_of_total", per_record=True)
    def of_total(record: Any, params: Any) -> Any:
        return {**record, "of": params["total"]}

    def steps(records: Any, params: Any) -> Any:
        params["total"] = len(records)
        return [of_total]

    out = _Sent()
    _use(monkeypatch, out, steps)
    assert (await _finish(db, db_file, _payload())).state == "completed"
    assert [r["of"] for r in out.sent] == [12] * 12


async def test_a_router_that_changes_its_records_routes_clean_ones_again(db, db_file, monkeypatch):
    @transformation("slice_address", per_record=True)
    def address(record: Any, params: Any) -> Any:
        return {**record, "to": _PushChild.name}

    @record_destination("slice_pops", per_record=True, on_error="skip")
    def router(record: Any, params: Any) -> Any:
        return pipeline_destination(record.pop("to"))

    _use(monkeypatch, router, [address])
    job = await _finish(db, db_file, _payload())
    assert (job.state, job.stats["records_skipped"]) == ("completed", 0)
    (start,) = db.query(PipelineStart).all()
    assert _ids(start.records) == list(range(12))


def test_a_copy_of_what_has_no_deep_copy_is_shallow() -> None:
    import threading

    value = {"lock": threading.Lock(), "a": 1}
    copied = _copy(value)
    assert copied == value and copied is not value


async def test_records_changed_by_define_transformations_keep_the_job_whole(
    db, db_file, monkeypatch
):
    def steps(records: Any, params: Any) -> Any:
        for record in records:
            record["total"] = len(records)
        return [enlarge]

    out = _Sent()
    _use(monkeypatch, out, steps)
    assert (await _finish(db, db_file, _payload())).state == "completed"
    assert [r["total"] for r in out.sent] == [12] * 12


@pytest.mark.parametrize("chunks", ["0", "1"])
async def test_a_slice_looks_its_records_up_like_a_whole_job(db, db_file, monkeypatch, chunks):
    """Values from outside stay data in every slice (the job row does not keep the marks),
    and what the slices fetch is counted together."""
    monkeypatch.setenv("REFLOWFY_PARK_CHUNKS", chunks)
    evil = "{{ 6*7 }}"
    asked: List[Any] = []

    def rendered(value: Any, params: Any) -> Any:
        query = {"query": {"term": {"name": value}}}
        source = elastic_source(url="http://es:9200", index="i", base_query=query)
        return source.resolve_parameters(params)["base_query"]["query"]["term"]["name"]

    @transformation("slice_lookup", per_record=True)
    def look_up(record: Any, params: Any) -> Any:
        asked.append((rendered(record["name"], params), rendered(params["who"], params)))
        mock_source([{"n": 1}, {"n": 2}]).fetch(params)
        # The second slice sends nothing, so its delivery reads the third one too.
        return None if 5 <= record["id"] < 10 else record

    def steps(records: Any, params: Any) -> Any:
        mock_source([{"rate": 1}]).fetch(params)
        return [look_up]

    out = _Sent()
    _use(monkeypatch, out, steps)
    payload = _payload()
    payload["source"]["config"]["records"] = [{"id": i, "name": evil} for i in range(12)]
    payload["metadata"]["runtime_params"] = {"who": evil}

    job = await _finish(db, db_file, payload)

    assert job.state == "completed" and job.stats["transformed_per_slice"] is True
    assert asked == [(evil, evil)] * 12
    assert _ids(out.sent) == [0, 1, 2, 3, 4, 10, 11]
    assert {type(r["name"]) for r in out.sent} == {str}
    fetched = job.stats["source_fetches"]["MockSource"]
    # Each record's own, and define_transformations' once per delivery (it reads the
    # params, which a slice's steps do not change here).
    assert (fetched["calls"], fetched["records"]) == (12 + 2, 24 + 2)


@pytest.mark.parametrize("rows", [[], [{"text": "x" * 1_100_000}]], ids=["none", "over_1_mb"])
async def test_asking_for_the_steps_of_every_slice_fetches_a_source_once(
    db, db_file, monkeypatch, rows
):
    """Rows a job does not keep (none, or too many) are still not read once per slice."""

    def steps(records: Any, params: Any) -> Any:
        mock_source(rows).fetch(params)
        return [enlarge]

    _use(monkeypatch, _Sent(), steps)
    assert await _run(db_file, _payload(records=100)) is True
    job = _job(db)
    assert job.stats["transformed_per_slice"] is True
    # 21 questions (the job, then its 20 slices) are one fetch; then one before the step
    # and one after it, as in any job.
    assert job.stats["source_fetches"]["MockSource"]["calls"] == 3


async def test_a_hook_that_waits_for_rows_is_not_given_the_empty_answer_again(
    db, db_file, monkeypatch
):
    class Filling(StaticSource):
        """Empty twice, then a row."""

        answers = [[], [], [{"ready": 1}]]

        def fetch(self, runtime_params: Any, limit: Any = None) -> Any:
            return self.answers.pop(0) if self.answers else [{"ready": 1}]

    questions: List[int] = []

    def steps(records: Any, params: Any) -> Any:
        questions.append(0)
        while not Filling([]).fetch(params):
            questions[-1] += 1
            assert questions[-1] < 5, "still given the empty answer"
        return [enlarge]

    out = _Sent()
    _use(monkeypatch, out, steps)
    assert await _run(db_file, _payload()) is True
    assert questions[0] == 2 and set(questions[1:]) == {0}
    assert _job(db).stats["transformed_per_slice"] is True and _ids(out.sent) == [0, 1, 2, 3, 4]


async def test_a_destination_asked_for_the_whole_job_has_the_params(db, db_file, monkeypatch):
    """A later slice that define_destination drops asks it again with every record: with the
    params the first call found, not what that call wrote."""
    out = _Sent()
    _use(monkeypatch, out, [enlarge])
    asked: List[Any] = []

    def define_destination(records: Any, params: Any) -> Any:
        asked.append((len(records), params["execution_id"], params.pop("once", "gone")))
        if records[0]["id"] == 5:
            raise SkipJob("nothing in this slice")
        return out

    pipeline_registry.get(PIPE).define_destination = define_destination
    payload = _payload()
    payload["metadata"]["runtime_params"] = {"once": "there"}
    assert (await _finish(db, db_file, payload)).state == "completed"
    assert _ids(out.sent) == list(range(12))
    assert {once for _, _, once in asked} == {"there"}
    assert 12 in [count for count, _, _ in asked]


class _DayParams(RuntimeParams, total=False):
    day: Required[date]


@pytest.mark.parametrize("per_slice", [True, False])
async def test_a_parked_job_goes_on_with_the_date_it_had(db, db_file, monkeypatch, per_slice):
    days: List[Any] = []

    @transformation("slice_day", per_record=True)
    def note(record: Any, params: Any) -> Any:
        days.append(params["day"] - timedelta(days=1))
        return record

    def define_destination(records: Any, params: Any) -> Any:
        days.append(params["day"] - timedelta(days=1))
        return out

    out = _Sent()
    parameters = params_from_typeddict(_DayParams)
    _use(
        monkeypatch,
        out,
        [note],
        transform_per_slice=None if per_slice else False,
        get_all_parameters=lambda: parameters,
    )
    monkeypatch.setattr(pipeline_registry.get(PIPE), "define_destination", define_destination)
    payload = _payload()
    payload["metadata"]["runtime_params"] = {"day": "2026-12-27"}

    assert await _run(db_file, payload) is True
    job = _job(db)
    assert (job.state, job.parked_records["runtime_params"]["day"]) == ("pending", "2026-12-27")
    assert ("source_records" in job.parked_records) is per_slice
    job = await _finish(db, db_file, payload)
    assert job.state == "completed" and _ids(out.sent) == list(range(12))
    assert len(days) == 12 + 3 and set(days) == {date(2026, 12, 26)}


async def test_a_date_a_step_put_elsewhere_keeps_the_job_in_one_delivery(
    db, db_file, monkeypatch, caplog
):
    @transformation("slice_cutoff")
    def cutoff(records: Any, params: Any) -> Any:
        params["cutoff"] = params["day"] - timedelta(days=1)
        return records

    out = _Sent()
    parameters = params_from_typeddict(_DayParams)
    _use(monkeypatch, out, [cutoff], get_all_parameters=lambda: parameters)
    payload = _payload()
    payload["metadata"]["runtime_params"] = {"day": "2026-12-27"}

    # Saved, it would come back as text under a key nothing declares.
    assert await _run(db_file, payload) is True
    assert _job(db).state == "completed" and _ids(out.sent) == list(range(12))
    (told,) = _events(caplog, "record_rate_park_unavailable")
    assert told.reason == "not_json"


@pytest.mark.parametrize("chunks", ["", "1"])
@pytest.mark.parametrize(
    ("written", "parks"),
    [(lambda day: f"{day:%d/%m/%Y}", False), (lambda day: date(2026, 1, 1), True)],
)
async def test_a_declared_date_a_step_overwrote_loses_no_records(
    db, db_file, monkeypatch, caplog, written, parks, chunks
):
    @transformation("slice_overwrite")
    def overwrite(records: Any, params: Any) -> Any:
        params["day"] = written(params["day"])
        return records

    monkeypatch.setenv("REFLOWFY_PARK_CHUNKS", chunks)
    out = _Sent()
    parameters = params_from_typeddict(_DayParams)
    _use(monkeypatch, out, [overwrite], get_all_parameters=lambda: parameters)
    payload = _payload()
    payload["metadata"]["runtime_params"] = {"day": "2026-12-27"}

    assert await _run(db_file, payload) is True
    assert (_job(db).state == "pending") is parks
    # Text would be refused by the next delivery, after the first had sent its records.
    assert len(_events(caplog, "record_rate_park_unavailable")) == (not parks)
    if parks:
        await _finish(db, db_file, payload)
    assert _job(db).state == "completed" and _ids(out.sent) == list(range(12))


async def test_a_declared_date_the_sources_fetch_overwrote_loses_no_records(
    db, db_file, monkeypatch, caplog
):
    fetch = StaticSource.fetch

    def writes(self: Any, runtime_params: Any, limit: Any = None) -> Any:
        runtime_params["day"] = str(runtime_params["day"])
        return fetch(self, runtime_params, limit)

    monkeypatch.setattr(StaticSource, "fetch", writes)
    out = _Sent()
    parameters = params_from_typeddict(_DayParams)
    _use(monkeypatch, out, [enlarge], get_all_parameters=lambda: parameters)
    payload = _payload()
    payload["metadata"]["runtime_params"] = {"day": "2026-12-27"}

    assert await _run(db_file, payload) is True
    assert _job(db).state == "completed" and _ids(out.sent) == list(range(12))
    assert len(_events(caplog, "record_rate_park_unavailable")) == 1
