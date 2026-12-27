"""A rate-limited job transformed slice by slice, on live PostgreSQL with real claims.

``test_record_rate_limit.py`` runs the ordinary case through the manager. These are the
turns a job can take on the way: a slice with nothing to send, a drop half way, a step that
multiplies its records, a destination that cannot be sent to in slices.
"""

import threading
from typing import Any, Dict, List, Optional
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    PushPipeline,
    RuntimeParams,
    SkipJob,
    SkipRecord,
    pipeline_destination,
    sql_source,
    start_pipeline,
    transformation,
)
from reflowfy.execution.content_dedup import (
    claim_record_hashes,
    compute_record_hash,
    destination_identity,
)
from reflowfy.reflow_manager.execution import ExecutionManager
from reflowfy.reflow_manager.failed_records import retry_failed_records
from reflowfy.reflow_manager.manager import ReflowManager
from reflowfy.reflow_manager.rate_limiter import RateLimiter
from reflowfy.store.models import (
    Execution,
    FailedRecord,
    Job,
    PipelineStart,
    ProcessedRecord,
    RateLimitState,
)
from reflowfy.store.token_bucket import record_bucket_key
from reflowfy.worker.executor import WorkerExecutor
from reflowfy.worker.failed_records import stored_so_far
from tests.e2e.conftest import SQL_CONNECTION_URL

pytestmark = [pytest.mark.postgres, pytest.mark.asyncio]

sent: Dict[str, List[int]] = {}
found: Dict[str, List[Any]] = {}


class Keep(BaseDestination):
    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        sent.setdefault(self.config["run"], []).extend(r["id"] for r in records)
        found.setdefault(self.config["run"], []).extend(
            (r["name"], r["who"]) for r in records if "who" in r
        )

    async def health_check(self) -> bool:
        return True


@transformation("e2e_slice_step", per_record=True)
def step(record: Any, params: Any) -> Any:
    mode, number = params["mode"], record["id"]
    params["ran"] = True
    if mode == "to_pipeline":
        params["lock"] = threading.Lock()  # like a client: it has no deep copy
    if mode == "middle" and 5 <= number < 10:
        return None
    if mode == "reasons" and number % 4 == 1:
        raise SkipRecord("closed")
    if mode == "reasons" and number == 7:
        raise SkipRecord("no owner")
    if mode == "tail" and number >= 10:
        return None
    if mode == "shrink":
        return {"id": number}
    if mode == "later" and number == 7:
        params["more"] = True
    if (mode, number) in (("drop", 7), ("drop_first", 3)):
        raise SkipJob("enough", extra={"at": number})
    if (mode, number) in (("explode", 0), ("explode_later", 6)):
        return [{"id": number}] * 12
    if mode == "starts":
        start_pipeline(SliceChild.name, records=[record])
    if mode == "lookup":
        # The values as another query gets them: data, never a template of its own.
        given = {"name": record["name"], "who": params["who"]}
        query = "SELECT CAST(:name AS text) AS name, CAST(:who AS text) AS who"
        (row,) = sql_source(SQL_CONNECTION_URL, query, params=given).fetch(params)
        return {**record, **row["data"]}
    return {**record, "body": "x" * 1000}


@transformation("e2e_slice_batch")
def batch(records: Any, params: Any) -> Any:
    return records


class SliceChild(PushPipeline[RuntimeParams]):
    name = "e2e_slice_child"

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return Keep({"run": "child"})


class SlicePipeline(AbstractPipeline[Any]):
    name = "e2e_slice_pipeline"

    def define_source(self, runtime_params: Any) -> Any:
        raise NotImplementedError  # the job brings its records

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        if runtime_params["mode"] == "broken":
            raise KeyError("mode")
        if runtime_params["mode"] == "late_batch" and runtime_params.get("ran"):
            return [step, batch]
        if runtime_params["mode"] == "lookup":
            nothing = sql_source(SQL_CONNECTION_URL, "SELECT 1 WHERE false")
            assert nothing.fetch(runtime_params) == []
        if runtime_params["mode"] == "marks":
            records[0]["marked"] = True
        if runtime_params["mode"] == "pushed":
            runtime_params["pushed_records"][0]["seen"] = True
        if runtime_params["mode"] == "later" and runtime_params.get("more"):
            return [step, step]
        if runtime_params["mode"] == "chosen" and any(r["id"] == 11 for r in records):
            return [step, step]
        return [step]

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        if runtime_params["mode"] == "to_pipeline":
            return pipeline_destination(SliceChild.name)
        if runtime_params["mode"] == "starts":
            start_pipeline(SliceChild.name, records=[{"id": -r["id"]} for r in records])
        return Keep({"run": runtime_params["run"]})


class SliceDecides(SlicePipeline):
    name = "e2e_slice_decides"

    def should_apply_transformation(
        self, transformation: Any, runtime_params: Any, records: Any
    ) -> bool:
        return True


@transformation("e2e_slice_keep", per_record=True, on_error="keep")
def keep_step(record: Any, params: Any) -> Any:
    if record["id"] in params["bad"]:
        raise ValueError("no price")
    if record["id"] == params.get("drop_at"):
        raise SkipJob("enough")
    return record


class SliceKeeps(SlicePipeline):
    """Its steps set aside the records in ``bad``."""

    name = "e2e_slice_keeps"
    record_key = "id"

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return [keep_step]

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        if all(record["id"] >= runtime_params.get("urgent_to", 99) for record in records):
            raise SkipJob("none of these is urgent")
        return Keep({"run": runtime_params["run"]})


class _Case:
    """One job of 12 ids at 6000 records a minute, in slices of 5."""

    def __init__(self, db: Session, mode: str, pipeline: str) -> None:
        self.db, self.run, self.pipeline = db, uuid4().hex, pipeline
        self.records: List[Any] = [{"id": i} for i in range(12)]
        self.mode = mode
        self.params: Dict[str, Any] = {}
        db.add(Execution(execution_id=self.run, pipeline_name=pipeline, state="running"))
        db.flush()
        db.add(Job(job_id=self.run, execution_id=self.run, state="pending", job_payload={}))
        db.commit()
        RateLimiter(db).set_bucket_rate(record_bucket_key(pipeline, self.run), 6000)

    @property
    def payload(self) -> Dict[str, Any]:
        return {
            "schema_version": 2,
            "execution_id": self.run,
            "job_id": self.run,
            "pipeline_name": self.pipeline,
            "source": {"type": "StaticSource", "config": {"records": self.records}},
            "metadata": {
                "record_rate_limit": 6000,
                "runtime_params": {"run": self.run, "mode": self.mode, **self.params},
            },
        }

    async def deliver(self, worker: WorkerExecutor) -> bool:
        return await worker.execute_job(self.payload)

    def retry(self) -> Any:
        """The run ended, and its failed records are in a new job: that one."""
        self.db.expire_all()
        self.db.query(Job).filter_by(job_id=self.run).update({"job_payload": self.payload})
        self.db.query(Execution).filter_by(execution_id=self.run).update({"state": "completed"})
        self.db.commit()
        assert retry_failed_records(self.db, self.run).requeued == 2
        jobs = self.db.query(Job).filter(Job.execution_id == self.run, Job.job_id != self.run)
        return jobs.filter(Job.state == "pending").one()

    @property
    def waiting(self) -> List[Any]:
        """The failed records no job runs again, and how many their run counts."""
        self.db.expire_all()
        rows = self.db.query(FailedRecord).filter_by(execution_id=self.run, retry_job_id=None)
        return [sorted(r.position for r in rows), self.db.get(Execution, self.run).records_failed]

    @property
    def job(self) -> Any:
        self.db.expire_all()
        return self.db.get(Job, self.run)

    @property
    def kept(self) -> List[Any]:
        rows = self.db.query(FailedRecord).filter_by(job_id=self.run)
        return [(r.position, r.record_key) for r in rows.order_by(FailedRecord.position)]

    @property
    def starts(self) -> List[Any]:
        return self.db.query(PipelineStart).filter_by(parent_job_id=self.run).all()


@pytest.fixture
async def case(check_postgres, monkeypatch):
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", "0.05")
    engine = create_engine(SQL_CONNECTION_URL)
    worker = WorkerExecutor(database_url=SQL_CONNECTION_URL)
    cases: List[_Case] = []
    with Session(engine) as db:

        def make(mode: str, pipeline: str = SlicePipeline.name) -> Any:
            cases.append(_Case(db, mode, pipeline))
            return cases[-1], worker

        yield make
        await worker.close()
        for made in cases:
            db.query(PipelineStart).filter_by(parent_job_id=made.run).delete()
            db.query(FailedRecord).filter_by(execution_id=made.run).delete()
            db.query(Job).filter_by(execution_id=made.run).delete()
            key = record_bucket_key(made.pipeline, made.run)
            db.query(RateLimitState).filter_by(pipeline_name=key).delete()
            db.query(Execution).filter_by(execution_id=made.run).delete()
        db.commit()
    engine.dispose()


async def _to_the_end(case: _Case, worker: WorkerExecutor) -> Any:
    for _ in range(10):
        assert await case.deliver(worker) is True
        if case.job.state != "pending":
            break
    return case.job


@pytest.mark.parametrize("chunks", ["0", "1"])
@pytest.mark.parametrize(
    "mode, expected",
    [
        ("plain", list(range(12))),
        ("middle", [0, 1, 2, 3, 4, 10, 11]),
        ("drop", [0, 1, 2, 3, 4]),
        ("explode", [0] * 12 + list(range(1, 12))),
        ("explode_later", [*range(6), *[6] * 12, *range(7, 12)]),
        ("late_batch", list(range(12))),
        ("chosen", list(range(12))),
        ("tail", list(range(10))),
    ],
)
async def test_every_turn_sends_each_record_once(case, monkeypatch, chunks, mode, expected):
    monkeypatch.setenv("REFLOWFY_PARK_CHUNKS", chunks)
    made, worker = case(mode)
    assert await made.deliver(worker) is True
    first = made.job
    assert first.state == "pending", first.stats
    if mode in ("plain", "middle", "drop"):
        assert first.stats["transformed_per_slice"] is True
        assert "body" not in str(first.parked_records)

    job = await _to_the_end(made, worker)

    assert (job.state, job.parked_records) == ("completed", None), job.error_message
    assert sent.pop(made.run) == expected
    assert job.stats["records_input"] == 12
    assert job.stats["records_output"] == len(expected)
    # One entry a step of the chain, not one a slice ("chosen" lists the same step twice).
    names = [s["name"] for s in job.stats["steps"] if s["name"] == "e2e_slice_step"]
    assert len(names) == (2 if mode == "chosen" else 1), job.stats["steps"]
    assert job.stats["skip_reason"] == ("enough" if mode == "drop" else None)


@pytest.mark.parametrize("chunks", ["0", "1"])
async def test_the_skip_reasons_of_every_slice_are_added_up(case, monkeypatch, chunks):
    monkeypatch.setenv("REFLOWFY_PARK_CHUNKS", chunks)
    made, worker = case("reasons")
    await made.deliver(worker)
    assert made.job.stats["record_skip_reasons"] == {"closed": 1}  # ids 0 to 4: only 1

    job = await _to_the_end(made, worker)

    assert job.state == "completed", job.error_message
    assert sent.pop(made.run) == [0, 2, 3, 4, 6, 8, 10, 11]
    reasons = {"closed": 3, "no owner": 1}
    assert job.stats["record_skip_reasons"] == reasons
    assert job.stats["records_skipped"] == 4
    (ran,) = [s for s in job.stats["steps"] if s["name"] == "e2e_slice_step"]
    assert (ran["skip_reasons"], ran["records_in"], ran["records_out"]) == (reasons, 12, 8)


async def test_starts_of_every_slice_are_saved_with_the_last(case):
    made, worker = case("starts")
    await made.deliver(worker)
    assert made.starts == []
    assert (await _to_the_end(made, worker)).state == "completed"
    (start,) = made.starts
    # Each record once from the step and once from define_destination (negative).
    assert sorted(r["id"] for r in start.records) == sorted([*range(12), *range(0, -12, -1)])


async def test_a_job_sending_to_a_pipeline_is_not_sliced(case):
    made, worker = case("to_pipeline")
    assert await made.deliver(worker) is True
    assert made.job.state == "completed"
    (start,) = made.starts
    assert [r["id"] for r in start.records] == list(range(12))


async def test_a_pipeline_that_decides_on_the_batch_is_transformed_whole(case):
    made, worker = case("plain", SliceDecides.name)
    await made.deliver(worker)
    assert "body" in str(made.job.parked_records)
    assert (await _to_the_end(made, worker)).state == "completed"


async def test_records_json_cannot_hold_are_sent_whole(case):
    made, worker = case("plain")
    made.records[3]["nan"] = float("nan")
    assert await made.deliver(worker) is True
    assert made.job.state == "completed" and sent.pop(made.run) == list(range(12))


@pytest.mark.parametrize("chunks", ["0", "1"])
async def test_large_records_that_shrink_are_saved_transformed(case, monkeypatch, chunks):
    monkeypatch.setenv("REFLOWFY_PARK_CHUNKS", chunks)
    made, worker = case("shrink")
    for record in made.records:
        # With chunks: more than one chunk may hold.
        record["document"] = "x" * (1_100_000 if chunks == "1" else 20_000)
    await made.deliver(worker)
    assert len(str(made.job.parked_records)) < 5000
    assert (await _to_the_end(made, worker)).state == "completed"
    assert sent.pop(made.run) == list(range(12))


async def test_a_later_slice_that_runs_other_steps_fails_loudly(case):
    made, worker = case("later")
    await made.deliver(worker)
    assert await made.deliver(worker) is False
    assert made.job.state == "failed" and sent.pop(made.run) == [0, 1, 2, 3, 4]
    assert "transform_per_slice = False" in made.job.error_message


async def test_a_broken_define_transformations_fails_with_its_own_error(case):
    made, worker = case("broken")
    assert await made.deliver(worker) is False
    assert "mode" in made.job.error_message


async def test_a_plan_that_cannot_be_saved_or_is_gone_sends_no_more(case, monkeypatch):
    made, worker = case("plain")
    save, load = worker._save_park_plan, worker._load_park_plan

    async def refuse(*_: Any) -> bool:
        return False

    monkeypatch.setattr(worker, "_save_park_plan", refuse)
    assert await made.deliver(worker) is False
    assert made.job.state == "failed" and made.run not in sent

    monkeypatch.setattr(worker, "_save_park_plan", save)
    monkeypatch.setenv("REFLOWFY_PARK_CHUNKS", "1")
    made, worker = case("middle")
    await made.deliver(worker)

    async def gone_after_the_slice(job_id: str, offset: int = 0, limit: Any = None) -> Any:
        return await load(job_id, offset, limit) if offset == 5 else None

    monkeypatch.setattr(worker, "_load_park_plan", gone_after_the_slice)
    assert await made.deliver(worker) is False
    assert "saved records are gone" in made.job.error_message
    assert sent.pop(made.run) == [0, 1, 2, 3, 4]


async def test_a_slice_the_router_skips_is_passed_over(case, monkeypatch):
    """Every record of the first slice skipped by the destination: the next one is sent."""
    from reflowfy import destination

    made, worker = case("plain")

    @destination("e2e_slice_router", per_record=True)
    def router(record: Any, params: Any) -> Any:
        if record["id"] < 5:
            raise SkipRecord("early")
        return Keep({"run": params["run"]})

    monkeypatch.setattr(SlicePipeline, "define_destination", lambda self, records, params: router)
    assert (await _to_the_end(made, worker)).state == "completed"
    assert sent.pop(made.run) == list(range(5, 12))


async def test_a_job_dropped_in_its_first_slice_sends_nothing(case):
    made, worker = case("drop_first")
    assert await made.deliver(worker) is True
    assert (made.job.state, made.job.stats["skip_reason"]) == ("completed", "enough")
    assert made.run not in sent


async def test_a_failed_slice_is_counted_when_it_is_sent(case, monkeypatch):
    made, worker = case("plain")
    await made.deliver(worker)
    send = Keep.send

    async def fail(*_: Any, **__: Any) -> None:
        raise ValueError("no")

    monkeypatch.setattr(Keep, "send", fail)
    assert await made.deliver(worker) is False
    assert (made.job.state, made.job.stats["records_output"]) == ("failed", 5)
    monkeypatch.setattr(Keep, "send", send)
    made.job.state = "pending"  # /retry-failed
    made.db.commit()
    job = await _to_the_end(made, worker)
    assert (job.state, job.stats["records_output"]) == ("completed", 12)
    assert sent.pop(made.run) == list(range(12))


@pytest.mark.parametrize(
    "mode, params",
    [
        ("marks", {}),  # define_transformations changes the records
        ("pushed", {"pushed_records": [{"id": 0}]}),  # an answer changes them
        ("plain", {"rates": {1: "one"}}),  # JSON makes the key a string
    ],
)
async def test_what_a_later_slice_would_see_differently_keeps_the_job_whole(case, mode, params):
    made, worker = case(mode)
    made.params = params
    await made.deliver(worker)
    assert "body" in str(made.job.parked_records)
    assert (await _to_the_end(made, worker)).state == "completed"
    assert sent.pop(made.run) == list(range(12))


@pytest.mark.parametrize("chunks", ["0", "1"])
async def test_every_slice_looks_its_records_up(case, monkeypatch, chunks):
    """A source read by the steps of a sliced job: values from outside are data in every
    slice, and the fetches of all of them are counted on the job."""
    monkeypatch.setenv("REFLOWFY_PARK_CHUNKS", chunks)
    made, worker = case("lookup")
    odd = "{{ 6*7 }}"
    made.records = [{"id": i, "name": odd} for i in range(12)]
    made.params = {"who": odd}
    await made.deliver(worker)
    assert made.job.stats["transformed_per_slice"] is True
    job = await _to_the_end(made, worker)
    assert job.state == "completed", job.error_message
    assert sent.pop(made.run) == list(range(12))
    assert found.pop(made.run) == [(odd, odd)] * 12
    fetched = job.stats["source_fetches"]["SqlSource"]
    # One per record. define_transformations' is empty, so asked for again before and after
    # the step of each of the 3 slices; choosing to slice asked for it once.
    assert (fetched["calls"], fetched["records"]) == (12 + 6 + 1, 12)


async def test_a_drop_in_a_later_slice_keeps_the_failed_records_of_every_slice(case):
    made, worker = case("keep", SliceKeeps.name)
    made.params = {"bad": [2, 6], "drop_at": 7}
    job = await _to_the_end(made, worker)
    assert (job.state, job.stats["skip_reason"]) == ("completed", "enough"), job.error_message
    assert sent.pop(made.run) == [0, 1, 3, 4]
    assert made.kept == [(2, "id 2"), (6, "id 6")]


async def test_a_slice_sent_only_because_of_the_others_keeps_each_failed_record_once(case):
    """The destination is asked about the whole job, for which every slice's steps run again."""
    made, worker = case("keep", SliceKeeps.name)
    made.params = {"bad": [2, 6], "urgent_to": 5}
    job = await _to_the_end(made, worker)
    assert (job.state, job.stats["records_failed"]) == ("completed", 2), job.error_message
    assert sent.pop(made.run) == [0, 1, 3, 4, 5, 7, 8, 9, 10, 11]
    assert made.kept == [(2, "id 2"), (6, "id 6")]


@pytest.mark.parametrize(
    "limit, value, why",
    [
        ("MAX_KEPT_PER_JOB", 1, "more than 1 of the job's records failed"),
        ("MAX_RUN_RECORDS", 1, "the run already keeps 1 failed records (at most 1)"),
        ("MAX_RUN_BYTES", 9, "failed records already take 9 bytes (at most 9)"),
    ],
)
async def test_past_a_limit_a_later_slice_fails_the_job(case, monkeypatch, limit, value, why):
    """The first slice's failed record fits, the second slice's does not."""
    monkeypatch.setattr(f"reflowfy.worker.failed_records.{limit}", value)
    made, worker = case("keep", SliceKeeps.name)
    made.params = {"bad": [2, 6]}
    assert await made.deliver(worker) is True
    assert await made.deliver(worker) is False
    job = made.job
    assert job.state == "failed"
    assert why in job.error_message and "id 6" in job.error_message
    assert sent.pop(made.run) == [0, 1, 3, 4]


async def test_a_failed_record_that_json_cannot_hold_fails_the_job(case):
    made, worker = case("keep", SliceKeeps.name)
    made.records[2]["price"] = float("nan")
    made.params = {"bad": [2]}
    assert await made.deliver(worker) is False
    job = made.job
    assert job.state == "failed" and "it is not JSON (ValueError)" in job.error_message
    assert made.run not in sent and made.kept == []


async def test_failed_records_wait_again_when_their_retry_is_cancelled(case):
    made, worker = case("keep", SliceKeeps.name)
    made.params = {"bad": [2, 6]}
    await _to_the_end(made, worker)
    made.retry()
    assert made.waiting == [[], 0]
    cancelled = ReflowManager(made.db, execution_mode="local").cancel_execution(made.run)
    assert cancelled is not None and cancelled.cancelled_jobs == 1
    assert made.waiting == [[2, 6], 2]

    again = made.retry()
    assert [r["id"] for r in again.job_payload["source"]["config"]["records"]] == [2, 6]
    sent.pop(made.run)


async def _failed_whole(made: Any, worker: WorkerExecutor, monkeypatch: Any, **params: Any) -> Any:
    """A retry of 2 and 6 with ten more, transformed whole, whose destination is down: 2 fails
    again, which is saved with the plan, and nothing is sent. The job's payload."""
    made.params = {"bad": [2, 6]}
    await _to_the_end(made, worker)
    retry = made.retry()
    payload = {**retry.job_payload, "schema_version": 2}
    payload["metadata"]["runtime_params"].update(bad=[2])
    payload["source"]["config"]["records"] += [{"id": i} for i in range(20, 30)]

    async def down(*_: Any, **__: Any) -> None:
        raise ConnectionError("down")

    another = WorkerExecutor(database_url=SQL_CONNECTION_URL)
    with monkeypatch.context() as patched:
        patched.setattr(SliceKeeps, "transform_per_slice", False)
        patched.setattr(Keep, "send", down)
        assert await another.execute_job(payload) is False
    await another.close()
    sent.pop(made.run)
    made.db.query(Execution).filter_by(execution_id=made.run).update({"state": "failed"})
    made.db.commit()
    assert made.waiting == [[0], 1]
    return payload


async def test_a_cancelled_retry_gives_each_back_once(case, monkeypatch, reflow_client):
    made, worker = case("keep", SliceKeeps.name)
    payload = await _failed_whole(made, worker, monkeypatch)

    answer = reflow_client.post(f"/executions/{made.run}/retry-failed-records")
    assert answer.status_code == 409 and "not sent anything yet" in answer.json()["detail"]
    made.db.query(Job).filter_by(job_id=payload["job_id"]).update({"state": "pending"})
    made.db.query(Execution).filter_by(execution_id=made.run).update({"state": "running"})
    made.db.commit()
    cancelled = ReflowManager(made.db, execution_mode="local").cancel_execution(made.run)
    assert cancelled is not None and cancelled.cancelled_jobs == 1
    assert made.waiting == [[2, 6], 2]


async def test_also_when_a_worker_had_it_in_hand(case, monkeypatch):
    """Its bucket goes as the run ends, before the plan's first slice."""
    made, worker = case("keep", SliceKeeps.name)
    payload = await _failed_whole(made, worker, monkeypatch)
    made.db.query(Job).filter_by(job_id=payload["job_id"]).update({"state": "pending"})
    key = record_bucket_key(made.pipeline, made.run)
    made.db.query(RateLimitState).filter_by(pipeline_name=key).delete()
    made.db.commit()
    another = WorkerExecutor(database_url=SQL_CONNECTION_URL)
    assert await another.execute_job(payload) is True
    await another.close()
    made.db.expire_all()
    assert made.db.get(Job, payload["job_id"]).state == "cancelled"
    assert made.waiting == [[2, 6], 2] and made.run not in sent


async def test_a_plan_that_could_not_be_read_forgets_no_slice_it_sent(case, monkeypatch):
    made, worker = case("keep", SliceKeeps.name)
    made.params = {"bad": [2, 6]}
    await _to_the_end(made, worker)
    retry = made.retry()
    payload = {**retry.job_payload, "schema_version": 2}
    payload["metadata"]["runtime_params"]["bad"] = []
    payload["source"]["config"]["records"] += [{"id": i} for i in range(20, 30)]
    sent.pop(made.run)
    assert await worker.execute_job(payload) is True

    async def unread(*_: Any) -> None:
        raise RuntimeError("statement timeout")

    with monkeypatch.context() as patched:
        patched.setattr(WorkerExecutor, "_load_park_plan", unread)
        assert await worker.execute_job(payload) is False
    made.db.query(Job).filter_by(job_id=payload["job_id"]).update({"state": "pending"})
    made.db.query(Execution).filter_by(execution_id=made.run).update({"state": "running"})
    made.db.commit()
    ReflowManager(made.db, execution_mode="local").cancel_execution(made.run)
    assert made.waiting == [[], 0] and sent.pop(made.run) == [2, 6, 20, 21, 22]


async def test_a_slice_another_job_had_sent_is_not_one_it_sent(case):
    """The retry's position moves on over it. Cancelled then, it gives all it had back."""
    made, worker = case("keep", SliceKeeps.name)
    made.params = {"bad": [2, 6]}
    await _to_the_end(made, worker)
    retry = made.retry()
    payload = {**retry.job_payload, "schema_version": 2, "dedup_check": True}
    payload["metadata"]["runtime_params"]["bad"] = []
    payload["source"]["config"]["records"] += [{"id": i} for i in range(20, 30)]
    where = destination_identity(Keep({"run": made.run}))
    hashes = [compute_record_hash(made.pipeline, {"id": i}, where) for i in (2, 6, 20, 21, 22)]
    await claim_record_hashes(worker._async_session, hashes, made.run)  # as the first job's
    sent.pop(made.run)

    assert await worker.execute_job(payload) is True
    made.db.expire_all()
    job = made.db.get(Job, payload["job_id"])
    assert (job.state, job.parked_sent, made.run in sent) == ("pending", 5, False)
    made.db.query(Execution).filter_by(execution_id=made.run).update({"state": "running"})
    made.db.commit()
    ReflowManager(made.db, execution_mode="local").cancel_execution(made.run)
    assert made.waiting == [[2, 6], 2]


@pytest.mark.parametrize("in_hand", ["waits for its rate", "waits for another job"])
async def test_and_when_a_worker_had_it_in_hand_but_sent_none(case, in_hand):
    made, worker = case("keep", SliceKeeps.name)
    made.params = {"bad": [2, 6]}
    await _to_the_end(made, worker)
    retry = made.retry()
    payload = {**retry.job_payload, "schema_version": 2}
    payload["metadata"]["runtime_params"]["bad"] = []  # what made them fail is fixed
    if in_hand == "waits for its rate":  # its bucket goes as the run ends
        key = record_bucket_key(made.pipeline, made.run)
        made.db.query(RateLimitState).filter_by(pipeline_name=key).delete()
    else:
        payload["dedup_check"] = True
        other = Job(job_id=f"{made.run}-o", execution_id=made.run, state="running", job_payload={})
        made.db.add(other)
        made.db.commit()
        where = destination_identity(Keep({"run": made.run}))
        hashes = [compute_record_hash(made.pipeline, {"id": 2}, where)]
        await claim_record_hashes(worker._async_session, hashes, other.job_id)
        made.db.query(Execution).filter_by(execution_id=made.run).update({"state": "failed"})
    made.db.commit()

    # Another worker's: the first may still hold tokens of the run, and would not ask for any.
    another = WorkerExecutor(database_url=SQL_CONNECTION_URL)
    assert await another.execute_job(payload) is True
    await another.close()

    made.db.query(ProcessedRecord).filter_by(job_id=f"{made.run}-o").delete()
    made.db.commit()
    made.db.expire_all()
    assert made.db.get(Job, payload["job_id"]).state == "cancelled"
    assert made.waiting == [[2, 6], 2]
    assert sent.pop(made.run) == [0, 1, 3, 4, 5, 7, 8, 9, 10, 11]


async def test_the_failed_records_of_all_runs_have_one_limit(case, monkeypatch):
    """The first slice's failed record takes what was left, the second slice's finds no room."""
    made, worker = case("keep", SliceKeeps.name)
    made.params = {"bad": [2, 6]}
    async with worker.sessions() as db:
        taken = (await stored_so_far(db, made.run, made.run)).all_bytes
    assert taken is not None
    monkeypatch.setenv("FAILED_RECORDS_MAX_MB", repr((int(taken) + 10) / 1024 / 1024))
    assert await made.deliver(worker) is True
    assert await made.deliver(worker) is False
    job = made.job
    assert job.state == "failed" and "FAILED_RECORDS_MAX_MB" in job.error_message
    assert sent.pop(made.run) == [0, 1, 3, 4]


async def test_zero_is_no_limit_and_no_number_is_refused(case, monkeypatch):
    made, worker = case("keep", SliceKeeps.name)
    made.params = {"bad": [2, 6]}
    monkeypatch.setenv("FAILED_RECORDS_MAX_MB", "0")
    assert await made.deliver(worker) is True
    monkeypatch.setenv("FAILED_RECORDS_MAX_MB", "5GB")
    assert await made.deliver(worker) is False
    assert "FAILED_RECORDS_MAX_MB must be a number of MiB" in made.job.error_message
    assert sent.pop(made.run) == [0, 1, 3, 4]


async def test_a_retry_needs_no_room_for_what_it_runs_again(case, monkeypatch):
    made, worker = case("keep", SliceKeeps.name)
    made.params = {"bad": [2, 6]}
    await _to_the_end(made, worker)
    monkeypatch.setenv("FAILED_RECORDS_MAX_MB", "0.000001")  # lowered since: 1 byte
    another = WorkerExecutor(database_url=SQL_CONNECTION_URL)
    for bad, waiting in (([2, 6], [[0, 1], 2]), ([6], [[1], 1])):
        payload = {**made.retry().job_payload, "schema_version": 2}
        payload["metadata"]["runtime_params"]["bad"] = bad
        payload["source"]["config"]["records"].append({"id": 20})  # one that goes well
        assert await another.execute_job(payload) is True
        assert made.waiting == waiting
    await another.close()
    assert sent.pop(made.run)[-3:] == [20, 2, 20]


async def _retried_well(made: _Case, worker: WorkerExecutor) -> str:
    """The run set two records aside and sent them on a second try; the retry's job."""
    await _to_the_end(made, worker)
    retry = made.retry()
    payload = {**retry.job_payload, "schema_version": 2}
    payload["metadata"]["runtime_params"]["bad"] = []  # what made them fail is fixed
    another = WorkerExecutor(database_url=SQL_CONNECTION_URL)
    assert await another.execute_job(payload) is True
    await another.close()
    made.db.expire_all()
    return str(payload["job_id"])


async def test_the_contents_of_records_that_ran_again_are_deleted_as_the_run_ends(case):
    made, worker = case("keep", SliceKeeps.name)
    made.params = {"bad": [2, 6]}
    retry = await _retried_well(made, worker)
    assert ExecutionManager(made.db).end_execution(made.run, "completed") is not None

    contents = made.db.query(FailedRecord.record).filter_by(execution_id=made.run)
    assert [record for (record,) in contents] == [None, None]
    made.db.expire_all()
    assert made.db.get(Job, retry).job_payload["source"]["config"] == {"records": []}
    assert sent.pop(made.run) == [0, 1, 3, 4, 5, 7, 8, 9, 10, 11, 2, 6]


async def test_a_run_ends_also_when_those_contents_cannot_be_deleted(case):
    made, worker = case("keep", SliceKeeps.name)
    made.params = {"bad": [2, 6]}
    retry = await _retried_well(made, worker)
    with Session(made.db.get_bind()) as other:
        other.query(Job).filter_by(job_id=retry).with_for_update().one()  # held by another
        made.db.execute(text("SET lock_timeout = '200ms'"))
        made.db.commit()
        assert ExecutionManager(made.db).end_execution(made.run, "completed") is not None
    made.db.execute(text("SET lock_timeout = 0"))
    contents = made.db.query(FailedRecord.record).filter_by(execution_id=made.run)
    assert sorted(record["id"] for (record,) in contents) == [2, 6]
    assert made.db.get(Execution, made.run).state == "completed"
    sent.pop(made.run)
