"""Parking a job that its record rate limit holds back (``worker/parking.py``).

The pure parts (slice sizes, resume delays, the saved plan, merged stats), then the
worker on a real (SQLite) database with real claims: a job sent in slices over several
deliveries, a crash mid-slice re-sending only that slice, start requests made once, dedup,
failures, a cancel while parked, and the manager's view (stall warning, retry count).
"""

import asyncio
import logging
import time
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, cast

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from reflowfy.core.delivery import current_delivery
from reflowfy.core.abstract_pipeline import AbstractPipeline
from reflowfy.core.push_pipeline import PushPipeline
from reflowfy.core.exceptions import PermanentDestinationError
from reflowfy.core.job_retry import JobRetryConfig
from reflowfy.core.pipeline_starts import start_pipeline
from reflowfy.core.registry import pipeline_registry
from reflowfy.core.runtime_params import RuntimeParams
from reflowfy.core.start_buffer import StartRequest
from reflowfy.destinations.api import ApiDestination
from reflowfy.destinations.base import BaseDestination, RetryConfig
from reflowfy.destinations.decorators import destination as record_destination
from reflowfy.destinations.fan_out import fan_out
from reflowfy.destinations.pipeline import pipeline_destination
from reflowfy.observability import metrics
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.reflow_manager.rate_limiter import RateLimiter
from reflowfy.store.models import Base, Execution, Job, PipelineStart, ProcessedRecord
from reflowfy.store.token_bucket import record_bucket_key
from reflowfy.transformations.base import BaseTransformation
from reflowfy.transformations.decorators import transformation
from reflowfy.observability.metrics import JobOutcome
from reflowfy.worker import executor as executor_mod
from reflowfy.worker import parking
from reflowfy.worker.executor import WorkerExecutor
from reflowfy.worker.job_stats import STATS, JobStats, merge_parked_stats
from reflowfy.worker.parking import ParkPlan
from reflowfy.worker.rate_budget import JobBudget

pytestmark = pytest.mark.real_claim

PIPE = "record_rate_parking_pipeline"
RATE = 6000.0  # 100 tokens a second: the tests never wait long
_NO_RETRY = RetryConfig(max_attempts=1)


class _Child(AbstractPipeline[RuntimeParams]):
    name = "record_rate_parking_child"

    def define_source(self, params: Any) -> Any:
        raise NotImplementedError

    def define_transformations(self, records: Any, params: Any) -> Any:
        return []

    def define_destination(self, records: Any, params: Any) -> Any:
        raise NotImplementedError


class _PushChild(PushPipeline[RuntimeParams]):
    name = "record_rate_parking_push_child"

    def define_transformations(self, records: Any, params: Any) -> Any:
        return []

    def define_destination(self, records: Any, params: Any) -> Any:
        raise NotImplementedError


@pytest.fixture(autouse=True)
def _propagate_logs(monkeypatch):
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)


@pytest.fixture(autouse=True)
def _short_slices(monkeypatch):
    # 0.05 s at 100 tokens/s: slices of 5 records.
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", "0.05")


@pytest.fixture
def db_file(tmp_path) -> str:
    return f"{tmp_path}/parking.db"


@pytest.fixture
def db(db_file) -> Session:
    engine = create_engine(f"sqlite:///{db_file}", connect_args={"timeout": 30})
    Base.metadata.create_all(engine)
    session = sessionmaker(bind=engine)()
    session.add(
        Execution(execution_id="e", pipeline_name=PIPE, state="running", plan_complete=True)
    )
    session.add(Job(job_id="j", execution_id="e", job_payload={}, batch_number=1, state="pending"))
    session.commit()
    RateLimiter(session).set_bucket_rate(record_bucket_key(PIPE, "e"), RATE)
    yield session
    session.close()
    engine.dispose()


# ----- the pure parts ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "value, expected", [(None, 30.0), ("", 30.0), ("0", 0.0), ("-3", 0.0), ("12.5", 12.5)]
)
def test_park_seconds(monkeypatch, value, expected) -> None:
    if value is None:
        monkeypatch.delenv("RECORD_RATE_PARK_SECONDS", raising=False)
    else:
        monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", value)
    assert parking.park_seconds() == expected


@pytest.mark.parametrize("value", ["soon", "30s", "nan", "inf"])
def test_a_park_time_that_is_no_number_is_refused(monkeypatch, value) -> None:
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", value)
    with pytest.raises(ValueError, match="RECORD_RATE_PARK_SECONDS must be a number of seconds"):
        parking.park_seconds()


# ``_Sent(error=WORKER_DIES)``: the send never returns and _dies() kills the worker in it.
WORKER_DIES = object()


async def _dies(destination: Any, delivery: Any) -> None:
    """Run a delivery whose worker is killed (its task cancelled) during the send."""
    worker = asyncio.ensure_future(delivery)
    await asyncio.wait_for(destination.dying.wait(), 10)
    worker.cancel()
    with pytest.raises(asyncio.CancelledError):
        await worker


class _Sent(BaseDestination):
    """A batch destination that keeps what it was sent (and can fail once it has)."""

    def __init__(self, fail_after: Optional[int] = None, error: Any = None, tag: str = "") -> None:
        super().__init__({"tag": tag}, _NO_RETRY)
        self.sent: List[Any] = []
        self.fail_after = fail_after
        self.error = error
        self.dying = asyncio.Event()

    async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        for record in records:
            if self.fail_after is not None and len(self.sent) >= self.fail_after:
                if self.error is WORKER_DIES:
                    self.dying.set()
                    await asyncio.sleep(60)
                raise self.error
            self.sent.append(record)

    async def health_check(self) -> bool:
        return True


def test_a_slice_is_about_the_park_seconds_of_the_rate() -> None:
    records = [{"id": i} for i in range(1000)]
    # 1 record a minute, 30 s: half a token, so one record per delivery.
    assert parking.slice_size(_Sent(), records, 1.0, 30.0) == 1
    assert parking.slice_size(_Sent(), records, 600.0, 30.0) == 300
    assert parking.slice_size(_Sent(), records[:10], 600.0, 30.0) == 10  # fits: no park
    assert parking.slice_size(_Sent(), records, 600.0, 0.0) == 1000  # parking off
    assert parking.slice_size(_Sent(), records, 0.0, 30.0) == 1000  # no limit now
    # A destination that takes no tokens never waits, so never parks.
    child = pipeline_destination(_PushChild.name)
    assert parking.slice_size(child, records, 1.0, 30.0) == 1000


async def test_a_fan_out_slice_counts_a_token_per_destination() -> None:
    records = [{"id": i} for i in range(10)]
    both = fan_out(_Sent(tag="a"), _Sent(tag="b"))
    routed = await both.route(records, {})
    # 2 tokens a record, 6 tokens a slice: 3 records.
    assert parking.slice_size(both, routed.records, 60.0, 6.0) == 3
    # A record worth more than a slice still goes, alone.
    assert parking.slice_size(both, routed.records, 60.0, 1.0) == 1


def test_why_a_job_is_not_parked() -> None:
    child = pipeline_destination(_PushChild.name)
    batch_api = ApiDestination(url="http://example.invalid")
    assert parking.why_not_parked(_Sent()) is None
    assert parking.why_not_parked(child) == "it sends to a pipeline"
    assert parking.why_not_parked(batch_api) == "its destination cannot be paced per record"


async def test_a_fan_out_to_a_pipeline_is_not_parked() -> None:
    both = fan_out(_Sent(), pipeline_destination(_PushChild.name))
    await both.route([{"id": 1}], {})
    assert parking.why_not_parked(both) == "it sends to a pipeline"
    # A destination of the project says so itself.
    alone = _Sent()
    setattr(alone, "why_not_parked", lambda: "it writes one file per job")
    assert parking.why_not_parked(alone) == "it writes one file per job"


def test_resume_delay_is_a_token_away_a_little_early() -> None:
    assert parking.resume_delay(1.0) == 58.0  # the next token is a minute away
    assert parking.resume_delay(10.0) == 4.0
    assert parking.resume_delay(6000.0) == 0.0
    assert parking.resume_delay(0.0) == 0.0


def test_a_plan_round_trips_through_json() -> None:
    start = StartRequest(pipeline="child", records=[{"a": 1}], params={"p": 2}, rate_limit=5.0)
    plan = ParkPlan(records=[{"id": (1, 2)}], runtime_params={"x": 1}, starts=[start])
    value = plan.to_json()
    assert value["records"] == [{"id": [1, 2]}]  # as the column will hold it
    back = ParkPlan.from_json(value)
    assert back is not None
    assert back.records == [{"id": [1, 2]}] and back.runtime_params == {"x": 1}
    assert back.starts == [start]


@pytest.mark.parametrize("value", [None, [], {"records": "x", "runtime_params": {}}, {}])
def test_a_column_without_a_plan_reads_as_none(value) -> None:
    assert ParkPlan.from_json(value) is None


@pytest.mark.parametrize("bad", [{"when": object()}, {"x": float("nan")}])
def test_a_plan_json_cannot_hold_is_refused(bad) -> None:
    with pytest.raises((TypeError, ValueError)):
        ParkPlan(records=[], runtime_params=bad, starts=[]).to_json()


def test_merged_stats_add_up_the_deliveries() -> None:
    first = {
        "start_time": 100.0,
        "end_time": 110.0,
        "records_input": 12,
        "records_output": 5,
        "transformation_times": {"t": 0.5},
        "record_skip_reasons": {"why": 1},
        "step_retries": {"s": 1},
        "record_rate_tokens": 5,
        "record_rate_wait_seconds": 1.25,
    }
    now = {
        "start_time": 200.0,
        "end_time": 210.0,
        "records_input": 0,
        "records_output": 7,
        "transformation_times": {},
        "record_skip_reasons": {"why": 2, "other": 1},
        "step_retries": {},
        "record_rate_tokens": 7,
        "record_rate_wait_seconds": 0.5,
    }
    merged = merge_parked_stats(first, now)
    assert merged["records_input"] == 12 and merged["records_output"] == 12
    assert merged["record_rate_tokens"] == 12 and merged["record_rate_wait_seconds"] == 1.75
    assert merged["transformation_times"] == {"t": 0.5}
    assert merged["record_skip_reasons"] == {"why": 3, "other": 1}
    assert merged["step_retries"] == {"s": 1}
    assert merged["start_time"] == 100.0 and merged["duration_seconds"] == 110.0
    assert merged["throughput_records_per_second"] == round(12 / 110, 2)
    assert merge_parked_stats(None, now) is now
    assert "steps" not in merged


def test_a_failed_optional_destination_of_an_earlier_slice_is_still_told() -> None:
    """The last slice's 0 replaced it: the console and the history showed no failure."""
    failed = {"destinations": 2, "destinations_failed_optional": 1}
    worked = {"destinations": 1, "destinations_failed_optional": 0}

    for first, last in ((failed, worked), (worked, failed), (failed, {})):
        merged = merge_parked_stats(first, last)
        assert (merged["destinations"], merged["destinations_failed_optional"]) == (2, 1)
    assert "destinations" not in merge_parked_stats({}, {})


def test_every_stat_says_how_two_deliveries_make_one() -> None:
    """A stat missing from the table silently kept only a parked job's last delivery's."""
    stats = JobStats()
    stats.budget = JobBudget("e", "j")
    stats.end_time = stats.start_time + 1
    stats.steps = [{}]
    stats.timeline = [{"duration_ms": 1.0}]
    stats.error_type = stats.destination_type = stats.trace_id = "x"
    stats.dedup_waits = stats.record_rate_parks = stats.records_failed = 1
    stats.destinations = stats.destinations_failed_optional = stats.retry_count = 1
    stats.sent_by_earlier_run = stats.transformed_per_slice = True
    stats.step_retries = {"s": 1}
    stats.source_fetches = {"S": {}}
    stats.error_history = []
    stats.record_rate_limit = 60.0
    stats.started_pipelines = {"p": {"runs": 1}}

    keys = set()
    for ending in (None, *JobOutcome):
        stats.ending = ending
        keys |= set(stats.to_dict())
    assert keys == set(STATS)


def test_merged_stats_keep_the_steps_of_the_first_delivery() -> None:
    """The first delivery transformed and routed every record of the job; a resumed one
    re-routes only its window of them, so its steps would count those records twice."""
    step = {"name": "t", "mode": "sync", "records_in": 12, "records_out": 12, "duration_ms": 4.0}
    route = {"name": "by_region", "mode": "route", "records_in": 12, "records_out": 12}
    first = {"start_time": 1.0, "steps": [step, route]}
    resumed = {"start_time": 2.0, "steps": [{**route, "records_in": 5, "records_out": 5}]}

    assert merge_parked_stats(first, resumed)["steps"] == [step, route]
    assert merge_parked_stats(first, {"start_time": 3.0})["steps"] == [step, route]


# ----- the worker ------------------------------------------------------------------------------


class _Counted(BaseTransformation):
    """Counts its calls (a resumed delivery must not transform again)."""

    name = "record_rate_parking_counted"
    calls = 0

    def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        type(self).calls += 1
        runtime_params["enriched"] = "yes"  # read by define_destination on resume too
        return [{**r, "t": True} for r in records]


class _AsksForAChild(BaseTransformation):
    name = "record_rate_parking_asks"

    def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
        start_pipeline(_Child.name, params={})
        return records


def _register(monkeypatch, destination: Any, steps: Optional[List[Any]] = None) -> List[Any]:
    """The test pipeline; returns the runtime params each define_destination call saw."""
    seen: List[Any] = []

    def define_destination(records: Any, params: Any) -> Any:
        seen.append(params.get("enriched"))
        return destination

    pipe = SimpleNamespace(
        name=PIPE,
        define_transformations=lambda records, params: list(steps or []),
        define_destination=define_destination,
    )
    real_get = pipeline_registry.get
    monkeypatch.setattr(
        pipeline_registry, "get", lambda name: pipe if name == PIPE else real_get(name)
    )
    _Counted.calls = 0
    return seen


def _payload(records: int = 12, rate: Optional[float] = RATE, **extra: Any) -> Dict[str, Any]:
    metadata: Dict[str, Any] = {"runtime_params": {}}
    if rate is not None:
        metadata["record_rate_limit"] = rate
    return {
        "schema_version": 2,
        "execution_id": "e",
        "job_id": "j",
        "pipeline_name": PIPE,
        "source": {
            "type": "StaticSource",
            "config": {"records": [{"id": i} for i in range(records)]},
        },
        "metadata": metadata,
        **extra,
    }


async def _run(db_file: str, payload: Dict[str, Any], job_id: str = "j") -> bool:
    executor = WorkerExecutor(database_url=f"sqlite+aiosqlite:///{db_file}")
    try:
        return await executor.execute_job({**payload, "job_id": job_id})
    finally:
        await executor.close()


def _job(db: Session, job_id: str = "j") -> Job:
    db.expire_all()
    return db.query(Job).filter(Job.job_id == job_id).one()


def _ids(records: List[Any]) -> List[int]:
    return [r["id"] for r in records]


def _parked() -> float:
    return metrics.jobs_processed_total.labels(pipeline=PIPE, status="parked")._value.get()


def _events(caplog, name: str) -> List[Any]:
    return [r for r in caplog.records if getattr(r, "event", None) == name]


async def test_each_slice_is_sent_as_its_jobs_delivery_from_its_position(
    db, db_file, monkeypatch
) -> None:
    seen: List[Any] = []

    class Seeing(_Sent):
        async def send(self, records: Any, metadata: Any = None) -> None:
            seen.append(current_delivery())

    _register(monkeypatch, Seeing())
    for _ in range(3):
        assert await _run(db_file, _payload()) is True

    assert seen == [("j", 0), ("j", 5), ("j", 10)]
    assert current_delivery() is None


async def test_a_long_job_is_sent_in_slices_over_several_deliveries(
    db, db_file, monkeypatch, caplog
) -> None:
    caplog.set_level(logging.INFO)
    destination = _Sent()
    seen = _register(monkeypatch, destination, steps=[_Counted()])
    parked_before = _parked()

    assert await _run(db_file, _payload()) is True
    job = _job(db)
    assert (job.state, job.parked_sent, job.attempts) == ("pending", 5, 0)
    assert job.next_attempt_at is not None
    assert job.stats["parked"] is True and job.stats["records_left"] == 7
    assert job.stats["record_rate_parks"] == 1
    assert _ids(destination.sent) == [0, 1, 2, 3, 4]
    assert _parked() == parked_before + 1
    (log,) = _events(caplog, "job_parked")
    assert (getattr(log, "records_sent"), getattr(log, "records_left")) == (5, 7)

    # The next delivery: whatever the message's source says, the plan is what it sends,
    # and the records are not transformed again.
    assert await _run(db_file, _payload(records=1)) is True
    assert _ids(destination.sent) == list(range(10))
    assert _job(db).parked_sent == 10
    assert _events(caplog, "job_resumed")

    assert await _run(db_file, _payload(records=0)) is True
    job = _job(db)
    assert job.state == "completed"
    assert (job.parked_sent, job.parked_records) == (None, None)
    assert _ids(destination.sent) == list(range(12))
    writes = _events(caplog, "record_rate_sent")
    assert [event.record_positions for event in writes] == [
        [1, 2, 3, 4, 5],
        [6, 7, 8, 9, 10],
        [11, 12],
    ]
    assert all(event.plan_records == 12 for event in writes)
    assert all(r["t"] for r in destination.sent)
    assert _Counted.calls == 1
    assert seen == ["yes", "yes", "yes"]  # the steps' runtime params came back each time
    # The row says what the whole job did.
    assert job.processed_records == 12
    assert job.stats["records_input"] == 12 and job.stats["records_output"] == 12
    assert job.stats["record_rate_tokens"] == 12
    assert job.stats["record_rate_parks"] == 2
    assert "parked" not in job.stats
    assert JobManager(db).record_rate_totals("e")["jobs_parked"] == 1
    assert JobManager(db).record_rate_totals("e")["parks"] == 2
    # The execution's totals count the whole job once, not its last slice.
    execution = db.query(Execution).filter(Execution.execution_id == "e").one()
    assert (execution.records_in, execution.records_out) == (12, 12)
    # The step the first delivery ran is still the row's: resumed ones transform nothing.
    steps = [(s["name"], s["records_in"], s["records_out"]) for s in job.stats["steps"]]
    assert steps == [("record_rate_parking_counted", 12, 12)]


async def test_a_stale_copy_of_the_message_resumes_too(db, db_file, monkeypatch) -> None:
    destination = _Sent()
    _register(monkeypatch, destination)
    assert await _run(db_file, _payload()) is True
    # Kafka delivers the original message again: it claims the parked job and goes on
    # from where it was, instead of sending the job from the start.
    for _ in range(2):
        assert await _run(db_file, _payload()) is True
    assert _ids(destination.sent) == list(range(12))


async def test_a_crash_mid_slice_sends_that_slice_again_and_nothing_before(
    db, db_file, monkeypatch
) -> None:
    destination = _Sent()
    _register(monkeypatch, destination)
    assert await _run(db_file, _payload()) is True  # 0..4, parked at 5

    destination.fail_after, destination.error = 7, WORKER_DIES  # dies after 5, 6
    await _dies(destination, _run(db_file, _payload()))
    job = _job(db)
    assert (job.state, job.parked_sent) == ("running", 5)  # the lease sweep's to requeue
    db.query(Job).update({"state": "pending"})
    db.commit()

    destination.fail_after = None
    for _ in range(2):
        assert await _run(db_file, _payload()) is True
    # 5 and 6 twice (the slice in flight), never 0..4.
    assert _ids(destination.sent) == [0, 1, 2, 3, 4, 5, 6, 5, 6, 7, 8, 9, 10, 11]
    assert _job(db).state == "completed"


async def test_a_failed_slice_keeps_the_plan_and_a_retry_sends_on(db, db_file, monkeypatch) -> None:
    destination = _Sent()
    _register(monkeypatch, destination)
    assert await _run(db_file, _payload()) is True

    destination.fail_after = 5
    destination.error = PermanentDestinationError("api", "HTTP 400")
    assert await _run(db_file, _payload()) is False
    job = _job(db)
    assert (job.state, job.parked_sent) == ("failed", 5)
    assert job.parked_records is not None

    JobManager(db).requeue_failed("e")  # /retry-failed
    db.commit()
    destination.fail_after = None
    for _ in range(2):
        assert await _run(db_file, _payload()) is True
    assert _ids(destination.sent) == list(range(12))


async def test_a_job_that_fits_in_a_slice_is_not_parked(db, db_file, monkeypatch) -> None:
    destination = _Sent()
    _register(monkeypatch, destination)
    assert await _run(db_file, _payload(records=5)) is True
    job = _job(db)
    assert (job.state, job.parked_sent, job.parked_records) == ("completed", None, None)
    assert "record_rate_parks" not in job.stats


@pytest.mark.parametrize("setting", ["0", None])
async def test_parking_off_or_no_limit_sends_in_one_delivery(
    db, db_file, monkeypatch, setting
) -> None:
    destination = _Sent()
    _register(monkeypatch, destination)
    if setting is not None:
        monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", setting)
    else:
        from reflowfy.store.models import RateLimitState

        db.query(RateLimitState).delete()  # a run with no record limit has no bucket
        db.commit()
    assert await _run(db_file, _payload(rate=RATE if setting else None)) is True
    assert _ids(destination.sent) == list(range(12))
    assert _job(db).state == "completed"


async def test_a_lifted_limit_is_not_parked(db, db_file, monkeypatch) -> None:
    from reflowfy.store.models import RateLimitState

    db.query(RateLimitState).update({"refill_rate": 0.0})
    db.commit()
    destination = _Sent()
    _register(monkeypatch, destination)
    assert await _run(db_file, _payload()) is True
    assert _job(db).state == "completed"


async def test_a_job_whose_params_json_cannot_hold_is_sent_whole(
    db, db_file, monkeypatch, caplog
) -> None:
    caplog.set_level(logging.INFO)

    class _Opaque(BaseTransformation):
        name = "record_rate_parking_opaque"

        def apply(self, records: List[Any], runtime_params: Dict[str, Any]) -> List[Any]:
            runtime_params["client"] = object()
            return records

    destination = _Sent()
    _register(monkeypatch, destination, steps=[_Opaque()])
    assert await _run(db_file, _payload()) is True
    assert _ids(destination.sent) == list(range(12))
    (log,) = _events(caplog, "record_rate_park_unavailable")
    assert getattr(log, "reason") == "not_json"


async def test_a_plan_that_cannot_be_saved_sends_the_job_whole(
    db, db_file, monkeypatch, caplog
) -> None:
    caplog.set_level(logging.INFO)

    async def broken(self: Any, job_id: str, token: Any, plan: Any, **_: Any) -> bool:
        return await parking.JobParking._save_park_plan(
            cast(Any, SimpleNamespace(_async_session=None, _owned=WorkerExecutor._owned)),
            job_id,
            token,
            plan,
        )

    monkeypatch.setattr(WorkerExecutor, "_save_park_plan", broken)
    destination = _Sent()
    _register(monkeypatch, destination)
    assert await _run(db_file, _payload()) is True
    assert _ids(destination.sent) == list(range(12))
    (log,) = _events(caplog, "record_rate_park_unavailable")
    assert getattr(log, "reason") == "database_error"


async def test_a_job_sending_to_a_pipeline_keeps_its_worker(db, db_file, monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    destination = _Sent()
    _register(monkeypatch, destination)
    monkeypatch.setattr(executor_mod, "why_not_parked", lambda d: "it sends to a pipeline")
    assert await _run(db_file, _payload()) is True
    assert _ids(destination.sent) == list(range(12))
    (log,) = _events(caplog, "record_rate_park_unavailable")
    assert getattr(log, "reason") == "it sends to a pipeline"


async def test_an_untracked_job_is_not_parked(db, db_file, monkeypatch) -> None:
    destination = _Sent()
    _register(monkeypatch, destination)
    assert await _run(db_file, _payload(), job_id="no-row") is True
    assert _ids(destination.sent) == list(range(12))


async def test_a_missing_plan_never_replays_a_delivered_prefix(
    db, db_file, monkeypatch, caplog
) -> None:
    caplog.set_level(logging.INFO)
    db.query(Job).update({"parked_sent": 5})
    db.commit()
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", "0")
    destination = _Sent()
    _register(monkeypatch, destination)
    assert await _run(db_file, _payload()) is False
    assert _ids(destination.sent) == []
    assert _events(caplog, "parked_plan_missing")
    assert _job(db).state == "failed"


async def test_the_start_requests_are_made_once_with_the_last_slice(
    db, db_file, monkeypatch
) -> None:
    destination = _Sent()
    _register(monkeypatch, destination, steps=[_AsksForAChild()])

    assert await _run(db_file, _payload()) is True
    assert await _run(db_file, _payload()) is True
    assert db.query(PipelineStart).count() == 0  # not before the job is done
    assert await _run(db_file, _payload()) is True
    db.expire_all()
    (start,) = db.query(PipelineStart).all()
    assert start.pipeline_name == _Child.name
    assert _job(db).stats["started_pipelines"] == {_Child.name: {"runs": 1, "records": 0}}


async def test_a_router_slices_on_what_it_routed(db, db_file, monkeypatch) -> None:
    sent = _Sent()

    @record_destination(per_record=True, name="record_rate_parking_router")
    def router(record: Any, params: Any) -> Any:
        return sent

    _register(monkeypatch, router)
    for _ in range(3):
        assert await _run(db_file, _payload()) is True
    assert _ids(sent.sent) == list(range(12))
    assert _job(db).state == "completed"


async def test_dedup_claims_each_slice_as_it_goes(db, db_file, monkeypatch) -> None:
    db.add(Job(job_id="other", execution_id="e", job_payload={}, batch_number=1, state="pending"))
    db.commit()
    destination = _Sent()
    _register(monkeypatch, destination)
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", "0")
    # Another job already sent records 0..6.
    assert await _run(db_file, _payload(records=7, dedup_check=True), job_id="other") is True
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", "0.05")
    destination.sent.clear()

    payload = _payload(dedup_check=True)
    assert await _run(db_file, payload) is True  # 0..4 all sent already: parks on
    assert destination.sent == [] and _job(db).state == "pending"
    for _ in range(2):
        assert await _run(db_file, payload) is True
    assert _ids(destination.sent) == [7, 8, 9, 10, 11]
    job = _job(db)
    assert job.state == "completed"
    assert job.stats["records_deduplicated"] == 7
    db.expire_all()
    assert db.query(ProcessedRecord).count() == 12


async def test_a_parked_job_with_a_duplicate_in_its_last_slice_keeps_every_start(
    db, db_file, monkeypatch
) -> None:
    """define_destination runs again when dedup drops records; what it asked for in the
    earlier slices was dropped with the call being replaced."""
    db.add(Job(job_id="other", execution_id="e", job_payload={}, batch_number=1, state="pending"))
    db.commit()
    destination = _Sent()
    _register(monkeypatch, destination)
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", "0")
    other = _payload(dedup_check=True)
    other["source"]["config"]["records"] = [{"id": 11}]
    assert await _run(db_file, other, job_id="other") is True
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", "0.05")

    def define_destination(records: Any, params: Any) -> Any:
        start_pipeline(_PushChild.name, records=[r["id"] for r in records])
        return destination

    pipeline_registry.get(PIPE).define_destination = define_destination
    for _ in range(3):
        assert await _run(db_file, _payload(dedup_check=True)) is True
    assert _job(db).state == "completed"
    [row] = db.query(PipelineStart).all()
    assert sorted(row.records) == list(range(12))  # each once: the saved request has them all


@pytest.mark.parametrize("seconds", ["0", "0.05"])
@pytest.mark.parametrize("per_slice", [False, True])
async def test_a_retry_after_part_of_a_send_asks_for_the_child_with_every_record(
    db, db_file, monkeypatch, seconds: str, per_slice: bool
) -> None:
    """The records its failed run had sent were left out of the child run's as well."""
    from reflowfy.core.delivery import report_sent

    class Partly(_Sent):
        broken = True

        async def _send_retrying(self, records: Any, metadata: Any) -> None:
            if self.broken and records[-1]["id"] == 11:
                self.sent.extend(records[:-1])
                await report_sent(self, records[:-1], metadata)
                raise ValueError("the last one")
            await super()._send_retrying(records, metadata)

    destination = Partly()
    _register(monkeypatch, destination)
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", seconds)

    def define_destination(records: Any, params: Any) -> Any:
        start_pipeline(_PushChild.name, records=[r["id"] for r in records])
        return destination

    pipeline = pipeline_registry.get(PIPE)
    pipeline.define_destination = define_destination
    pipeline.transform_per_slice = per_slice
    for _ in range(4):
        if _job(db).state != "failed":
            await _run(db_file, _payload(dedup_check=True))
            db.expire_all()
    assert _job(db).state == "failed"
    destination.broken = False
    assert JobManager(db).requeue_failed("e")
    db.commit()
    assert await _run(db_file, _payload(dedup_check=True)) is True

    assert _job(db).state == "completed"
    assert sorted(r["id"] for r in destination.sent) == list(range(12))
    [row] = db.query(PipelineStart).all()
    assert sorted(row.records) == list(range(12))


async def test_a_wholly_duplicate_last_slice_ends_deduplicated(db, db_file, monkeypatch) -> None:
    db.add(Job(job_id="other", execution_id="e", job_payload={}, batch_number=1, state="pending"))
    db.commit()
    destination = _Sent()
    _register(monkeypatch, destination)
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", "0")
    assert await _run(db_file, _payload(dedup_check=True), job_id="other") is True
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", "0.05")
    destination.sent.clear()
    for _ in range(3):
        assert await _run(db_file, _payload(dedup_check=True)) is True
    assert destination.sent == []
    assert _job(db).state == "deduplicated"


async def test_a_cancel_while_parked_drops_the_saved_records(db, db_file, monkeypatch) -> None:
    _register(monkeypatch, _Sent())
    assert await _run(db_file, _payload()) is True
    assert JobManager(db).cancel_unstarted_jobs("e") == 1
    job = _job(db)
    assert (job.state, job.parked_records) == ("cancelled", None)


async def test_the_execution_ending_mid_job_cancels_it_and_clears_the_plan(
    db, db_file, monkeypatch
) -> None:
    from reflowfy.store.models import RateLimitState

    _register(monkeypatch, _Sent())
    assert await _run(db_file, _payload()) is True
    db.query(RateLimitState).delete()  # /cancel deleted the bucket
    db.commit()
    assert await _run(db_file, _payload()) is True
    job = _job(db)
    assert (job.state, job.parked_sent, job.parked_records) == ("cancelled", None, None)


# ----- the manager's view ----------------------------------------------------------------------


async def test_a_parked_job_is_not_a_scheduled_retry_and_its_progress_counts(
    db, db_file, monkeypatch
) -> None:
    from datetime import timedelta

    from reflowfy.store.db_clock import host_now

    _register(monkeypatch, _Sent())
    assert await _run(db_file, _payload()) is True
    db.query(Job).update({"next_attempt_at": host_now() + timedelta(minutes=1)})
    db.commit()
    jobs = JobManager(db)
    assert jobs.count_scheduled_retries("e") == 0
    assert jobs.parked_progress("e") == 5


def test_the_stall_warning_waits_while_parked_jobs_move_on() -> None:
    from reflowfy.reflow_manager.drive_loop import DriveLoop, LoopState

    progress = iter([5, 5, 10])
    loop = SimpleNamespace(
        job_manager=SimpleNamespace(parked_progress=lambda execution_id: next(progress))
    )
    track = LoopState(progress_at=0.0, warned_at=0.0)
    now = time.time()
    assert DriveLoop._parked_progressed(cast(Any, loop), "e", track, now) is True
    assert (track.parked_sent, track.progress_at) == (5, now)
    assert DriveLoop._parked_progressed(cast(Any, loop), "e", track, now + 1) is False
    assert (
        DriveLoop._parked_progressed(
            cast(Any, loop), "e", LoopState(progress_at=0.0, warned_at=0.0), now
        )
        is True
    )


async def test_resuming_outside_a_job_has_no_start_buffer() -> None:
    sent = _Sent()
    pipe = SimpleNamespace(name=PIPE, define_destination=lambda records, params: sent)
    plan = ParkPlan(records=[{"id": 1}, {"id": 2}], runtime_params={}, starts=[])
    stats = SimpleNamespace(parked_sent=1, record_rate_parks=0, start_depth=0)
    executor = WorkerExecutor(database_url="sqlite+aiosqlite://")
    try:
        left, routed, steps, destination = await executor._resume(
            "j", plan, cast(Any, stats), pipe, 5
        )
    finally:
        await executor.close()
    assert left == routed == [{"id": 2}] and steps == [] and destination is sent


async def test_a_job_retry_retry_keeps_the_plan_and_sends_on(db, db_file, monkeypatch) -> None:
    from reflowfy.core.exceptions import DestinationError
    from reflowfy.core.job_retry import JobRetryConfig

    destination = _Sent()
    _register(monkeypatch, destination)
    payload = _payload()
    payload["metadata"]["job_retry"] = JobRetryConfig(max_retries=2, backoff_seconds=0).to_dict()
    assert await _run(db_file, payload) is True  # 0..4, parked at 5

    destination.fail_after, destination.error = 6, DestinationError("sink", "down")
    assert await _run(db_file, payload) is False
    job = _job(db)
    assert (job.state, job.parked_sent) == ("pending", 5)  # a retry, at its position
    assert job.parked_records is not None and job.stats["retry_scheduled"] is True

    destination.fail_after = None
    db.query(Job).update({"next_attempt_at": None})
    db.commit()
    for _ in range(2):
        assert await _run(db_file, payload) is True
    # 5 once in the failed slice, then again by the retry: never 0..4.
    assert _ids(destination.sent) == [0, 1, 2, 3, 4, 5, 5, 6, 7, 8, 9, 10, 11]
    assert _job(db).state == "completed"


async def test_the_retried_slice_sees_its_retry_count(db, db_file, monkeypatch) -> None:
    from reflowfy.core.exceptions import DestinationError
    from reflowfy.core.job_retry import JobRetryConfig

    destination = _Sent()
    counts: List[Any] = []

    def define_destination(records: Any, params: Any) -> Any:
        counts.append(params.get("retry_count"))
        return destination

    pipe = SimpleNamespace(
        name=PIPE,
        define_transformations=lambda records, params: [],
        define_destination=define_destination,
    )
    real_get = pipeline_registry.get
    monkeypatch.setattr(
        pipeline_registry, "get", lambda name: pipe if name == PIPE else real_get(name)
    )
    payload = _payload()
    payload["metadata"]["job_retry"] = JobRetryConfig(max_retries=2, backoff_seconds=0).to_dict()
    assert await _run(db_file, payload) is True
    destination.fail_after, destination.error = 5, DestinationError("sink", "down")
    assert await _run(db_file, payload) is False
    destination.fail_after = None
    db.query(Job).update({"next_attempt_at": None})
    db.commit()
    assert await _run(db_file, payload) is True
    assert counts[-1] == 1


async def test_a_park_refused_because_the_run_ended_cancels_the_job(
    db, db_file, monkeypatch, caplog
) -> None:
    caplog.set_level(logging.INFO)

    class _CancelsTheRun(_Sent):
        async def send(self, records: List[Any], metadata: Optional[Dict[str, Any]] = None):
            await super().send(records, metadata)
            # /cancel lands after the slice was sent, before the job parks.
            db.query(Execution).update({"state": "cancelled"})
            db.commit()

    destination = _CancelsTheRun()
    _register(monkeypatch, destination)
    assert await _run(db_file, _payload()) is True
    job = _job(db)
    assert (job.state, job.parked_sent, job.parked_records) == ("cancelled", None, None)
    assert "7 of its records were not sent" in (job.error_message or "")
    assert _ids(destination.sent) == [0, 1, 2, 3, 4]
    assert not _events(caplog, "job_parked")


async def test_a_last_slice_other_jobs_sent_completes_the_job_and_keeps_its_starts(
    db, db_file, monkeypatch
) -> None:
    db.add(Job(job_id="other", execution_id="e", job_payload={}, batch_number=1, state="pending"))
    db.commit()
    destination = _Sent()
    _register(monkeypatch, destination, steps=[_AsksForAChild()])
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", "0")
    other = _payload(records=12, dedup_check=True)
    other["source"]["config"]["records"] = [{"id": i} for i in (10, 11)]
    assert await _run(db_file, other, job_id="other") is True  # 10 and 11 sent already
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", "0.05")
    db.query(PipelineStart).delete()
    db.commit()
    destination.sent.clear()

    for _ in range(3):
        assert await _run(db_file, _payload(dedup_check=True)) is True
    assert _ids(destination.sent) == list(range(10))
    job = _job(db)
    assert job.state == "completed"
    assert job.stats["records_deduplicated"] == 2 and job.stats["records_output"] == 10
    db.expire_all()
    assert db.query(PipelineStart).count() == 1


async def test_a_resumed_delivery_routes_only_what_it_may_send(db, db_file, monkeypatch):
    sent = _Sent()
    routed: List[int] = []

    @record_destination(per_record=True, name="record_rate_parking_counting_router")
    def router(record: Any, params: Any) -> Any:
        routed.append(record["id"])
        return sent

    _register(monkeypatch, router)
    for _ in range(3):
        assert await _run(db_file, _payload()) is True
    # The first delivery routes the whole job (before it knows it will park); the
    # next ones only the 5 and then the 2 records each may send.
    assert routed == list(range(12)) + [5, 6, 7, 8, 9] + [10, 11]
    assert _ids(sent.sent) == list(range(12))


async def test_a_resumed_delivery_with_the_limit_lifted_sends_the_rest(
    db, db_file, monkeypatch
) -> None:
    from reflowfy.store.models import RateLimitState

    destination = _Sent()
    _register(monkeypatch, destination)
    assert await _run(db_file, _payload()) is True
    db.query(RateLimitState).update({"refill_rate": 0.0})
    db.commit()
    assert await _run(db_file, _payload()) is True
    assert _ids(destination.sent) == list(range(12))
    assert _job(db).state == "completed"


async def test_a_router_that_skips_records_still_moves_the_position(
    db, db_file, monkeypatch
) -> None:
    from reflowfy.core.exceptions import SkipRecord

    sent = _Sent()
    flaky = {"on": False}

    @record_destination(per_record=True, name="record_rate_parking_skipping_router")
    def router(record: Any, params: Any) -> Any:
        if flaky["on"] and record["id"] in (6, 9):
            raise SkipRecord("gone")
        return sent

    _register(monkeypatch, router)
    assert await _run(db_file, _payload()) is True
    flaky["on"] = True  # the router now skips 6 and 9 (the last one of the window)
    assert await _run(db_file, _payload()) is True
    assert _job(db).parked_sent == 10
    assert await _run(db_file, _payload()) is True
    assert _ids(sent.sent) == [0, 1, 2, 3, 4, 5, 7, 8, 10, 11]


def test_parked_jobs_hold_their_place_under_the_cap() -> None:
    from reflowfy.reflow_manager.drive_loop import DriveLoop

    jobs = [
        SimpleNamespace(parked_sent=3),
        SimpleNamespace(parked_sent=None),
        SimpleNamespace(parked_sent=None),
        SimpleNamespace(parked_sent=0),
    ]
    loop = SimpleNamespace(job_manager=SimpleNamespace(count_parked=lambda execution_id: 2))
    # 3 free slots, 2 held by parked jobs: both parked ones go, and one new job.
    kept = DriveLoop._within_cap(cast(Any, loop), "e", cast(Any, jobs), 3)
    assert kept == [jobs[0], jobs[1], jobs[3]]
    assert DriveLoop._within_cap(cast(Any, loop), "e", cast(Any, jobs), 1) == [jobs[0], jobs[3]]


async def test_parked_jobs_are_counted_and_sent_first(db, db_file, monkeypatch) -> None:
    db.add(Job(job_id="new", execution_id="e", job_payload={}, batch_number=0, state="pending"))
    db.commit()
    _register(monkeypatch, _Sent())
    assert await _run(db_file, _payload()) is True
    db.query(Job).filter(Job.job_id == "j").update({"next_attempt_at": None})
    db.commit()
    jobs = JobManager(db)
    assert jobs.count_parked("e") == 1
    assert [j.job_id for j in jobs.get_pending_jobs("e", limit=5)] == ["j", "new"]


async def test_a_parked_job_waiting_for_its_retry_holds_no_slot(db, db_file, monkeypatch) -> None:
    """Two of them held every slot of the run until their backoff ended."""
    from reflowfy.core.job_retry import JobRetryConfig

    destination = _Sent()
    _register(monkeypatch, destination)
    payload = _payload()
    payload["metadata"]["job_retry"] = JobRetryConfig(
        max_retries=1, retry_on=(PermanentDestinationError,), never_retry=()
    ).to_dict()
    assert await _run(db_file, payload) is True
    assert JobManager(db).count_parked("e") == 1
    destination.fail_after = 5
    destination.error = PermanentDestinationError("api", "HTTP 400")
    await _run(db_file, payload)
    job = _job(db)
    assert (job.state, job.parked_sent) == ("pending", 5)
    assert JobManager(db).count_parked("e") == 0


async def test_retry_failed_keeps_a_parked_jobs_stats(db, db_file, monkeypatch) -> None:
    destination = _Sent()
    _register(monkeypatch, destination)
    assert await _run(db_file, _payload()) is True
    destination.fail_after = 5
    destination.error = PermanentDestinationError("api", "HTTP 400")
    assert await _run(db_file, _payload()) is False
    JobManager(db).requeue_failed("e")
    db.commit()
    assert _job(db).stats["records_output"] == 5
    destination.fail_after = None
    for _ in range(2):
        assert await _run(db_file, _payload()) is True
    assert _job(db).stats["records_output"] == 12


async def test_a_resumed_fan_out_sends_fewer_records_than_its_window(db, db_file, monkeypatch):
    # Two tokens a record: a resumed delivery looks at a slice's worth of records (5) and
    # sends the 2 its tokens pay for; the position moves by those 2, not the window.
    a, b = _Sent(tag="a"), _Sent(tag="b")
    _register(monkeypatch, fan_out(a, b))
    assert await _run(db_file, _payload()) is True
    assert _job(db).parked_sent == 2
    assert await _run(db_file, _payload()) is True
    assert _job(db).parked_sent == 4
    for _ in range(10):
        if _job(db).state == "completed":
            break
        assert await _run(db_file, _payload()) is True
    assert _job(db).state == "completed"
    assert _ids(a.sent) == list(range(12)) and _ids(b.sent) == list(range(12))


async def test_windowed_routing_defers_the_first_hook_and_preserves_delivery_order(
    db, db_file, monkeypatch
):
    dest = _Sent()
    _register(monkeypatch, dest)
    pipe = pipeline_registry.get(PIPE)
    windows = []

    def route(records, params):
        windows.append(_ids(records))
        return dest

    monkeypatch.setattr(pipe, "record_rate_windowed_routing", True, raising=False)
    monkeypatch.setattr(pipe, "define_destination", route)
    for _ in range(3):
        assert await _run(db_file, _payload())
    assert windows == [list(range(5)), list(range(5, 10)), [10, 11]]
    assert _ids(dest.sent) == list(range(12))
    assert _job(db).state == "completed"


def test_slow_runs_get_one_record_per_delivery():
    assert parking.window_size(5, 30) == 1
    assert parking.window_size(60, 30) == 30


def test_rate_raise_wakes_parked_work_without_cutting_short_job_retry(db):
    from reflowfy.reflow_manager.rate_limiter import change_rate_limits
    from datetime import datetime, timedelta

    future = datetime.now() + timedelta(minutes=5)
    db.query(Execution).update({"record_rate_limit": 5})
    db.query(Job).update({"parked_sent": 1, "next_attempt_at": future, "stats": {"parked": True}})
    db.add(
        Job(
            job_id="retry",
            execution_id="e",
            state="pending",
            job_payload={},
            parked_sent=1,
            next_attempt_at=future,
            stats={"retry_scheduled": True},
        )
    )
    db.commit()
    change_rate_limits(db, "e", {"record_rate_limit": 600})
    # Due now, not NULL: its last send may not be marked yet.
    assert _job(db).next_attempt_at < future - timedelta(minutes=4)
    assert _job(db, "retry").next_attempt_at == future


async def test_crash_before_first_park_preserves_source_count(db, db_file, monkeypatch):
    destination = _Sent(fail_after=2, error=WORKER_DIES)
    _register(monkeypatch, destination)
    await _dies(destination, _run(db_file, _payload()))
    assert _job(db).parked_sent == 0
    db.query(Job).update({"state": "pending"})
    db.commit()
    destination.fail_after = None
    for _ in range(3):
        assert await _run(db_file, _payload())
    assert _job(db).stats["records_input"] == 12


@pytest.mark.parametrize("committed", [False, True])
async def test_disconnect_during_checkpoint_preserves_every_record(
    db, db_file, monkeypatch, committed
):
    destination = _Sent()
    _register(monkeypatch, destination)
    original = WorkerExecutor._write_job_row
    failures = 0

    async def disconnect(self, execution_id, job_id, stats, retry, **kwargs):
        nonlocal failures
        if stats.ending is JobOutcome.PARKED and failures < 4:
            if committed and failures == 0:
                await original(self, execution_id, job_id, stats, retry, **kwargs)
            failures += 1
            raise ConnectionError("checkpoint connection lost")
        return await original(self, execution_id, job_id, stats, retry, **kwargs)

    monkeypatch.setattr("reflowfy.worker.job_store.random.uniform", lambda *_: 0)
    monkeypatch.setattr(WorkerExecutor, "_write_job_row", disconnect)
    assert await _run(db_file, _payload())
    job = _job(db)
    assert (failures, job.state, job.parked_sent, job.processed_records) == (4, "pending", 5, 5)
    assert await _run(db_file, _payload())
    assert await _run(db_file, _payload())
    assert _ids(destination.sent) == list(range(12))
    assert _job(db).state == "completed"


async def test_a_park_that_job_retry_takes_over_keeps_what_its_slice_asked_for(
    db, db_file, monkeypatch
) -> None:
    """The write that parks the job fails, and JOB_TIMEOUT_SECONDS ends it before the next try.
    Its position was saved without the plan, and the child run lacked that slice's records."""

    @transformation(per_record=True, name="record_rate_parking_asks_each")
    def asks_each(record: Any, params: Any) -> Any:
        start_pipeline(_PushChild.name, records=[record["id"]])
        return record

    destination = _Sent()
    _register(monkeypatch, destination, steps=[asks_each])
    original = WorkerExecutor._write_job_row
    failed = []

    async def refused_once(self, execution_id, job_id, stats, retry, **kwargs):
        if stats.ending is JobOutcome.PARKED and not failed:
            failed.append(True)
            raise RuntimeError("the write is refused once")
        return await original(self, execution_id, job_id, stats, retry, **kwargs)

    monkeypatch.setenv("JOB_TIMEOUT_SECONDS", "1")
    monkeypatch.setattr(WorkerExecutor, "_save_retry_delays", (30.0,))
    monkeypatch.setattr(WorkerExecutor, "_write_job_row", refused_once)
    payload = _payload()
    payload["metadata"]["job_retry"] = JobRetryConfig(max_retries=1, backoff_seconds=0).to_dict()
    assert (await _until_done(db, db_file, payload)).state == "completed"
    assert failed and _ids(destination.sent) == list(range(12))
    [row] = db.query(PipelineStart).all()
    assert sorted(row.records) == list(range(12))


async def _until_done(db: Any, db_file: str, payload: Dict[str, Any]) -> Job:
    for _ in range(8):
        await _run(db_file, payload)
        if _job(db).state != "pending":
            break
    return _job(db)


async def test_a_router_that_starts_a_pipeline_asks_once_for_a_job_parked_whole(
    db, db_file, monkeypatch
) -> None:
    """It is called again for each slice, and its child run got those records twice."""
    sent = _Sent()

    @record_destination(per_record=True, name="record_rate_parking_starting_router")
    def router(record: Any, params: Any) -> Any:
        start_pipeline(_PushChild.name, records=[record["id"]])
        return sent

    _register(monkeypatch, router)
    pipeline_registry.get(PIPE).transform_per_slice = False
    assert (await _until_done(db, db_file, _payload())).state == "completed"
    [row] = db.query(PipelineStart).all()
    assert sorted(row.records) == list(range(12))


async def test_windowed_routing_refuses_a_start_with_part_of_the_records(
    db, db_file, monkeypatch
) -> None:
    destination = _Sent()
    _register(monkeypatch, destination)
    pipe = pipeline_registry.get(PIPE)

    def route(records: Any, params: Any) -> Any:
        start_pipeline(_PushChild.name, records=[r["id"] for r in records])
        return destination

    monkeypatch.setattr(pipe, "record_rate_windowed_routing", True, raising=False)
    monkeypatch.setattr(pipe, "define_destination", route)
    assert await _run(db_file, _payload()) is False
    assert "first window only" in _job(db).error_message and destination.sent == []


async def test_windowed_routing_starts_a_run_that_takes_no_records(
    db, db_file, monkeypatch
) -> None:
    from reflowfy.core.start_buffer import StartRequest, current_buffer

    destination = _Sent()
    _register(monkeypatch, destination)
    pipe = pipeline_registry.get(PIPE)

    def route(records: Any, params: Any) -> Any:
        buffer = current_buffer()
        assert buffer is not None
        buffer.add(StartRequest("plain", params={"day": 1}))
        return destination

    monkeypatch.setattr(pipe, "record_rate_windowed_routing", True, raising=False)
    monkeypatch.setattr(pipe, "define_destination", route)
    assert await _run(db_file, _payload()) is True
    assert _ids(destination.sent) == [0, 1, 2, 3, 4]


async def test_equal_numbers_are_each_sent(db, db_file, monkeypatch) -> None:
    """Python has one object for a small number: the slice's last record was looked up as its
    last copy, and what was between was passed over."""
    a, b = _Sent(tag="a"), _Sent(tag="b")
    _register(monkeypatch, fan_out(a, b))
    payload = _payload()
    payload["source"]["config"]["records"] = [7] * 12
    job = await _until_done(db, db_file, payload)
    assert (job.state, a.sent, b.sent) == ("completed", [7] * 12, [7] * 12)


@pytest.mark.parametrize("routed", [False, True])
async def test_a_hook_that_drops_what_is_left_was_asked_about_the_whole_job(
    db, db_file, monkeypatch, routed: bool
) -> None:
    """Only record 0 is urgent. The job was sent whole without a rate limit, and failed on
    its second slice with one."""
    from reflowfy.core.exceptions import SkipJob

    sent = _Sent()

    @record_destination(per_record=True, name="record_rate_parking_urgent_router")
    def router(record: Any, params: Any) -> Any:
        return sent

    def define_destination(records: Any, params: Any) -> Any:
        if not any(r["id"] == 0 for r in records):
            raise SkipJob("nothing urgent")
        return router if routed else sent

    _register(monkeypatch, sent)
    pipe = pipeline_registry.get(PIPE)
    pipe.define_destination, pipe.transform_per_slice = define_destination, False
    job = await _until_done(db, db_file, _payload())
    assert job.state == "completed", job.error_message
    assert _ids(sent.sent) == list(range(12)) and job.stats["records_output"] == 12


@transformation("record_rate_parking_seen", per_record=True)
def _seen(record: Any, params: Any) -> Any:
    params["seen"] = params.get("seen", 0) + 1
    return {**record, "seen": True}


def _sliced(monkeypatch: Any, sent: Any, define_destination: Any) -> Any:
    """The pipeline with a per-record step: each slice is transformed as it is sent."""
    _register(monkeypatch, sent)
    pipe = pipeline_registry.get(PIPE)
    pipe.define_transformations = lambda records, params: [_seen()]
    pipe.define_destination = define_destination
    return pipe


@pytest.mark.parametrize("urgent, per_slice", [(0, True), (7, False), (11, False)])
async def test_a_slice_its_hook_would_drop_is_asked_about_with_the_whole_job(
    db, db_file, monkeypatch, urgent: int, per_slice: bool
) -> None:
    """The job ended ``completed`` with its later slices never sent."""
    from reflowfy.core.exceptions import SkipJob

    sent, asked = _Sent(), []

    def define_destination(records: Any, params: Any) -> Any:
        asked.append(_ids(records))
        if urgent not in _ids(records):
            raise SkipJob("nothing urgent")
        return sent

    _sliced(monkeypatch, sent, define_destination)
    job = await _until_done(db, db_file, _payload())
    assert (job.state, job.stats["records_output"]) == ("completed", 12), job.stats
    assert _ids(sent.sent) == list(range(12)) and all(r["seen"] for r in sent.sent)
    assert job.stats.get("skip_reason") is None
    assert list(range(12)) in asked  # what the job sent at once would have asked
    assert bool(job.stats.get("transformed_per_slice")) is per_slice


async def test_a_job_transformed_per_slice_is_dropped_when_all_of_it_would_be(
    db, db_file, monkeypatch
) -> None:
    from reflowfy.core.exceptions import SkipJob

    sent, closed = _Sent(), {"on": False}

    def define_destination(records: Any, params: Any) -> Any:
        if closed["on"]:
            raise SkipJob("closed for today")
        return sent

    _sliced(monkeypatch, sent, define_destination)
    assert await _run(db_file, _payload()) is True
    closed["on"] = True
    job = await _until_done(db, db_file, _payload())
    assert (job.state, job.stats["skip_reason"]) == ("completed", "closed for today")
    assert _ids(sent.sent) == [0, 1, 2, 3, 4]


async def test_a_job_whose_first_slice_failed_is_dropped_once_its_limit_is_lifted(
    db, db_file, monkeypatch
) -> None:
    """Its next delivery holds all of the job, so the hook's answer is the job's."""
    from reflowfy.core.exceptions import SkipJob
    from reflowfy.reflow_manager.rate_limiter import RateLimiter
    from reflowfy.store.token_bucket import record_bucket_key

    sent, closed = _Sent(fail_after=0, error=RuntimeError("down")), {"on": False}

    def define_destination(records: Any, params: Any) -> Any:
        if closed["on"]:
            raise SkipJob("closed for today")
        return sent

    _sliced(monkeypatch, sent, define_destination)
    assert await _run(db_file, _payload()) is False
    job = _job(db)
    assert job.state == "failed"
    job.state = "pending"  # /retry-failed
    RateLimiter(db).set_bucket_rate(record_bucket_key(PIPE, "e"), 0)
    db.commit()
    closed["on"] = True
    assert await _run(db_file, _payload()) is True
    job = _job(db)
    assert (job.state, job.stats["skip_reason"]) == ("completed", "closed for today")
    assert sent.sent == []


def test_places_are_found_by_order_not_by_identity_alone() -> None:
    from reflowfy.execution.job_runner import places_of

    a, b = {"id": 1}, {"id": 2}
    assert places_of([a, b, a], [a, a, b, b, a]) == [0, 2, 4]
    assert places_of([b], [a, a, b]) == [2]


async def test_a_slice_asked_about_with_the_whole_job_starts_no_run_per_slice(
    db, db_file, monkeypatch
) -> None:
    from reflowfy.core.exceptions import SkipJob

    sent = _Sent()

    def define_destination(records: Any, params: Any) -> Any:
        if 0 not in _ids(records):
            raise SkipJob("nothing urgent")
        start_pipeline(_PushChild.name, records=records)
        return sent

    _sliced(monkeypatch, sent, define_destination)
    assert await _run(db_file, _payload()) is True
    assert await _run(db_file, _payload()) is False
    assert "transform_per_slice = False" in _job(db).error_message
    assert _ids(sent.sent) == [0, 1, 2, 3, 4]


@pytest.mark.parametrize("per_slice", [False, True])
async def test_records_a_router_skips_are_counted_once_when_the_whole_job_is_asked(
    db, db_file, monkeypatch, per_slice: bool
) -> None:
    """Asked about the whole job for each slice, it routed (and skipped) all of it each time."""
    from reflowfy import SkipRecord
    from reflowfy.core.exceptions import SkipJob

    sent, routed = _Sent(), []

    @record_destination(per_record=True, name="record_rate_parking_skipping_router")
    def router(record: Any, params: Any) -> Any:
        routed.append(record["id"])
        if record["id"] == 11:
            raise SkipRecord("no address")
        return sent

    def define_destination(records: Any, params: Any) -> Any:
        if 0 not in _ids(records):
            raise SkipJob("nothing urgent")
        return router

    _sliced(monkeypatch, sent, define_destination)
    if not per_slice:
        monkeypatch.setattr(
            pipeline_registry.get(PIPE), "transform_per_slice", False, raising=False
        )
    job = await _until_done(db, db_file, _payload())
    assert (job.state, job.stats["records_output"]) == ("completed", 11), job.stats
    assert (job.stats["records_skipped"], job.stats["record_skip_reasons"]) == (
        1,
        {"no address": 1},
    )
    assert sorted(set(routed)) == list(range(12)) and routed.count(11) == 1


async def test_a_slice_with_duplicates_is_sent_though_its_hook_would_drop_the_rest(
    db, db_file, monkeypatch, caplog
) -> None:
    """Four of the first five were sent by another job; the hook dropped the job for the one
    left, and the seven after it were never sent."""
    from reflowfy.core.exceptions import SkipJob

    sent = _Sent()

    def define_destination(records: Any, params: Any) -> Any:
        if len(records) == 1:
            raise SkipJob("too few")
        return sent

    _sliced(monkeypatch, sent, define_destination)
    db.add(Job(job_id="other", execution_id="e", job_payload={}, state="pending"))
    db.commit()
    other = _payload(dedup_check=True)
    other["source"]["config"]["records"] = [{"id": i} for i in range(4)]
    assert await _run(db_file, other, job_id="other") is True
    with caplog.at_level(logging.INFO, logger="reflowfy"):
        job = await _until_done(db, db_file, _payload(dedup_check=True))
    assert (job.state, job.stats["records_output"]) == ("completed", 8), job.stats
    assert sorted(_ids(sent.sent)) == list(range(12))
    assert "slice_drop_ignored" in [getattr(r, "event", "") for r in caplog.records]


async def test_a_hook_that_drops_the_whole_job_later_fails_it(db, db_file, monkeypatch) -> None:
    """Completed, the records it had not sent looked sent."""
    from reflowfy.core.exceptions import SkipJob

    sent, closed = _Sent(), {"on": False}

    def define_destination(records: Any, params: Any) -> Any:
        if closed["on"]:
            raise SkipJob("closed for today")
        return sent

    _register(monkeypatch, sent)
    pipe = pipeline_registry.get(PIPE)
    pipe.define_destination, pipe.transform_per_slice = define_destination, False
    assert await _run(db_file, _payload()) is True
    closed["on"] = True
    job = await _until_done(db, db_file, _payload())
    assert (job.state, job.stats["error_type"]) == ("failed", "HookResultError")
    assert "SkipJob: closed for today" in job.error_message
    assert "of its 12 records are not sent" in job.error_message
    assert _ids(sent.sent) == [0, 1, 2, 3, 4]


async def test_a_plan_deleted_under_a_resumed_job_fails_it(db, db_file, monkeypatch) -> None:
    from reflowfy.core.exceptions import SkipJob

    def define_destination(records: Any, params: Any) -> Any:
        db.query(Job).delete()
        db.commit()
        raise SkipJob("no")

    executor = WorkerExecutor(database_url=f"sqlite+aiosqlite:///{db_file}")
    plan = ParkPlan(records=[{"id": 1}, {"id": 2}], runtime_params={}, starts=[])
    stats = SimpleNamespace(parked_sent=1, record_rate_parks=0, start_depth=0)
    pipe = SimpleNamespace(name=PIPE, define_destination=define_destination)
    try:
        with pytest.raises(ValueError, match="saved records are gone"):
            await executor._resume("j", plan, cast(Any, stats), pipe, 5)
    finally:
        await executor.close()


async def test_a_hook_that_drops_what_dedup_left_gives_the_claims_back(
    db, db_file, monkeypatch
) -> None:
    """The job failed with the hook's own words."""
    from reflowfy.core.exceptions import SkipJob

    db.add(Job(job_id="other", execution_id="e", job_payload={}, batch_number=1, state="pending"))
    db.commit()
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", "0")
    destination = _Sent()

    def define_destination(records: Any, params: Any) -> Any:
        if len(records) < 3:
            raise SkipJob("too few", extra={"left": len(records)})
        return destination

    _register(monkeypatch, destination)
    pipeline_registry.get(PIPE).define_destination = define_destination
    assert await _run(db_file, _payload(records=10, dedup_check=True), job_id="other") is True
    destination.sent.clear()
    assert await _run(db_file, _payload(records=12, dedup_check=True)) is True
    job = _job(db)
    assert (job.state, job.stats["skip_reason"]) == ("completed", "too few")
    assert destination.sent == []
    assert db.query(ProcessedRecord).count() == 10  # 10 and 11 are any job's to send


async def test_a_slice_sent_by_a_failed_run_keeps_the_jobs_child_run(
    db, db_file, monkeypatch
) -> None:
    """The first slice arrived, then its delivery failed; another job sent the rest."""
    from reflowfy.core.delivery import report_sent

    class Reports(_Sent):
        broken = True

        async def _send_retrying(self, records: Any, metadata: Any) -> None:
            await super()._send_retrying(records, metadata)
            await report_sent(self, records, metadata)
            if self.broken:
                raise ValueError("after it was sent")

    db.add(Job(job_id="other", execution_id="e", job_payload={}, batch_number=1, state="pending"))
    db.commit()
    destination = Reports()
    _register(monkeypatch, destination)
    pipe = pipeline_registry.get(PIPE)

    def define_destination(records: Any, params: Any) -> Any:
        start_pipeline(_PushChild.name, records=[r["id"] for r in records])
        return destination

    pipe.define_destination = define_destination
    assert await _run(db_file, _payload(dedup_check=True)) is False
    assert _job(db).stats["records_output"] == 0  # it is not known what arrived
    destination.broken = False
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", "0")
    rest = _payload(dedup_check=True)
    rest["source"]["config"]["records"] = [{"id": i} for i in range(5, 12)]
    assert await _run(db_file, rest, job_id="other") is True
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", "0.05")
    assert JobManager(db).requeue_failed("e")
    db.commit()
    job = await _until_done(db, db_file, _payload(dedup_check=True))
    assert job.state == "completed"
    assert db.query(PipelineStart).filter(PipelineStart.parent_job_id == "j").count() == 1


async def test_a_first_slice_that_failed_is_not_output(db, db_file, monkeypatch) -> None:
    destination = _Sent(fail_after=0, error=PermanentDestinationError("x", "down"))
    _register(monkeypatch, destination)
    pipeline_registry.get(PIPE).transform_per_slice = False
    assert await _run(db_file, _payload()) is False
    destination.fail_after = None
    assert JobManager(db).requeue_failed("e")
    db.commit()
    job = await _until_done(db, db_file, _payload())
    assert (job.state, job.stats["records_output"]) == ("completed", 12)


@pytest.mark.parametrize("new_owner", [True, False])
async def test_a_delivery_that_lost_the_job_leaves_the_claims_to_the_new_owner(
    db, db_file, monkeypatch, new_owner: bool
) -> None:
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", "0")

    class Late(_Sent):
        async def send(self, records: Any, metadata: Any = None) -> None:
            if new_owner:
                db.query(Job).update({"claimed_by": "another delivery"})
                db.commit()
            raise PermanentDestinationError("x", "down")

    _register(monkeypatch, Late())
    await _run(db_file, _payload(dedup_check=True))
    db.expire_all()
    assert db.query(ProcessedRecord).count() == (12 if new_owner else 0)


async def test_postgres_away_at_the_dedup_claim_is_waited_out(db, db_file, monkeypatch) -> None:
    from reflowfy.worker import record_claims

    monkeypatch.setattr("reflowfy.worker.job_store.random.uniform", lambda *_: 0)
    real, failures = record_claims.claim_record_hashes, []

    async def flaky(*args: Any) -> Any:
        if len(failures) < 2:
            failures.append(1)
            raise ConnectionResetError("away")
        return await real(*args)

    monkeypatch.setattr(record_claims, "claim_record_hashes", flaky)
    destination = _Sent()
    _register(monkeypatch, destination)
    monkeypatch.setenv("RECORD_RATE_PARK_SECONDS", "0")
    assert await _run(db_file, _payload(dedup_check=True)) is True
    assert _ids(destination.sent) == list(range(12)) and len(failures) == 2
