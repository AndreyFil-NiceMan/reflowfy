"""Budget fencing across dispatch, claim, retries and rate revisions."""

import asyncio
from datetime import datetime, timedelta
from types import SimpleNamespace

import httpx
import pytest
from fastapi import FastAPI, HTTPException
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from reflowfy.execution.record_rate import JobPacer
from reflowfy.reflow_manager import rate_scheduler as service
from reflowfy.reflow_manager.rate_limiter import RateLimiter, change_rate_limits
from reflowfy.reflow_manager.rate_scheduler import RateScheduler, RequestBudget
from reflowfy.store import rate_budget
from reflowfy.store.models import Base, Execution, Job, RateLimitState
from reflowfy.store.rate_budget import reserve, redeem, version
from reflowfy.store.token_bucket import Grant, record_bucket_key
from reflowfy.worker.executor import WorkerExecutor
from reflowfy.worker.job_stats import JobStats
from reflowfy.worker.rate_budget import BudgetClient, JobBudget

pytestmark = pytest.mark.real_claim


@pytest.fixture
def sessions(tmp_path, monkeypatch):
    monkeypatch.setenv("REFLOWFY_RATE_SCHEDULER_URL", "http://manager")
    engine = create_engine(f"sqlite:///{tmp_path}/jobs.db")
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine)
    with factory() as db:
        db.add(
            Execution(execution_id="e", pipeline_name="p", state="running", record_rate_limit=600)
        )
        for key in ("a", "b", "c"):
            db.add(Job(job_id=key, execution_id="e", job_payload={}, state="pending"))
        RateLimiter(db).set_bucket_rate(record_bucket_key("p", "e"), 600)
        db.query(RateLimitState).update({"tokens": 10})
        db.commit()
    yield factory
    engine.dispose()


def request_for(claim="owner", job="a", want=10):
    return RequestBudget(execution_id="e", job_id=job, claim=claim, want=want)


def running(db, key="a"):
    job = db.get(Job, key)
    job.state = "running"
    job.claimed_by = "owner"
    db.commit()


def test_dispatch_shares_a_durable_balance_and_protects_existing_owners(sessions):
    with sessions() as db:
        running(db, "c")
        markers = RateScheduler.allocate(db, "e", ["a", "b", "c"], 10)
        assert set(markers) == {"a", "b"}
    with sessions() as db:
        assert db.query(RateLimitState).one().tokens == 0
        assert db.get(Job, "c").claimed_by == "owner"
        for key, marker in markers.items():
            assert redeem(marker, db.get(Job, key).claimed_by, 0) == 5
            assert len(marker) <= 64
        db.get(Execution, "e").state = "paused"
        db.commit()
        assert RateScheduler.allocate(db, "e", ["a"], 3) == {}


def test_only_the_current_unexpired_marker_can_be_spent():
    epoch = version(datetime(2026, 1, 1))
    marker = reserve(3, epoch)
    assert redeem(marker, marker, epoch) == 3
    assert not redeem(marker, marker, epoch + 1)
    assert not redeem(marker, reserve(3, epoch), epoch)
    expired = reserve(3, epoch, ttl=-1)
    assert not redeem(expired, expired, epoch)


async def test_claim_consumes_reservation_even_if_the_message_is_replayed(sessions, monkeypatch):
    # The reservation lives for a second, and the claim opens a database first: on a busy
    # machine that took longer.
    monkeypatch.setattr(rate_budget, "time", SimpleNamespace(time=lambda: 1_767_225_600.0))
    with sessions() as db:
        db_url = str(db.bind.url).replace("sqlite:", "sqlite+aiosqlite:")
        marker = RateScheduler.allocate(db, "e", ["a"], 3)["a"]
    executor = WorkerExecutor(database_url=db_url)
    try:
        stats = JobStats()
        budget = stats.budget = JobBudget("e", "a", marker)
        assert await executor._claim_job("a", stats) is None
        assert budget.rate == 600
        pacer = await executor._pacer_for(stats, "p", "e", {}, lambda: 3)
        await asyncio.wait_for(pacer.acquire(3), 2)
        assert budget.preallocated == 3 and budget.refills == 0
        assert budget.reservation is None
        with sessions() as db:
            assert db.get(Job, "a").claimed_by == stats.claim_token
            db.get(Job, "a").state = "pending"
            db.commit()
        again = JobStats()
        again.budget = JobBudget("e", "a")
        assert await executor._claim_job("a", again) is None
        assert redeem(marker, again.budget.saved_reservation, again.budget.revision) == 0
        assert RateScheduler(sessions)._take(request_for(stats.claim_token)) is None
        with pytest.raises(RuntimeError):
            await executor._claim_job("missing", again)
    finally:
        await executor.close()


async def test_a_job_has_a_budget_only_with_a_scheduler(monkeypatch):
    payload = {"execution_id": "e", "job_id": "a", "pipeline_name": "p", "record_budget": "b:1"}
    seen = []

    async def claim(self, job_id, stats):
        seen.append(stats.budget)
        return "completed"

    monkeypatch.setattr(WorkerExecutor, "_claim_job", claim)
    for url in ("http://manager", " "):
        monkeypatch.setenv("REFLOWFY_RATE_SCHEDULER_URL", url)
        executor = WorkerExecutor(database_url="postgresql://x/y")
        await executor.execute_job(payload)
        await executor.close()
    budget, none = seen
    assert (budget.execution_id, budget.job_id, budget.reservation) == ("e", "a", "b:1")
    assert none is None


async def test_expired_dispatch_reservation_falls_back_to_a_claim_fenced_refill(
    sessions, monkeypatch
):
    # Simulate a Kafka delivery arriving after its reservation TTL without sleeping.
    monkeypatch.setattr(
        service, "reserve", lambda count, revision, ttl: reserve(count, revision, ttl=-1)
    )
    with sessions() as db:
        db_url = str(db.bind.url).replace("sqlite:", "sqlite+aiosqlite:")
        marker = RateScheduler.allocate(db, "e", ["a"], 3)["a"]
        assert db.query(RateLimitState).one().tokens == 7
    monkeypatch.setattr(service, "scheduler", RateScheduler(sessions))
    app = FastAPI()
    app.include_router(service.router)
    executor = WorkerExecutor(database_url=db_url)
    try:
        stats = JobStats()
        budget = stats.budget = JobBudget("e", "a", marker)
        assert await executor._claim_job("a", stats) is None
        assert redeem(marker, budget.saved_reservation, budget.revision) == 0
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://manager"
        ) as client:
            take = BudgetClient(client, budget, stats.claim_token)
            grant = await take("k", 3)
            assert grant is not None and grant.count == 3
            assert budget.preallocated == 0 and budget.refills == 1
            assert budget.reservation is None
            # Once ownership changes, the worker cannot request any more budget.
            with sessions() as db:
                db.get(Job, "a").claimed_by = "replacement"
                db.commit()
            assert await take("k", 1) is None
    finally:
        await executor.close()


async def test_http_refill_validates_claim_and_follows_lifts_and_cancellation(
    sessions, monkeypatch
):
    with sessions() as db:
        running(db)
    monkeypatch.setattr(service, "scheduler", RateScheduler(sessions))
    app = FastAPI()
    app.include_router(service.router)
    budget = JobBudget("e", "a")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://manager"
    ) as client:
        assert await BudgetClient(client, budget, "wrong")("k", 10) is None
        take = BudgetClient(client, budget, "owner")
        grant = await take("k", 10)
        assert grant.count == 3 and grant.rate == 10
        with sessions() as db:
            change_rate_limits(db, "e", {"record_rate_limit": 0})
        lifted = await take("k", 10)
        assert lifted.count == 10 and lifted.rate == 0 and lifted.revision > grant.revision
        with sessions() as db:
            db.get(Execution, "e").state = "cancelled"
            db.commit()
        assert await take("k", 10) is None
        assert budget.refills == 2


async def test_fifo_refills_release_connections_and_check_ownership_again(sessions, monkeypatch):
    scheduler = RateScheduler(sessions)
    with sessions() as db:
        running(db)
        db.query(RateLimitState).update({"tokens": 0, "last_update": datetime(2099, 1, 1)})
        db.commit()
    real_take, granted = scheduler._take, []

    def take_then_lose_the_job(request):
        """The bucket is empty, and another worker takes the job before the second ask."""
        budget = real_take(request)
        granted.append(budget and budget.count)
        with sessions() as db:
            db.get(Job, "a").claimed_by = "different"
            db.commit()
        return budget

    monkeypatch.setattr(scheduler, "_take", take_then_lose_the_job)
    # When the next token is due is another test's: a slow machine was past it by then.
    monkeypatch.setattr(service.Budget, "delay", lambda budget, want, depth: 0.01)
    with pytest.raises(HTTPException) as exc:
        await scheduler.refill(request_for(want=1))
    assert exc.value.status_code == 409 and granted == [0, None]


async def test_partial_payment_from_an_old_revision_is_discarded():
    grants = [Grant(1, 10, revision=1), Grant(1, 10, revision=2), Grant(1, 10, revision=2)]

    async def take(key, want):
        return grants.pop(0)

    pacer = JobPacer("k", 600, take, 2, sleep=lambda _: asyncio.sleep(0))
    await pacer.acquire(2)
    assert not grants and pacer.tokens == 2


async def test_scheduler_credential_is_scoped_and_auth_errors_are_permanent(sessions, monkeypatch):
    from reflowfy.core.api_auth import BUDGET_PATH, install_api_auth
    from reflowfy.core.exceptions import PipelineError

    with sessions() as db:
        running(db)
    monkeypatch.setenv("REFLOWFY_API_TOKEN", "general")
    monkeypatch.setenv("REFLOWFY_RATE_SCHEDULER_TOKEN", "worker")
    monkeypatch.setattr(service, "scheduler", RateScheduler(sessions))
    app = FastAPI()
    install_api_auth(app, service="reflow-manager")
    app.include_router(service.router)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://manager"
    ) as client:
        assert (await client.post(BUDGET_PATH, json={})).status_code == 401
        assert (
            await client.get("/executions", headers={"Authorization": "Bearer worker"})
        ).status_code == 401
        take = BudgetClient(client, JobBudget("e", "a"), "owner")
        assert (await take("k", 1)).count == 1
        monkeypatch.setattr("reflowfy.worker.rate_budget.scheduler_token", lambda: "wrong")
        with pytest.raises(PipelineError, match="401"):
            await asyncio.wait_for(JobPacer("k", 600, take, 1).acquire(1), 2)


async def test_temporary_outage_retries_without_granting_a_free_send(sessions):
    calls = []

    async def handler(request):
        calls.append(request)
        if len(calls) == 1:
            return httpx.Response(503)
        return httpx.Response(200, json={"count": 1, "rate": 1, "remaining": 0, "revision": 1})

    waits = []

    async def wait(seconds):
        waits.append(seconds)

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url="http://manager"
    ) as client:
        pacer = JobPacer("k", 60, BudgetClient(client, JobBudget("e", "a"), None), 1, sleep=wait)
        await pacer.acquire(1)
        assert waits == [1] and len(calls) == 2 and pacer.tokens == 1


async def test_fifo_time_is_not_spent_from_the_lifetime_of_a_new_grant(monkeypatch):
    loop = asyncio.get_running_loop()
    before = loop.time
    elapsed = 0
    monkeypatch.setattr(loop, "time", lambda: before() + elapsed)
    calls = []

    async def take(key, want):
        nonlocal elapsed
        calls.append(want)
        elapsed += 3
        return Grant(2, 10, revision=1, observed_at=before())

    pacer = JobPacer("k", 600, take, 2)
    await pacer.acquire(1)
    await pacer.acquire(1)
    assert calls == [2]
    assert pacer.wait_seconds == pytest.approx(3, abs=0.1)


async def test_a_scheduled_batch_requeues_immediately_after_partial_grants():
    async def no_worker_sleep(seconds):
        pytest.fail(f"Worker added a second delay of {seconds}")

    async def take(key, want):
        return Grant(min(25, want), 100, revision=0)

    pacer = JobPacer("k", 6000, take, 100, sleep=no_worker_sleep)
    await pacer.acquire(100)
    assert pacer.tokens == 100


def test_hints_limit_queue_delay_and_never_request_more_than_needed(monkeypatch):
    budget = service.Budget(count=1, rate=100, remaining=0, revision=0)
    monkeypatch.setattr(service.time, "monotonic", lambda: budget._observed)
    assert budget.delay(100, 2) == pytest.approx(0.25)
    assert budget.delay(100, 6) == pytest.approx(0.10)
    assert budget.delay(1, 6) == pytest.approx(0.01)
    budget.remaining = 12
    assert budget.delay(100, 6) == 0
    budget.rate = 0
    assert budget.delay(1, 1) == 0


async def test_cached_refill_time_never_authorizes_a_replaced_claim(sessions):
    with sessions() as db:
        running(db)
    scheduler = RateScheduler(sessions)
    hint = service.Budget(count=1, rate=100, remaining=0, revision=1)
    scheduler.hints.update({str(i): hint for i in range(1024)})
    await scheduler.refill(request_for())
    assert len(scheduler.hints) == 1024 and "0" not in scheduler.hints
    scheduler.hints["e"] = hint
    with sessions() as db:
        db.get(Job, "a").claimed_by = "replacement"
        db.commit()
    with pytest.raises(HTTPException) as exc:
        await scheduler.refill(request_for())
    assert exc.value.status_code == 409 and "e" not in scheduler.hints


async def test_cancelled_fifo_waiter_releases_its_place():
    queue = service._RefillQueue()
    seen = []

    async def enter():
        async with queue.turn() as depth:
            seen.append(depth)

    async with queue.turn() as first:
        assert first == 1
        aborted = asyncio.create_task(enter())
        other = asyncio.create_task(enter())
        await asyncio.sleep(0)
        assert queue.depth == 3
        aborted.cancel()
        with pytest.raises(asyncio.CancelledError):
            await aborted
        assert queue.depth == 2
    await other
    assert seen == [1] and queue.depth == 0


def test_an_empty_bucket_recovers_from_a_clock_set_back(sessions, monkeypatch) -> None:
    now = datetime(2026, 1, 1, 12)
    monkeypatch.setattr(service, "bucket_now", lambda db: now)
    with sessions() as db:
        running(db)
        db.query(RateLimitState).update({"tokens": 0, "last_update": now + timedelta(minutes=10)})
        db.commit()
    scheduler = RateScheduler(sessions)

    first = scheduler._take(request_for())
    now += timedelta(seconds=1)
    second = scheduler._take(request_for())

    assert first is not None and first.count == 0
    assert second is not None and second.count > 0


def test_a_refusal_with_the_clock_running_on_saves_nothing(sessions, monkeypatch) -> None:
    now = datetime(2026, 1, 1, 12)
    monkeypatch.setattr(service, "bucket_now", lambda db: now + timedelta(milliseconds=10))
    with sessions() as db:
        running(db)
        db.query(RateLimitState).update({"tokens": 0, "last_update": now})
        db.commit()

    refused = RateScheduler(sessions)._take(request_for())

    assert refused is not None and refused.count == 0
    with sessions() as db:
        assert db.query(RateLimitState).one().last_update == now


async def test_a_job_with_a_budget_follows_its_rate_and_asks_no_database(monkeypatch):
    executor = WorkerExecutor(database_url="postgresql://nowhere/x")

    async def lookup(key):
        raise AssertionError("the budget has the rate")

    monkeypatch.setattr(executor, "_record_rates", lookup)
    stats = JobStats()
    stats.budget = JobBudget("e", "a")
    try:
        stats.budget.rate = 90.0
        assert await executor._record_rate_now("k", {"record_rate_limit": 5}, stats=stats) == 90.0
        stats.budget.rate = 0  # lifted
        assert await executor._record_rate_now("k", {"record_rate_limit": 5}, stats=stats) is None
    finally:
        await executor.close()
