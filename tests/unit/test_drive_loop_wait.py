"""How long the dispatch loop waits between passes while the workers run its jobs.

A simulated worker pool on a simulated clock: only a sleep the loop asks for, or a query
given a cost, moves the time. Nothing here waits for real.
"""

import asyncio
from collections import Counter
from types import SimpleNamespace
from typing import Any, Dict, List, Optional

import pytest

import reflowfy.reflow_manager.drive_loop as loop_mod
from reflowfy.reflow_manager.drive_loop import DriveLoop, LoopState
from reflowfy.store.states import ExecutionState, JobState


class _Pool:
    """The clock, the job rows and the workers, who finish ``rate`` jobs a second while they
    have any: a second without one is lost."""

    def __init__(
        self,
        jobs: int,
        rate: float,
        count_cost: float = 0.0,
        record_rate: Optional[float] = None,
        due: bool = True,
        heartbeat_cost: float = 0.0,
    ) -> None:
        self.now = 1000.0
        self.pending, self.in_flight, self.finished = jobs, 0, 0
        self.rate, self.count_cost = rate, count_cost
        self.record_rate, self.due = record_rate, due
        self.heartbeat_cost = heartbeat_cost
        self.work = 0.0  # done on a job that has not finished
        self.waits: List[float] = []
        self.drained = 0  # sleeps that ended with idle workers and jobs still to send
        self.ended_at: Optional[float] = None

    @property
    def elapsed(self) -> float:
        return self.now - 1000.0

    async def sleep(self, seconds: float) -> None:
        self.waits.append(seconds)
        self.now += seconds
        self.work = min(self.work + self.rate * seconds, float(self.in_flight))
        done = int(self.work + 1e-6)
        self.work -= done
        self.in_flight -= done
        self.finished += done
        self.drained += bool(self.pending and not self.in_flight)

    def counts(self, _execution_id: str) -> Dict[str, int]:
        self.now += self.count_cost
        return Counter(
            {
                JobState.PENDING: self.pending,
                JobState.RUNNING: self.in_flight,
                JobState.COMPLETED: self.finished,
            }
        )

    def loop(self, monkeypatch: pytest.MonkeyPatch) -> DriveLoop:
        clock = SimpleNamespace(time=lambda: self.now, monotonic=lambda: self.now)
        monkeypatch.setattr(loop_mod, "time", clock)
        monkeypatch.setattr(loop_mod.asyncio, "sleep", self.sleep)
        controls = SimpleNamespace(
            state=ExecutionState.RUNNING,
            record_rate=self.record_rate,
            dispatch_rate=lambda planned: planned,
        )

        def heartbeat(*_a: Any, **_k: Any) -> Any:
            self.now += self.heartbeat_cost
            return controls

        jobs = SimpleNamespace(
            db=SimpleNamespace(commit=lambda: None),
            get_job_counts=self.counts,
            get_pending_jobs=lambda _id, limit: [SimpleNamespace(parked_sent=None)]
            * min(limit, self.pending * self.due),
            record_rate_totals=lambda _id: None,
            count_parked=lambda _id: 0,
        )
        loop = DriveLoop(
            SimpleNamespace(heartbeat_snapshot=heartbeat),
            jobs,
            SimpleNamespace(),
        )

        async def send(_id: str, _key: str, _rate: Any, _driver: str, batch: Any, _e: Any) -> int:
            self.pending -= len(batch)
            self.in_flight += len(batch)
            return len(batch)

        def end(_id: str, counts: Dict[str, int]) -> Any:
            self.ended_at = self.elapsed
            return self.finished, self.finished, 0

        monkeypatch.setattr(loop, "_send_jobs", send)
        monkeypatch.setattr(loop, "_sync_counts_from_db", lambda _id: None)
        monkeypatch.setattr(loop, "_finalize_execution_state", end)
        return loop

    def run(self, monkeypatch: pytest.MonkeyPatch, passes: int = 10_000) -> "_Pool":
        """Drive until the run ends, or for ``passes`` passes."""
        loop = self.loop(monkeypatch)
        state = LoopState(progress_at=self.now, warned_at=self.now, lease_checked_at=10**9)

        async def drive() -> None:
            for _ in range(passes):
                if await loop._drive_step("e", "p", None, "k", "me", state) is not None:
                    return

        asyncio.run(drive())
        return self


def test_a_short_run_ends_soon_after_its_last_job(monkeypatch):
    pool = _Pool(1, 10).run(monkeypatch)
    assert pool.ended_at is not None and pool.ended_at <= 0.2


@pytest.mark.parametrize("rate", [10, 100, 800])
def test_a_long_run_ends_soon_after_its_last_job(monkeypatch, rate):
    """Its last job is done 30.5 s after the start, between two looks every 2 s."""
    pool = _Pool(int(rate * 30.5), rate).run(monkeypatch)
    assert pool.ended_at is not None and pool.ended_at <= 31


def test_with_nothing_finishing_it_backs_off_to_the_usual_wait(monkeypatch):
    pool = _Pool(3, 0).run(monkeypatch, passes=9)
    assert pool.waits == pytest.approx([0.1, 0.2, 0.4, 0.8, 1.6, 2, 2, 2])


def test_the_last_jobs_just_sent_are_not_waited_for_at_the_pace_of_the_ones_before(monkeypatch):
    """One job in the last ten seconds, then the last job is sent: that says nothing about
    how long it lasts."""
    pool = _Pool(0, 0)
    state = LoopState(
        progress_at=pool.now, warned_at=pool.now, finished=1, waited_at=pool.now - 10
    )
    loop = pool.loop(monkeypatch)
    assert loop._drain_wait(state, pool.now, 1, 0) == pytest.approx(0.1)


def test_a_pool_that_empties_the_window_fast_always_has_jobs(monkeypatch):
    """1500 jobs/s against a window of 1000: refilled every 2 s, it stood empty."""
    pool = _Pool(30_000, 1500).run(monkeypatch)
    assert pool.drained == 0
    assert pool.ended_at is not None and pool.ended_at <= 21


@pytest.mark.parametrize("slow", ["count_cost", "heartbeat_cost"])
def test_a_slow_pass_is_not_repeated_before_ten_times_what_it_took(monkeypatch, slow):
    """One of its queries takes 50 ms (a big plan, or a busy PostgreSQL)."""
    pool = _Pool(30_000, 5000, **{slow: 0.05}).run(monkeypatch)
    assert min(pool.waits) == pytest.approx(0.5)


def test_a_steady_run_is_polled_no_more_often_than_before(monkeypatch):
    """100 jobs/s: a full window lasts ten seconds. Only the start and the last four
    seconds have shorter waits."""
    pool = _Pool(100_000, 100).run(monkeypatch)
    short = [wait for wait in pool.waits if wait < 2]
    assert pool.ended_at is not None and pool.ended_at >= 1000
    assert len(short) <= 15


def test_a_run_with_a_record_rate_or_nothing_in_flight_waits_as_before(monkeypatch):
    """A record rate has its own waits; a job waiting for its retry (and every wait of a
    local run) has nothing running whose end could be near."""
    limited = _Pool(3, 0, record_rate=600).run(monkeypatch, passes=4)
    assert limited.waits == [2, 2, 2]
    retry_later = _Pool(3, 0, due=False).run(monkeypatch, passes=3)
    assert retry_later.waits == [2, 2, 2]
