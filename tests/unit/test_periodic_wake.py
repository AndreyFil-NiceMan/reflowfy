"""``PeriodicTask.wake``: the next tick runs now, not after the interval."""

import threading
from typing import List

from reflowfy.reflow_manager.periodic import PeriodicTask


class _Ticks(PeriodicTask):
    label = "Ticks"

    def __init__(self) -> None:
        super().__init__()
        self.ticks: List[int] = []
        self.ticked = threading.Semaphore(0)

    @property
    def interval_seconds(self) -> float:
        return 3600.0

    def tick(self) -> None:
        self.ticks.append(len(self.ticks))
        self.ticked.release()


def test_wake_runs_the_next_tick_at_once() -> None:
    task = _Ticks()
    task.start()
    try:
        assert task.ticked.acquire(timeout=5)
        task.wake()
        assert task.ticked.acquire(timeout=5), "a wake did not cut the hour-long wait"
        assert task.ticks == [0, 1]
    finally:
        task.stop()
    assert not task.ticked.acquire(timeout=0.2)  # stopped: no tick after the wake
