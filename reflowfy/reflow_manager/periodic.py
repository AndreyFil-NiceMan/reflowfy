"""A background thread that runs one task every N seconds until stopped.

The DLQ scheduler, the cron scheduler and the retention sweeper each carried the
same ``start`` / ``stop`` / ``_run_loop`` body; this is that body once. The manager's
own tasks are kept here too: ``launch`` in order, ``running`` to find one, ``stop_all``.
"""

import logging
import threading
from typing import ClassVar, Dict, Optional, Type, TypeVar


class PeriodicTask:
    """Calls :meth:`tick` every :attr:`interval_seconds` on a daemon thread.

    A tick that raises is logged (``error_event``) and the loop goes on: a database
    restart must not end the schedule. :meth:`stop` interrupts the wait at once.
    Log lines go to the subclass's module logger, so they keep its name.
    """

    #: Name used in the start/stop/error log lines, e.g. "DLQ Scheduler".
    label: ClassVar[str] = "Periodic task"
    error_event: ClassVar[str] = "scheduler_error"

    def __init__(self) -> None:
        self._running = False
        self._thread: Optional[threading.Thread] = None
        # Set by stop() and wake(): ends the wait between ticks early.
        self._wake_event = threading.Event()
        self._log = logging.getLogger(type(self).__module__)

    @property
    def interval_seconds(self) -> float:
        raise NotImplementedError

    def tick(self) -> None:
        raise NotImplementedError

    def _log_started(self) -> None:
        self._log.info(
            "%s started (every %ss)",
            self.label,
            self.interval_seconds,
            extra={"event": "scheduler_start", "interval_s": self.interval_seconds},
        )

    def start(self) -> None:
        """Start the thread; a second call while it runs only warns."""
        if self._running:
            self._log.warning(
                "%s already running", self.label, extra={"event": "scheduler_already_running"}
            )
            return
        self._running = True
        self._wake_event.clear()
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()
        self._log_started()

    def stop(self) -> None:
        """Stop the thread, waiting up to 10 s for a tick in progress."""
        if not self._running:
            return
        self._log.info("Stopping %s", self.label, extra={"event": "scheduler_stopping"})
        self._running = False
        self._wake_event.set()
        if self._thread:
            self._thread.join(timeout=10)
            self._thread = None
        self._log.info("%s stopped", self.label, extra={"event": "scheduler_stopped"})

    def _run_loop(self) -> None:
        while self._running:
            try:
                self.tick()
            except Exception:
                self._log.error(
                    "%s error", self.label, exc_info=True, extra={"event": self.error_event}
                )
            self._wake_event.wait(timeout=self.interval_seconds)
            self._wake_event.clear()

    def wake(self) -> None:
        """Run the next tick now instead of after the interval (a tick in progress
        finishes first; several wakes before it starts are one)."""
        self._wake_event.set()


Task = TypeVar("Task", bound=PeriodicTask)

# The service's tasks, one of a kind, in the order they were started.
_running: Dict[Type[PeriodicTask], PeriodicTask] = {}


def launch(task: PeriodicTask) -> None:
    """Start one of the service's tasks; ``running`` finds it from then on."""
    task.start()
    _running[type(task)] = task


def running(kind: Type[Task]) -> Optional[Task]:
    """The service's task of this class, None when it did not start or has stopped."""
    task = _running.get(kind)
    return task if isinstance(task, kind) else None


def stop_all(but: Optional[Type[PeriodicTask]] = None) -> None:
    """Stop the service's tasks, the last started first, all but the one of class ``but``."""
    for kind in reversed(list(_running)):
        if kind is not but:
            _running[kind].stop()
            del _running[kind]
