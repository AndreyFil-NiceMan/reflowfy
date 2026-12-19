"""A manager that stops hands its runs over instead of letting the interpreter's exit
break them.

Its runs are daemon threads (start.on_thread_of_its_own). Left to the exit, a loop kept
going after concurrent.futures had shut down, and the next local job's fetch raised
"cannot schedule new futures after shutdown": a job of a healthy run recorded as failed.
stop_runs stops every loop as a pause does, lets the job in hand finish, and waits.
The loops' side is at the end of test_dispatch_recovery_fixes.py.
"""

import logging
import threading

import reflowfy.reflow_manager.drive_loop as loop_mod
import reflowfy.reflow_manager.start as start_mod


def test_a_stopping_manager_hands_its_runs_over_and_waits_for_them(caplog, monkeypatch):
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)
    caplog.set_level(logging.INFO)
    release = threading.Event()
    start_mod.on_thread_of_its_own("e1", lambda: release.wait(5))
    start_mod.on_thread_of_its_own("e2", lambda: loop_mod.STOPPING.wait(5))
    threading.Timer(0.1, release.set).start()

    assert start_mod.stop_runs(timeout=5) == 0

    assert loop_mod.STOPPING.is_set()
    assert not start_mod._runs  # each run thread leaves the registry when it ends
    # (conftest gives each test its own registry, so no earlier test's thread is here)
    assert "runs_handed_over" in [getattr(r, "event", None) for r in caplog.records]


def test_runs_still_going_after_the_wait_are_counted_and_logged(caplog, monkeypatch):
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)
    release = threading.Event()
    start_mod.on_thread_of_its_own("slow", lambda: release.wait(5))

    try:
        assert start_mod.stop_runs(timeout=0.05) == 1
    finally:
        release.set()

    warned = [r for r in caplog.records if getattr(r, "event", None) == "runs_still_going"]
    assert warned and warned[0].runs == 1 and warned[0].runs_left == 1
