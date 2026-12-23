"""Shared unit-test fixtures."""

import asyncio
import os
from typing import Any
from unittest.mock import AsyncMock

import pytest


def pytest_configure(config):
    # The reflowfy pytest plugin (mock_http, mock_source, ...) loads from its entry
    # point when reflowfy is installed. CI runs from the checkout without
    # installing it, so register the plugin here when it is not there yet.
    if not config.pluginmanager.has_plugin("reflowfy_pytest"):
        import reflowfy_pytest

        config.pluginmanager.register(reflowfy_pytest, "reflowfy_pytest")
    config.addinivalue_line(
        "markers", "real_claim: run WorkerExecutor._claim_job against a real database"
    )
    config.addinivalue_line("markers", "real_tools: look docker/kubectl/helm up on PATH")
    config.addinivalue_line(
        "markers", "real_presence: write the worker's presence row to a real database"
    )


@pytest.fixture(autouse=True)
def _no_worker_claim_db(request, monkeypatch):
    """Worker tests build WorkerExecutor on a fake postgresql://x/y URL. The job
    claim would try to connect (a ~15s DNS timeout, then fail open); stub it to
    "claimed" unless a test opts in with @pytest.mark.real_claim."""
    if request.node.get_closest_marker("real_claim"):
        return
    from reflowfy.worker.executor import WorkerExecutor

    monkeypatch.setattr(WorkerExecutor, "_claim_job", AsyncMock(return_value=None))


@pytest.fixture(autouse=True)
def _no_worker_presence_db(request, monkeypatch):
    """A KafkaJobConsumer beats its presence row (worker/presence.py) on its database;
    on the fake postgresql://x/y URL that is a DNS timeout per write. Stub the writes
    unless a test opts in with @pytest.mark.real_presence.

    The beat loop is stubbed too: it waits on an event that never fires. Consumer tests
    replace ``asyncio.sleep`` (shared by every task) with one that returns at once, and
    the real loop over stubbed writes then never gave the event loop back."""
    if request.node.get_closest_marker("real_presence"):
        return
    from reflowfy.worker.presence import WorkerPresence

    async def beat_until_cancelled(self: Any, partitions: Any) -> None:
        await asyncio.Event().wait()

    monkeypatch.setattr(WorkerPresence, "register", AsyncMock(return_value=None))
    monkeypatch.setattr(WorkerPresence, "beat", AsyncMock(return_value=None))
    monkeypatch.setattr(WorkerPresence, "run", beat_until_cancelled)


@pytest.fixture(autouse=True)
def _no_uv_lock(monkeypatch):
    """`reflowfy init` runs `uv lock`, which resolves against PyPI. Unit tests
    must not touch the network: report uv as missing unless a test stubs it."""
    from reflowfy.cli.commands import init_cmd

    monkeypatch.setattr(init_cmd, "_find_uv", lambda: None)


@pytest.fixture(autouse=True)
def _no_lifecycle_listener():
    """`_startup` installs the lifecycle hooks' terminal listener process-wide; a later
    test's terminal transition would then fire hooks in a thread on its database."""
    yield
    from reflowfy.reflow_manager import lifecycle

    lifecycle.uninstall()


@pytest.fixture(autouse=True)
def _manager_not_stopping(monkeypatch):
    """`_shutdown` (start.stop_runs) sets drive_loop.STOPPING process-wide, and the run
    threads it waits on are kept process-wide (start._runs). Each test gets its own: an
    earlier test's thread is not waited on, and a later test's loop is not stopped."""
    from reflowfy.reflow_manager import drive_loop, start

    monkeypatch.setattr(start, "_runs", set())
    drive_loop.STOPPING.clear()
    yield
    drive_loop.STOPPING.clear()


@pytest.fixture(autouse=True)
def _no_start_target_discovery(monkeypatch):
    """start_pipeline discovers the project when its target is missing. Under the unit
    suite the cwd is this repo, whose example pipelines must not be imported into the
    registry mid-test: count discovery as done unless a test resets it."""
    from reflowfy.core import pipeline_starts

    monkeypatch.setattr(pipeline_starts, "_discovery_ran", True)


@pytest.fixture(autouse=True)
def _cli_tools_on_path(request, monkeypatch):
    """In-process CLI tests mock subprocess; let require_tool find docker/kubectl/helm
    whether or not they are installed. ``@pytest.mark.real_tools`` opts out."""
    if request.node.get_closest_marker("real_tools"):
        return
    from reflowfy.cli import utils
    from reflowfy.cli.commands import deploy

    # Never ask the developer's own cluster; test_cli_deploy_unit.py puts the real one back.
    monkeypatch.setattr(deploy, "ask_cluster", lambda args: ("", ""))
    real = utils._which
    monkeypatch.setattr(
        utils, "_which", lambda name: f"/usr/bin/{name}" if name in utils.TOOL_HINTS else real(name)
    )


# In-process CLI tests (tests/unit/test_cli_*.py; moved here from tests/e2e, where they
# needed no services).


@pytest.fixture(autouse=True)
def plain_cli_output(request, monkeypatch):
    """Render CLI output without ANSI codes, so substring assertions hold.

    The CLI tests assert on `result.stdout` from Typer's CliRunner. Rich forces
    colour whenever FORCE_COLOR is set in the environment — some terminals and
    CI runners set it — and its highlighter colours numbers and quoted strings,
    so an assertion for "3 batches" meets "3\x1b[0m\x1b[1;32m batches" and an
    assertion for "minReplicaCount=2" meets "minReplicaCount=\x1b[1;36m2\x1b[0m".
    Whether these tests pass then depends on who is running them.

    reflowfy.cli.utils builds its Console at import time, and Rich resolves the
    colour system once in the constructor — so clearing the environment only
    affects Consoles built later (commands that make their own). The already-built
    one needs its cached colour system cleared: with no colour system, Rich's
    Style.render returns the text untouched, which is exactly plain output.
    """
    if not request.node.fspath.basename.startswith("test_cli_"):
        return
    from reflowfy.cli.utils import console

    monkeypatch.delenv("FORCE_COLOR", raising=False)
    monkeypatch.setenv("NO_COLOR", "1")
    monkeypatch.setattr(console, "_force_terminal", False, raising=False)
    monkeypatch.setattr(console, "_color_system", None, raising=False)


@pytest.fixture
def uv_project(temp_workspace):
    """Make the temporary workspace look like a `reflowfy init` project to the uv guard.

    `reflowfy build` and `reflowfy run --build` refuse to start without
    pyproject.toml and uv.lock (`cli.utils.check_uv_project`), because the service
    images run `uv sync --locked`. These tests mock Docker, so the files only have
    to exist. The guard itself is covered in tests/unit/test_cli_build_run_new.py.

    `temp_workspace` is defined per module (each CLI test file has its own).
    """
    with open(os.path.join(temp_workspace, "pyproject.toml"), "w") as f:
        f.write('[project]\nname = "e2e-cli-test"\nversion = "0.1.0"\n')
    with open(os.path.join(temp_workspace, "uv.lock"), "w") as f:
        f.write("version = 1\n")
    return temp_workspace


@pytest.fixture(autouse=True)
def _cli_leaves_no_trace(request):
    """An in-process CLI run changes process-wide state a later test would see: the
    ``reflowfy`` logger (setup_logging; a handler that does not propagate hides records
    from caplog), os.environ (LOG_JSON/LOG_LEVEL), sys.path and the pipeline registry.
    Restore them after every test_cli_* test; the loggers after every test (other
    tests run the CLI or setup_logging too)."""
    import logging
    import sys

    from reflowfy.core import pipeline_discovery
    from reflowfy.core.registry import pipeline_registry

    loggers = [logging.getLogger(), logging.getLogger("reflowfy")]
    saved_loggers = [(lg, list(lg.handlers), lg.level, lg.propagate) for lg in loggers]
    if not request.node.fspath.basename.startswith("test_cli_"):
        try:
            yield
        finally:
            for lg, handlers, level, propagate in saved_loggers:
                lg.handlers[:] = handlers
                lg.setLevel(level)
                lg.propagate = propagate
        return
    saved_env = dict(os.environ)
    saved_path = list(sys.path)
    saved_pipelines = dict(pipeline_registry._pipelines)
    saved_failures = dict(pipeline_registry._failures)
    # `reflowfy test` and `validate` fail on these (check_project): start each CLI test
    # without what earlier tests left (a name two test modules both used, a file
    # discovery could not import), and put it back after.
    saved_conflicts = dict(pipeline_registry._conflicts)
    saved_load_failures = dict(pipeline_discovery._load_failures)
    pipeline_registry._conflicts.clear()
    pipeline_discovery._load_failures.clear()
    try:
        yield
    finally:
        pipeline_registry._conflicts.clear()
        pipeline_registry._conflicts.update(saved_conflicts)
        pipeline_discovery._load_failures.clear()
        pipeline_discovery._load_failures.update(saved_load_failures)
        for lg, handlers, level, propagate in saved_loggers:
            lg.handlers[:] = handlers
            lg.setLevel(level)
            lg.propagate = propagate
        os.environ.clear()
        os.environ.update(saved_env)
        sys.path[:] = saved_path
        pipeline_registry._pipelines.clear()
        pipeline_registry._pipelines.update(saved_pipelines)
        pipeline_registry._failures.clear()
        pipeline_registry._failures.update(saved_failures)


@pytest.fixture
def served(monkeypatch):
    """What each service's ``main()`` would serve (app, host, port, log_config): the server
    is built as in production and not run."""
    from reflowfy.core import serving

    calls = []

    def run(self):
        config = self.config
        self.started = True
        calls.append(
            {
                "app": config.app,
                "host": config.host,
                "port": config.port,
                "log_config": config.log_config,
            }
        )

    monkeypatch.setattr(serving.StreamingServer, "run", run)
    # Building a uvicorn Config applies its log config to the whole process.
    monkeypatch.setattr(serving.uvicorn.Config, "configure_logging", lambda self: None)
    return calls
