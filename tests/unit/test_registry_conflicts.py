"""Pipeline names and load failures are not silent (core/registry.py, core/pipeline_discovery.py).

A second class claiming a registered name is refused and logged (``pipeline_name_conflict``),
kept in ``conflicts()``; the same class registered again is a no-op. ``failures()`` lists
only pipelines that are still missing, and ``project_problems()`` puts load failures,
register failures and name conflicts in one list.
"""

import logging
from typing import Any, Dict, Iterator, List

import pytest

from reflowfy.core import pipeline_discovery
from reflowfy.core.pipeline_discovery import project_problems
from reflowfy.core.registry import pipeline_registry

MODULE = __name__


class _First:
    name = "rc_shared_name"


class _Second:
    name = "rc_shared_name"


class _Third:
    name = "rc_shared_name"


class _Other:
    name = "rc_other_name"


@pytest.fixture(autouse=True)
def clean_registry(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """The registry is a process-wide singleton: put back what each test changed."""
    saved_pipelines = dict(pipeline_registry._pipelines)
    saved_failures = dict(pipeline_registry._failures)
    saved_conflicts = {k: list(v) for k, v in pipeline_registry._conflicts.items()}
    pipeline_registry._pipelines.clear()
    pipeline_registry._failures.clear()
    pipeline_registry._conflicts.clear()
    monkeypatch.setattr(pipeline_discovery, "_load_failures", {})
    try:
        yield
    finally:
        pipeline_registry._pipelines.clear()
        pipeline_registry._pipelines.update(saved_pipelines)
        pipeline_registry._failures.clear()
        pipeline_registry._failures.update(saved_failures)
        pipeline_registry._conflicts.clear()
        pipeline_registry._conflicts.update(saved_conflicts)


def _conflict_logs(caplog: pytest.LogCaptureFixture) -> List[Dict[str, Any]]:
    return [
        r.__dict__ for r in caplog.records if r.__dict__.get("event") == "pipeline_name_conflict"
    ]


def _register(pipeline: Any) -> None:
    pipeline_registry.register(pipeline)


class TestNameConflicts:
    def test_a_second_class_with_the_same_name_is_refused_and_the_first_kept(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        first = _First()
        _register(first)
        with caplog.at_level(logging.ERROR):
            _register(_Second())

        assert pipeline_registry.get("rc_shared_name") is first
        assert pipeline_registry.conflicts() == {
            "rc_shared_name": [f"{MODULE}._First", f"{MODULE}._Second"]
        }
        (logged,) = _conflict_logs(caplog)
        assert logged["levelno"] == logging.ERROR
        assert logged["pipeline_name"] == "rc_shared_name"
        assert logged["classes"] == [f"{MODULE}._First", f"{MODULE}._Second"]
        message = logged["message"]
        assert f"{MODULE}._First stays registered" in message
        assert f"{MODULE}._Second is ignored" in message

    def test_every_class_claiming_the_name_is_listed_once(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        _register(_First())
        with caplog.at_level(logging.ERROR):
            _register(_Second())
            _register(_Third())
            _register(_Second())  # the same clash again adds no location

        assert pipeline_registry.conflicts() == {
            "rc_shared_name": [f"{MODULE}._First", f"{MODULE}._Second", f"{MODULE}._Third"]
        }
        assert len(_conflict_logs(caplog)) == 3
        assert isinstance(pipeline_registry.get("rc_shared_name"), _First)

    def test_the_same_class_registered_again_is_a_silent_no_op(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        first = _First()
        _register(first)
        with caplog.at_level(logging.DEBUG):
            _register(_First())  # its module imported a second time

        assert pipeline_registry.get("rc_shared_name") is first
        assert pipeline_registry.conflicts() == {}
        assert _conflict_logs(caplog) == []

    def test_conflicts_returns_a_copy(self) -> None:
        _register(_First())
        _register(_Second())
        pipeline_registry.conflicts()["rc_shared_name"].append("mutated")
        assert pipeline_registry.conflicts()["rc_shared_name"] == [
            f"{MODULE}._First",
            f"{MODULE}._Second",
        ]

    def test_clear_forgets_conflicts(self) -> None:
        _register(_First())
        _register(_Second())
        pipeline_registry.clear()
        assert pipeline_registry.conflicts() == {}


class TestFailures:
    def test_failures_lists_pipelines_that_did_not_register(self) -> None:
        pipeline_registry.record_failure("rc_broken", KeyError("ES_URL"))
        assert pipeline_registry.failures() == {"rc_broken": "KeyError: 'ES_URL'"}

    def test_a_name_registered_after_its_failure_is_not_a_failure(self) -> None:
        pipeline_registry.record_failure("rc_other_name", RuntimeError("first try"))
        _register(_Other())
        assert pipeline_registry.failures() == {}


class TestProjectProblems:
    def test_a_healthy_project_has_none(self) -> None:
        _register(_First())
        _register(_Other())
        assert project_problems() == []

    def test_load_failures_register_failures_and_conflicts_one_line_each(self) -> None:
        pipeline_discovery._load_failures["/p/pipelines/b.py"] = "SyntaxError: bad"
        pipeline_discovery._load_failures["/p/pipelines/a.py"] = "ImportError: no x"
        pipeline_registry.record_failure("rc_broken", KeyError("ES_URL"))
        _register(_First())
        _register(_Second())

        assert project_problems() == [
            "/p/pipelines/a.py: ImportError: no x",
            "/p/pipelines/b.py: SyntaxError: bad",
            "pipeline 'rc_broken' failed to register: KeyError: 'ES_URL'",
            f"pipeline name 'rc_shared_name' is used by 2 classes: "
            f"{MODULE}._First, {MODULE}._Second",
        ]

    def test_a_parameter_named_like_the_run_routes_own_is_a_problem(self) -> None:
        # The API built no route for it and validate passed it.
        from typing_extensions import NotRequired

        from reflowfy import AbstractPipeline, RuntimeParams

        class ModeParams(RuntimeParams, total=False):
            mode: NotRequired[str]
            region: NotRequired[str]

        class _ModePipeline(AbstractPipeline[ModeParams]):
            name = "rc_mode_param"

            def define_source(self, runtime_params: Any) -> Any:
                raise NotImplementedError

            def define_transformations(self, records: Any, runtime_params: Any) -> Any:
                return []

            def define_destination(self, records: Any, runtime_params: Any) -> Any:
                raise NotImplementedError

        assert pipeline_registry.get("rc_mode_param") is not None
        assert project_problems() == [
            "pipeline 'rc_mode_param' declares parameter(s) ['mode'], reserved by its run "
            "route (body, mode, rate_limit, record_rate_limit, run_reason): it gets no API route; "
            "rename them"
        ]

    def test_a_schedule_whose_params_the_pipeline_refuses_is_a_problem(self) -> None:
        # Each fire failed with only a log line, and validate passed it.
        from typing_extensions import Literal, Required

        from reflowfy import AbstractPipeline, RuntimeParams
        from reflowfy.core.abstract_pipeline import ScheduledRun

        class RegionParams(RuntimeParams, total=False):
            region: Required[Literal["us", "eu"]]

        class _Scheduled(AbstractPipeline[RegionParams]):
            name = "rc_scheduled"
            schedules = [
                ScheduledRun(name="ok", cron="0 1 * * *", params={"region": "us"}),
                ScheduledRun(name="typo", cron="0 2 * * *", params={"regoin": "us"}),
                ScheduledRun(name="bad", cron="0 3 * * *", params={"region": "asia"}),
            ]

            def define_source(self, runtime_params: Any) -> Any:
                raise NotImplementedError

            def define_transformations(self, records: Any, runtime_params: Any) -> Any:
                return []

            def define_destination(self, records: Any, runtime_params: Any) -> Any:
                raise NotImplementedError

        assert pipeline_registry.get("rc_scheduled") is not None
        assert project_problems() == [
            "pipeline 'rc_scheduled' schedule 'typo' cannot run: Missing required parameter: "
            "region; undeclared parameter(s) ['regoin']",
            "pipeline 'rc_scheduled' schedule 'bad' cannot run: Invalid value for region: "
            "'asia'. Must be one of: ['us', 'eu']",
        ]
