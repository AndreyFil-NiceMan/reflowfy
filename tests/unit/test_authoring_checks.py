"""Mistakes Python accepts in a pipeline's code (core/authoring_checks.py)."""

import functools
import logging
import sys
import types
from pathlib import Path
from typing import Any, Dict, Iterator, List

import pytest
from typing_extensions import override

from reflowfy import AbstractPipeline, PushPipeline, RuntimeParams, console_destination
from reflowfy.cli.commands.preview_report import user_frames
from reflowfy.core import authoring_checks as checks
from reflowfy.core import pipeline_discovery
from reflowfy.core.exceptions import PipelineError, failure_type
from reflowfy.core.registry import pipeline_registry
from reflowfy.execution.job_runner import resolve_destination_async
from reflowfy.sources.mock import MockSource
from reflowfy.testing import run_pipeline
from reflowfy.transformations.base import as_transformations


class _Base(AbstractPipeline[RuntimeParams]):
    def define_source(self, runtime_params: Any) -> Any:
        return MockSource(data=[{"id": 1}])

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return console_destination()


def _make(bases: Any = (_Base,), **names: Any) -> type:
    return types.new_class("Orders", bases, {}, lambda ns: ns.update(names))


class TestReturnedNone:
    def test_the_error_names_the_hook_and_carries_its_line(self) -> None:
        def define_source(self: Any, runtime_params: Any) -> Any:
            MockSource(data=[])

        _make(name="ac_source_none", define_source=define_source)
        with pytest.raises(PipelineError, match="define_source returned None") as caught:
            pipeline_registry.get("ac_source_none").resolve({})  # type: ignore[union-attr]

        [frame] = user_frames(caught.value)
        assert (frame.filename, frame.name) == (__file__, "define_source")
        assert frame.lineno == define_source.__code__.co_firstlineno

    def test_the_line_of_a_decorated_hook_is_its_def(self) -> None:
        @override
        def define_source(self: Any, runtime_params: Any) -> Any: ...

        @functools.wraps(define_source)
        def wrapped(*args: Any) -> Any: ...

        for hook in (define_source, wrapped):
            frame = checks.HookResultError("x", hook).frame
            assert frame is not None and frame.line is not None
            assert frame.line.startswith("def define_source(")

    def test_define_jobs_in_a_users_own_test(self) -> None:
        _make(name="ac_jobs_none_test", define_jobs=lambda self, runtime_params: None)
        result = run_pipeline("ac_jobs_none_test")
        assert result.error is not None and "returned None" in str(result.error)

    def test_define_jobs(self) -> None:
        _make(name="ac_jobs_none", define_jobs=lambda self, runtime_params: None)
        with pytest.raises(PipelineError, match="returned None") as caught:
            pipeline_registry.get("ac_jobs_none").resolve({})  # type: ignore[union-attr]
        assert failure_type(caught.value) == "HookResultError"

    def test_the_source_of_a_push_pipeline(self) -> None:
        class Push(PushPipeline[RuntimeParams]):
            name = "ac_push_none"

            def define_source(self, runtime_params: Any) -> Any:
                return None

            define_transformations = _Base.define_transformations
            define_destination = _Base.define_destination

        with pytest.raises(checks.HookResultError, match="Push.define_source returned None"):
            Push().resolve_source({"pushed_records": [1]})

    async def test_a_destination_is_needed_only_for_records(self) -> None:
        cls = _make(name="ac_dest_none", define_destination=lambda self, records, params: None)
        with pytest.raises(Exception, match="returned None"):
            await resolve_destination_async(cls(), [{"id": 1}], {})  # type: ignore[arg-type]
        assert (await resolve_destination_async(cls(), [], {})) is not None  # type: ignore[arg-type]

    def test_steps(self) -> None:
        with pytest.raises(checks.HookResultError, match=r"return \[\] for no steps") as caught:
            as_transformations(None)
        assert caught.value.frame is None  # no hook given: nothing to point at

    def test_a_plain_function_is_not_a_step(self) -> None:
        def double(records: Any, params: Any) -> Any:
            return records

        with pytest.raises(checks.HookResultError, match="plain function double") as caught:
            as_transformations([double])
        assert caught.value.frame is not None and caught.value.frame.name == "double"


class TestMisspelled:
    @pytest.mark.parametrize(
        ("written", "meant"),
        [
            ("ratelimit", "rate_limit"),
            ("rate_limt", "rate_limit"),
            ("schedule", "schedules"),
            ("dedupe_key", "dedup_key"),
            ("on_invalid_records", "on_invalid_record"),
            ("enable_duplicates_records", "enable_duplicate_records"),
        ],
    )
    def test_a_setting(self, written: str, meant: str) -> None:
        assert checks.misspelled_names(_make(**{written: 1})) == {written: meant}

    def test_a_hook_and_a_setting_of_a_push_pipeline(self) -> None:
        cls = _make(define_parameter=lambda self: [])
        assert checks.misspelled_names(cls) == {"define_parameter": "define_parameters"}
        push = _make((PushPipeline,), record_per_job=1)
        assert checks.misspelled_names(push) == {"record_per_job": "records_per_job"}
        assert checks.misspelled_names(_make(record_per_job=1)) == {}

    def test_one_set_in_init(self) -> None:
        assert checks.misspelled_names(_Base, {"rate_limits": 5}) == {"rate_limits": "rate_limit"}

    @pytest.mark.parametrize(
        "names",
        [
            {"_ratelimit": 5},
            {"max_rate_limit": 5, "batch_url": "x", "topic": "y"},
            {"rate_limits": {"eu": 5}, "rate_limit": 5},  # the real one is set too
            {"ratelimit": lambda self: 5},  # a method, not a setting
            {"names": ["a"], "configs": {}, "descriptions": []},
        ],
    )
    def test_names_of_the_authors_own(self, names: Dict[str, Any]) -> None:
        assert checks.misspelled_names(_make(**names)) == {}

    def test_a_name_the_author_reads_has_an_effect(self) -> None:
        def by_attribute(self: Any, params: Any) -> Any:
            return self.rate_limits["eu"]

        def by_string(self: Any, params: Any) -> Any:
            return (lambda: getattr(self, "rate_limits"))()  # noqa: B009

        for reader in (
            by_attribute,
            by_string,
            property(lambda self: self.rate_limits),
            staticmethod(lambda: Shared.rate_limits),  # type: ignore[attr-defined]
        ):
            assert checks.misspelled_names(_make(rate_limits={"eu": 5}, reads=reader)) == {}

        class Shared(_Base):
            rate_limits = {"eu": 5}

    def test_setting_it_in_init_is_not_reading_it(self) -> None:
        def init(self: Any) -> None:
            self.ratelimit = 5

        cls = _make(__init__=init)
        assert checks.misspelled_names(cls, {"ratelimit": 5}) == {"ratelimit": "rate_limit"}


class TestMissingHooks:
    def test_the_failure_is_one_line_without_a_traceback(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        def misspelled(self: Any, records: Any, params: Any) -> Any:
            return []

        with caplog.at_level(logging.ERROR):
            _make((AbstractPipeline,), name="ac_missing", define_transformation=misspelled)

        reason = pipeline_registry.failures()["ac_missing"]
        assert "does not implement define_destination or define_transformations" in reason
        assert "define_transformation looks like a misspelling of define_transformations" in reason
        [record] = [r for r in caplog.records if "ac_missing" in r.getMessage()]
        assert not record.exc_info

    def test_no_steps_is_an_empty_list(self) -> None:
        cls = _make((AbstractPipeline,), define_destination=_Base.define_destination)
        assert "return [] for no steps" in str(checks.missing_hooks_error(cls))
        assert checks.missing_hooks_error(_Base) is None

    def test_a_class_with_no_file(self) -> None:
        cls = type("Loose", (), {"__module__": "nowhere"})
        assert checks.source_file(cls) == "nowhere"
        assert checks.source_file(Path) == sys.modules[Path.__module__].__file__


@pytest.fixture
def project_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """A project whose pipelines package is ``ac_pipelines``; its modules are dropped after."""
    (tmp_path / "ac_pipelines").mkdir()
    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("PIPELINE_MODULE", "ac_pipelines")
    failures = dict(pipeline_discovery._load_failures)
    yield tmp_path / "ac_pipelines"
    pipeline_discovery._load_failures.clear()
    pipeline_discovery._load_failures.update(failures)
    for name in [m for m in sys.modules if m.split(".")[0] in ("ac_pipelines", "ac_helper")]:
        del sys.modules[name]


HOOKS = """
    def define_source(self, runtime_params): return []
    def define_transformations(self, records, runtime_params): return []
    def define_destination(self, records, runtime_params): return None
"""


def _discover(caplog: pytest.LogCaptureFixture) -> List[str]:
    with caplog.at_level(logging.WARNING):
        pipeline_discovery.discover_and_load_pipelines()
    return [
        r.getMessage()
        for r in caplog.records
        if getattr(r, "event", None) == "pipeline_code_problem"
    ]


class TestDiscovery:
    def test_problems_are_logged_and_listed(
        self, project_dir: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        (project_dir / "p.py").write_text(
            "from reflowfy import AbstractPipeline\n"
            f"class Shared(AbstractPipeline):{HOOKS}\n"
            "class Named(Shared):\n    name = 'ac_named'\n    ratelimit = 5\n"
            "class Unnamed(Shared):\n    pass\n"
            "class Unfinished(AbstractPipeline):\n    pass\n"
            "class _ForOthers(Shared):\n    pass\n"
        )
        logged = _discover(caplog)

        misspelled = [p for p in logged if "ac_named" in p]
        assert len(misspelled) == 1 and "did you mean rate_limit?" in misspelled[0]
        unnamed = pipeline_discovery.unnamed_problems()
        assert len(unnamed) == 1 and "pipeline class Unnamed has no name" in unnamed[0]
        assert unnamed[0].startswith("ac_pipelines/p.py: ")
        assert set(misspelled + unnamed) <= set(logged)
        assert set(misspelled + unnamed) <= set(pipeline_discovery.project_problems())

    def test_a_failed_import_names_the_authors_line(self, project_dir: Path) -> None:
        (project_dir.parent / "ac_helper.py").write_text("\n\nraise KeyError('region')\n")
        (project_dir / "bad.py").write_text("import json\nimport ac_helper\n")
        (project_dir / "syntax.py").write_text("def (:\n")

        pipeline_discovery.discover_and_load_pipelines()

        reasons = {Path(p).name: r for p, r in pipeline_discovery.load_failures().items()}
        assert reasons["bad.py"] == "KeyError: 'region' (ac_helper.py, line 3)"
        assert reasons["syntax.py"].count("line 1") == 1

    def test_a_pipeline_that_raised_names_the_authors_line(self, project_dir: Path) -> None:
        (project_dir / "p.py").write_text(
            "from reflowfy import AbstractPipeline\n"
            f"class Shared(AbstractPipeline):{HOOKS}\n"
            "class Named(Shared):\n    name = 'ac_raises'\n"
            "    def __init__(self):\n        raise KeyError('ES_URL')\n"
        )
        pipeline_discovery.discover_and_load_pipelines()

        reason = pipeline_registry.failures()["ac_raises"]
        assert reason == "KeyError: 'ES_URL' (ac_pipelines/p.py, line 10)"

    def test_an_error_with_no_frame_of_the_project(self) -> None:
        assert checks.failure_reason(ImportError("x"), "/nowhere/p.py") == "ImportError: x"
