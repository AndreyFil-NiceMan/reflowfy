"""Mistakes Python accepts in a pipeline's code (core/authoring_checks.py)."""

import functools
import importlib
import logging
import sys
import types
from pathlib import Path
from typing import Any, Dict, Iterator, List

import pytest
import typer
from typing_extensions import override

from reflowfy import AbstractPipeline, PushPipeline, RuntimeParams, console_destination
from reflowfy.cli.commands.preview_inputs import (
    load_from_path,
    refuse_misspelled,
    resolve_pipeline,
)
from reflowfy.cli.commands.preview_report import user_frames
from reflowfy.cli.utils import console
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
            pipeline_registry.get("ac_source_none").resolve({})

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
            pipeline_registry.get("ac_jobs_none").resolve({})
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
            await resolve_destination_async(cls(), [{"id": 1}], {})
        assert (await resolve_destination_async(cls(), [], {})) is not None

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
    @pytest.fixture(autouse=True)
    def nothing_is_read(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """This file, the classes' own, names every one of them."""
        monkeypatch.setattr(checks, "_names_read", lambda path: set())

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

    @pytest.mark.parametrize(
        ("written", "meant"),
        [
            ("enable_duplicates", "enable_duplicate_records"),
            ("enable_duplicate", "enable_duplicate_records"),
            ("record_rate", "record_rate_limit"),
            ("transform_per", "transform_per_slice"),
        ],
    )
    def test_a_setting_cut_short(self, written: str, meant: str) -> None:
        assert checks.misspelled_names(_make(**{written: False})) == {written: meant}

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
            {"record_rate": 600, "record_rate_limit": 600},
            {"ratelimit": lambda self: 5},  # a method, not a setting
            {"names": ["a"], "configs": {}, "descriptions": []},
            {"record": 1, "enable": True, "rate": 5},  # one word of a setting
            {"enable_audit": True, "record_owner": "x", "rate_per_region": {}},
            {"get_all": lambda self: [], "on_record": lambda self: None},  # helper methods
        ],
    )
    def test_names_of_the_authors_own(self, names: Dict[str, Any]) -> None:
        assert checks.misspelled_names(_make(**names)) == {}


@pytest.fixture
def project_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """A project whose pipelines package is ``ac_pipelines``; its modules are dropped after."""
    (tmp_path / "ac_pipelines").mkdir()
    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("PIPELINE_MODULE", "ac_pipelines")
    monkeypatch.setattr(pipeline_registry, "_failures", {})
    monkeypatch.setattr(pipeline_registry, "_conflicts", {})
    failures = dict(pipeline_discovery._load_failures)
    yield tmp_path / "ac_pipelines"
    for name in [n for n in pipeline_registry.list_names() if n.startswith("ac_")]:
        pipeline_registry.unregister(name)
    pipeline_discovery._load_failures.clear()
    pipeline_discovery._load_failures.update(failures)
    for name in [
        m
        for m in sys.modules
        if m.split(".")[0] in ("ac_pipelines", "ac_helper", "test_pipeline_module")
    ]:
        del sys.modules[name]


HOOKS = """
    def define_source(self, runtime_params): return []
    def define_transformations(self, records, runtime_params): return []
    def define_destination(self, records, runtime_params): return None
"""


READS = {
    "a hook": "    def define_rate_limit(self, params): return self.rate_limits['eu']\n",
    "a cached property": (
        "    @functools.cached_property\n    def eu(self): return self.rate_limits['eu']\n"
    ),
    "the class body": "    _all = sum(rate_limits.values())\n",
    "a name in a tuple": "    def f(self): return [getattr(self, k) for k in ('rate_limits', 'x')]\n",
    "a step": "@transformation\ndef ac_step(records, params): return Orders.rate_limits and records\n",
    "the module": "EU = Orders.rate_limits['eu']\n",
}


class TestReadByTheAuthor:
    def _file(self, project_dir: Path, tail: str) -> Path:
        path = project_dir / "p.py"
        path.write_text(
            "import functools\nfrom reflowfy import AbstractPipeline, transformation\n"
            f"class Shared(AbstractPipeline):{HOOKS}\n"
            "class Orders(Shared):\n    name = 'ac_reads'\n    rate_limits = {'eu': 5}\n" + tail
        )
        return path

    def _problems(self) -> List[str]:
        return [p for p in checks.misspelling_problems() if "ac_reads" in p]

    @pytest.mark.parametrize("where", READS)
    def test_it_has_an_effect(self, project_dir: Path, where: str) -> None:
        self._file(project_dir, READS[where])
        pipeline_discovery.discover_and_load_pipelines()
        assert pipeline_registry.get("ac_reads") is not None
        assert self._problems() == []

    def test_read_by_another_file_of_the_project(self, project_dir: Path) -> None:
        (project_dir.parent / "ac_helper.py").write_text("def eu(p): return p.rate_limits['eu']\n")
        self._file(project_dir, "import ac_helper\n")
        pipeline_discovery.discover_and_load_pipelines()
        assert self._problems() == []

    def test_read_by_a_helper_a_hook_imports_when_it_runs(self, project_dir: Path) -> None:
        (project_dir.parent / "ac_helper.py").write_text("def eu(p): return p.rate_limits['eu']\n")
        lazy = "    def define_rate_limit(self, params):\n        import ac_helper\n"
        self._file(project_dir, lazy + "        return ac_helper.eu(self)\n")
        pipeline_discovery.discover_and_load_pipelines()
        assert "ac_helper" not in sys.modules
        assert self._problems() == []

    def test_read_by_the_installed_package_of_its_base(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        site = tmp_path / "site-packages"
        (site / "ac_lib" / "deep").mkdir(parents=True)
        (site / "ac_lib" / "base.py").write_text("class Base: pass\n")
        (site / "ac_lib" / "deep" / "steps.py").write_text("def f(p): return p.rate_limits\n")
        (site / "ac_other.py").write_text("def f(p): return p.ratelimit\n")
        monkeypatch.syspath_prepend(str(site))
        monkeypatch.chdir(site.parent)
        base = importlib.import_module("ac_lib.base").Base
        try:
            assert checks._reads(base, "rate_limits")
            assert not checks._reads(base, "ratelimit")
        finally:
            for name in ("ac_lib", "ac_lib.base"):
                del sys.modules[name]

    def test_only_setting_it_is_not_reading_it(self, project_dir: Path) -> None:
        self._file(project_dir, "    def __init__(self):\n        self.rate_limits = {}\n")
        pipeline_discovery.discover_and_load_pipelines()
        assert len(self._problems()) == 1

    def test_a_file_loaded_by_its_path(self, project_dir: Path, tmp_path_factory: Any) -> None:
        path = self._file(project_dir, READS["the module"])
        outside = tmp_path_factory.mktemp("outside") / "orders.py"
        path.rename(outside)
        load_from_path(outside)
        assert pipeline_registry.get("ac_reads") is not None
        assert self._problems() == []

    def test_a_module_that_is_not_where_its_name_says_is_one_file(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """As collections.abc is: its file is the library's own _collections_abc.py."""
        (tmp_path / "beside.py").write_text("")
        module = types.ModuleType("ac_lib.abc")
        module.__file__ = str(tmp_path / "_ac_lib_abc.py")
        monkeypatch.setitem(sys.modules, "ac_lib.abc", module)
        cls = type("Sized", (), {"__module__": "ac_lib.abc"})
        assert checks._source_files(cls) == {module.__file__}

    def test_a_package_is_read_whole(self, project_dir: Path) -> None:
        self._file(project_dir, "")
        (project_dir / "sub").mkdir()
        (project_dir / "sub" / "__init__.py").write_text("class Inside: pass\n")
        inside = importlib.import_module("ac_pipelines.sub").Inside
        assert str(project_dir / "p.py") in checks._source_files(inside)

    def test_a_file_that_cannot_be_read_reads_nothing(self, tmp_path: Path) -> None:
        assert checks._names_read(str(tmp_path / "gone.py")) == set()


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

    def test_another_misspelling_is_not_given_as_the_reason(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(checks, "_names_read", lambda path: set())  # this file names it
        cls = _make((AbstractPipeline,), define_parameter=lambda self: [])
        assert checks.misspelled_names(cls) == {"define_parameter": "define_parameters"}
        assert "misspelling" not in str(checks.missing_hooks_error(cls))

    def test_no_steps_is_an_empty_list(self) -> None:
        cls = _make((AbstractPipeline,), define_destination=_Base.define_destination)
        assert "return [] for no steps" in str(checks.missing_hooks_error(cls))
        assert checks.missing_hooks_error(_Base) is None

    def test_a_class_with_no_file(self) -> None:
        cls = type("Loose", (), {"__module__": "nowhere"})
        assert checks.source_file(cls) == "nowhere"
        assert checks.source_file(Path) == sys.modules[Path.__module__].__file__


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
            "from reflowfy import AbstractPipeline, pipeline_registry\n"
            f"class Shared(AbstractPipeline):{HOOKS}\n"
            "class Named(Shared):\n    name = 'ac_named'\n    ratelimit = 5\n"
            "class Unnamed(Shared):\n    pass\n"
            "class Unfinished(AbstractPipeline):\n    pass\n"
            "class _ForOthers(Shared):\n    pass\n"
            "class ByHand(Shared):\n"
            "    def __init__(self):\n        self.name = 'ac_by_hand'\n        super().__init__()\n"
            "pipeline_registry.register(ByHand())\n"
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


class TestReflowfyTest:
    """What `reflowfy test` prints while it finds the pipeline."""

    @pytest.fixture
    def printed(self, monkeypatch: pytest.MonkeyPatch) -> List[str]:
        lines: List[str] = []
        monkeypatch.setattr(console, "print", lambda *args, **kw: lines.append(str(args[0])))
        return lines

    def test_a_misspelled_setting_exits_1(self, printed: List[str]) -> None:
        # Joined so that this file does not read the name.
        cls = _make(name="ac_cli_typo", **{"rate" + "limits": 5})
        with pytest.raises(typer.Exit):
            refuse_misspelled(cls())
        assert "did you mean rate_limit?" in printed[0]
        refuse_misspelled(_make(name="ac_cli_fine")())
        assert len(printed) == 1

    def test_a_project_file_with_nothing_to_run(
        self, project_dir: Path, printed: List[str]
    ) -> None:
        text = f"from reflowfy import AbstractPipeline\nclass Orders(AbstractPipeline):{HOOKS}\n"
        (project_dir / "p.py").write_text(text)
        (project_dir / "q.py").write_text(
            f"{text}class Q(AbstractPipeline):\n    name = 'ac_no_hooks'\n"
        )
        with pytest.raises(typer.Exit):
            resolve_pipeline("ac_no_hooks", no_input=True)
        said = "\n".join(printed)
        assert "p.py: pipeline class Orders has no name of its own" in said
        assert said.count("does not implement") == 1, said  # only in "No pipeline named"

        printed.clear()
        with pytest.raises(typer.Exit):
            resolve_pipeline("ac_pipelines/p.py", no_input=True)
        assert "test_pipeline_module" not in sys.modules  # discovery imported it already
        assert "No pipelines found in the file" in "\n".join(printed)

    def test_a_file_outside_the_project_says_what_is_wrong_in_it(
        self, project_dir: Path, printed: List[str]
    ) -> None:
        (project_dir / "p.py").write_text(
            f"from reflowfy import AbstractPipeline\nclass Shared(AbstractPipeline):{HOOKS}\n"
            "class Orders(Shared):\n    name = 'ac_taken'\n"
        )
        outside = project_dir.parent / "outside.py"
        outside.write_text(
            f"from reflowfy import AbstractPipeline\nclass Shared(AbstractPipeline):{HOOKS}\n"
            "class Unnamed(Shared):\n    pass\n"
            "class Unfinished(AbstractPipeline):\n    name = 'ac_unfinished'\n"
            "class Taken(Shared):\n    name = 'ac_taken'\n"
        )
        pipeline_registry.record_failure("ac_known", KeyError("ES_URL"))

        with pytest.raises(typer.Exit):
            resolve_pipeline(str(outside), no_input=True)

        said = "\n".join(printed)
        assert "outside.py: pipeline class Unnamed has no name of its own" in said
        assert "Pipeline 'ac_unfinished' failed to register" in said
        assert "Pipeline name 'ac_taken' is used by 2 classes" in said
        assert said.count("ac_known") == 1  # a warning of the project's, not said again
