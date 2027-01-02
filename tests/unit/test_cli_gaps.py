"""CLI paths the command suites leave out: `build`/`deploy` validation messages,
`init` on a broken install, and the `reflowfy test` failure/step renderers."""

import importlib.util
import os
import sys
import types
from pathlib import Path
from typing import Any, Iterator, List

import pytest
import typer
from typer.testing import CliRunner

from reflowfy.core.exceptions import TransformationError
from reflowfy.core.planning import PlannedJob
from reflowfy.core.start_buffer import StartRequest
from reflowfy.cli.commands import test as test_cmd
from reflowfy.cli.commands import preview_report as report_mod
from reflowfy.cli.commands import preview_inputs as inputs_mod
from reflowfy.cli.commands.preview_report import BatchReport
from reflowfy.cli.commands.preview_report import TestOptions as Opts
from reflowfy.cli.main import app
from reflowfy.cli.utils import console, get_package_path
from reflowfy.core.exceptions import PipelineError, SkipRecord
from reflowfy.core.push_pipeline import PushPipeline
from reflowfy.core.registry import pipeline_registry
from reflowfy.core.runtime_params import RuntimeParams
from reflowfy.destinations.console import console_destination
from reflowfy.execution.transformation_runner import AppliedStep
from reflowfy.sources.mock import MockSource
from reflowfy.transformations.base import BaseTransformation
from reflowfy.transformations.registry import transformation_registry
from test_cli_deploy_unit import BASE, calls, deploy  # type: ignore[import-not-found]  # noqa: F401
import reflowfy.cli.project as project_mod

# Built into URLs at runtime: a credentialed URL literal reads as a leaked secret
# to secret scanners (SonarCloud).
_DB_PW = "pw"

runner = CliRunner()


def test_the_cli_reads_the_project_env_file_on_startup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`reflowfy` run from a project root picks up its .env (REGISTRY, KAFKA_..., ...)."""
    import reflowfy.cli.main as main_mod

    probe = "REFLOWFY_GAPS_DOTENV_PROBE"
    monkeypatch.delenv(probe, raising=False)
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text(f"{probe}=from-dotenv\n")

    # Execute the entry module afresh under another name: its .env loading runs at
    # import, and re-importing reflowfy.cli.main itself would replace the shared app.
    spec = importlib.util.spec_from_file_location("gaps_cli_main", main_mod.__file__)
    assert spec is not None and spec.loader is not None
    try:
        spec.loader.exec_module(importlib.util.module_from_spec(spec))
        assert os.environ.get(probe) == "from-dotenv"
    finally:
        os.environ.pop(probe, None)


@pytest.mark.parametrize("module", ["cli/main.py", "reflow_manager/env_file.py"])
def test_the_env_file_is_looked_for_from_the_current_folder_up(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, module: str
) -> None:
    """The search started at the installed package: a command run elsewhere read the settings,
    and the passwords, of the project whose .venv holds it."""
    installed = tmp_path / "other" / ".venv" / "module.py"
    installed.parent.mkdir(parents=True)
    installed.write_text((get_package_path() / module).read_text())
    (tmp_path / "other" / ".env").write_text("ENV_PROBE_OTHER=other\n")
    folder = tmp_path / "mine" / "src" / "pipelines"
    folder.mkdir(parents=True)
    (tmp_path / "mine" / ".env").write_text("ENV_PROBE_MINE=mine\n")
    monkeypatch.chdir(folder)

    spec = importlib.util.spec_from_file_location("env_search_probe", installed)
    assert spec is not None and spec.loader is not None
    spec.loader.exec_module(importlib.util.module_from_spec(spec))

    assert os.environ.get("ENV_PROBE_MINE") == "mine"
    assert "ENV_PROBE_OTHER" not in os.environ


# ----- build / deploy validation ------------------------------------------------------


def test_build_without_a_registry_does_not_blame_a_missing_env_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("REGISTRY", raising=False)
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text("PROJECT=x\n")

    result = runner.invoke(app, ["build"])

    assert result.exit_code == 1
    assert "Registry is required" in result.output
    assert "No .env file found" not in result.output


def test_deploy_without_a_registry_does_not_blame_a_missing_env_file(
    calls: List[Any], tmp_path: Path  # noqa: F811
) -> None:
    (tmp_path / ".env").write_text("NAMESPACE=x\n")

    result = deploy("--kafka", "k:9092")

    assert result.exit_code == 1
    assert "Registry is required" in result.output
    assert "No .env file found" not in result.output
    assert calls == []


def test_deploy_rejects_an_unparseable_database_url(
    calls: List[Any], monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    # With "hunt/" the error of urlparse would quote what it takes for the port: "hunt"; with
    # "12#" the host would be "u" and the port the start of the password.
    for start in ("hunt/", "12#"):
        monkeypatch.setenv("DATABASE_URL", f"postgresql://u:{start}{_DB_PW}@db:5432/reflow")

        result = deploy(*BASE, "--no-deploy-postgres")

        assert result.exit_code == 1
        assert "Failed to parse DATABASE_URL" in result.output
        assert "hunt" not in result.output and _DB_PW not in result.output
    assert calls == []  # helm never ran


# ----- init on a broken install ---------------------------------------------------------


def test_init_fails_when_a_package_file_is_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(project_mod, "get_package_path", lambda: tmp_path / "no_package")

    result = runner.invoke(app, ["init", str(tmp_path / "proj"), "--no-lock"])

    assert result.exit_code == 1, result.output
    assert "Could not make the project" in result.output
    assert "pipeline_template.py" in result.output
    assert "initialized!" not in result.output


@pytest.mark.parametrize(
    "blocked",
    ["tests/conftest.py", "Dockerfile.api", "pyproject.toml", ".env", "AGENTS.md"],
)
def test_init_fails_when_a_file_cannot_be_written(tmp_path: Path, blocked: str) -> None:
    """It warned, said "Project initialized!" and exited 0."""
    path = tmp_path / "proj" / blocked
    path.parent.mkdir(parents=True)
    path.symlink_to(tmp_path / "gone" / "file")  # writing through it fails, for root too

    result = runner.invoke(app, ["init", str(tmp_path / "proj"), "--no-lock"])

    assert result.exit_code == 1, result.output
    assert result.output.count("Could not make the project") == 1
    assert "No such file" in result.output
    assert "initialized!" not in result.output


# ----- `reflowfy test` renderers --------------------------------------------------------


def _raised(exc: BaseException) -> BaseException:
    """`exc` with a real traceback, raised from this (user) file."""
    try:
        raise exc
    except BaseException as caught:  # noqa: BLE001
        return caught


def _render(fn: Any, *args: Any) -> str:
    console_quiet, width = console.quiet, console._width
    console.quiet, console._width = False, 300
    try:
        with console.capture() as capture:
            fn(*args)
        return capture.get()
    finally:
        console.quiet, console._width = console_quiet, width


def _step(name: str, records_in: int, records_out: int, **kw: Any) -> AppliedStep:
    return AppliedStep(name, 0.001, records_in, records_out, **kw)


class TestRenderStepsOfSeveralJobs:
    def test_one_line_per_step_with_the_jobs_added_up(self) -> None:
        jobs = [
            [_step("clean", 10, 6, skip_reasons={"old": 4}), _step("clean", 6, 6)],
            [_step("clean", 10, 7, skip_reasons={"old": 1, "bad": 2}), _step("clean", 7, 7)],
        ]
        report = BatchReport(applied=[s for j in jobs for s in j], job_steps=jobs)

        text = _render(report_mod.render_steps, report, Opts())

        # The step listed twice in the chain is two lines.
        assert text.count("✓ clean") == 2
        assert "clean  20 → 13 records  (-7)\n" in text
        assert "clean  13 → 13 records  (±0)\n" in text
        assert "skipped 5: old" in text and "skipped 2: bad" in text

    def test_verbose_shows_each_job(self) -> None:
        jobs = [[_step("clean", 10, 6)], [_step("clean", 10, 7)]]
        report = BatchReport(applied=[s for j in jobs for s in j], job_steps=jobs)

        text = _render(report_mod.render_steps, report, Opts(verbose=1))

        assert text.index("Job 1/2") < text.index("10 → 6 records") < text.index("Job 2/2")
        assert text.index("Job 2/2") < text.index("10 → 7 records")
        assert "total transform time: 2.0ms" in text

    def test_what_happened_in_some_jobs_only_is_said(self) -> None:
        jobs = [
            [_step("clean", 5, 0)],
            [_step("clean", 5, 5), _step("tag", 5, 5, mode="skipped")],
            [_step("clean", 5, 5), _step("tag", 5, 5)],
        ]
        report = BatchReport(applied=[s for j in jobs for s in j], job_steps=jobs)

        text = _render(report_mod.render_steps, report, Opts())

        assert "clean  15 → 10 records  (-5)\n" in text
        assert "this step emptied 1 of 3 jobs" in text
        assert "emptied the batch" not in text
        assert "tag  not applied in 1 of 3 jobs (should_apply_transformation" in text
        assert "tag  5 → 5 records  (±0) in 1 of 3 jobs\n" in text

    def test_a_step_only_later_jobs_ran_keeps_its_place_and_did_not_empty_the_batch(self) -> None:
        jobs = [
            [_step("load", 1, 1), _step("clean", 1, 1, mode="skipped"), _step("tag", 1, 1)],
            [_step("load", 1, 1), _step("clean", 1, 0), _step("tag", 0, 0), _step("last", 0, 0)],
        ]
        report = BatchReport(applied=[s for j in jobs for s in j], job_steps=jobs)

        text = _render(report_mod.render_steps, report, Opts())

        names = [t.step.name for t in report_mod.total_steps(jobs)]
        assert names == ["load", "clean", "clean", "tag", "last"]
        assert "clean  1 → 0 records  (-1) in 1 of 2 jobs" in text
        assert "this step emptied 1 of 2 jobs" in text and "emptied the batch" not in text

    def test_a_step_that_emptied_every_job_emptied_the_batch(self) -> None:
        jobs = [[_step("clean", 5, 0)], [_step("clean", 5, 0)]]
        report = BatchReport(applied=[s for j in jobs for s in j], job_steps=jobs)

        text = _render(report_mod.render_steps, report, Opts())

        assert text.count("this step emptied the batch") == 1


class TestRenderSteps:
    def test_a_step_that_adds_records_shows_the_growth_and_timing(self) -> None:
        report = BatchReport(applied=[AppliedStep("explode_rows", 0.0012, 2, 5)])

        text = _render(report_mod.render_steps, report, Opts(verbose=1))

        assert "explode_rows  2 → 5 records  (+3)  1.2ms" in text
        assert "total transform time: 1.2ms" in text

    def test_a_per_record_step_lists_why_it_skipped_records(self) -> None:
        step = AppliedStep(
            "enrich", 0.5, 10, 7, "per_record", 8, {"user inactive": 2, "no email": 1}
        )

        text = _render(report_mod.render_steps, BatchReport(applied=[step]), Opts(verbose=1))

        assert "enrich  10 → 7 records  (-3)  500.0ms, per_record ×8" in text
        assert text.index("skipped 2: user inactive") < text.index("skipped 1: no email")


class TestRenderFailure:
    def test_the_failing_record_is_truncated_without_verbose(self) -> None:
        big = {"payload": "x" * 1000}
        exc = _raised(
            TransformationError(
                "enrich",
                "boom",
                ValueError("bad"),
                step_index=0,
                culprit_index=0,
                culprit_record=big,
            )
        )

        text = _render(report_mod.render_failure, exc, Opts())

        assert "Transformation #1 failed: enrich" in text
        assert "received" not in text  # records_in unknown
        assert "Failing record (record 1):" in text  # no "of N" without a count
        assert "… (-v for the full record)" in text

    def test_a_skip_record_in_a_batch_step_shows_what_to_do_instead(self) -> None:
        exc = _raised(
            TransformationError(
                "batch_skip",
                "SkipRecord('no') raised from a batch transformation; it only works in a "
                "per-record one. Filter the record out of the list instead, or raise SkipJob.",
                SkipRecord("no"),
                step_index=0,
            )
        )

        text = _render(report_mod.render_failure, exc, Opts())

        assert "SkipRecord: no" in text
        assert "Filter the record out of the list instead" in text

    def test_a_key_error_without_a_culprit_hints_at_nested_values(self) -> None:
        exc = _raised(TransformationError("flatten", "boom", KeyError("city"), records_in=3))

        text = _render(report_mod.render_failure, exc, Opts())

        assert "received 3 records" in text
        assert "no single record identified" in text

    def test_an_error_without_a_traceback_has_no_where_section(self) -> None:
        text = _render(report_mod.render_failure, RuntimeError("never raised"), Opts())

        assert "❌ Failed" in text
        assert "RuntimeError: never raised" in text
        assert "Where" not in text

    def test_long_user_tracebacks_are_trimmed_to_the_last_frames(self) -> None:
        def level(n: int) -> None:
            if n == 0:
                raise ValueError("deep")
            level(n - 1)

        try:
            level(4)
        except ValueError as exc:
            error: BaseException = exc

        text = _render(report_mod.render_failure, error, Opts())

        assert text.count(" in level") == 3
        assert "(-v for the full traceback)" in text

    def test_frames_without_source_lines_are_still_listed(self, tmp_path: Path) -> None:
        # Code compiled from a file that no longer exists has no source line to show.
        code = compile(
            "def f():\n    raise ValueError('gone')\n", str(tmp_path / "gone.py"), "exec"
        )
        namespace: dict = {}
        exec(code, namespace)
        try:
            namespace["f"]()
        except ValueError as exc:
            error: BaseException = exc

        text = _render(report_mod.render_failure, error, Opts())

        assert "gone.py:2 in f" in text


class TestReportBatch:
    def test_a_failure_before_anything_was_fetched_shows_only_the_card(self) -> None:
        report = BatchReport(error=PipelineError("source unreachable"))

        text = _render(report_mod.report_batch, report, Opts())

        assert "Pipeline step failed" in text
        assert "Fetched" not in text

    def test_an_empty_source_is_called_out(self) -> None:
        text = _render(report_mod.report_batch, BatchReport(), Opts())

        assert "Fetched 0 records" in text
        assert "No records returned from source" in text


def _stub_pipeline() -> Any:
    """The least run_batch needs of a pipeline when the job core is stubbed out."""
    stub = types.SimpleNamespace(name="stub", define_transformations=lambda records, params: [])
    stub.execution_only_params = ()
    stub.enable_duplicate_records = True
    return stub


class TestRunBatchErrors:
    @pytest.fixture
    def jobs(self, monkeypatch: pytest.MonkeyPatch) -> List[Any]:
        """Each planned slice is one item; run_job_records returns or raises it."""
        script: List[Any] = []

        def run_job_records(sub: Any, pipeline: Any, params: Any, limit: int) -> Any:
            item = script.pop(0)
            if isinstance(item, BaseException):
                raise item
            return item

        # run_batch drives the shared loop in reflowfy.testing.runner.
        from reflowfy.testing import runner

        monkeypatch.setattr(runner, "run_job_records", run_job_records)
        monkeypatch.setattr(
            runner, "plan_slices", lambda source, params: (PlannedJob(s) for s in source)
        )
        return script

    def test_a_non_transformation_error_is_recorded_as_is(self, jobs: List[Any]) -> None:
        jobs.append(RuntimeError("fetch timed out"))

        report = test_cmd.run_batch(_stub_pipeline(), ["slice"], {}, Opts(dry_run=True))

        assert isinstance(report.error, RuntimeError)
        assert (report.fetched, report.applied) == (0, [])

    def test_a_later_job_failing_keeps_the_earlier_fetch_count(self, jobs: List[Any]) -> None:
        step = AppliedStep("first", 0.0, 5, 5)
        jobs.append(([1, 2], [1, 2], [], None))
        jobs.append(TransformationError("second", "boom", applied_steps=[step]))

        report = test_cmd.run_batch(_stub_pipeline(), ["a", "b"], {}, Opts(dry_run=True))

        assert report.fetched == 2  # not overwritten by the failing step's input count
        assert [s.name for s in report.applied] == ["first"]

    def test_a_first_step_failure_with_an_unknown_input_count(self, jobs: List[Any]) -> None:
        jobs.append(TransformationError("only", "boom"))

        report = test_cmd.run_batch(_stub_pipeline(), ["a"], {}, Opts(dry_run=True))

        assert report.fetched == 0
        assert isinstance(report.error, TransformationError)


class TestRunBatchRealRuns:
    """run_batch on the real shared loop, for the cases the stubs above cannot reach."""

    def _pipeline(self, steps: List[Any]) -> Any:
        from reflowfy import AbstractPipeline, RuntimeParams

        class Plain(AbstractPipeline[RuntimeParams]):
            def define_source(self, runtime_params: Any) -> Any:
                raise AssertionError("run_batch is given the source")

            def define_transformations(self, records: Any, runtime_params: Any) -> Any:
                return [step() for step in steps]

            def define_destination(self, records: Any, runtime_params: Any) -> Any:
                from reflowfy.testing import CaptureDestination

                return CaptureDestination()

        Plain.name = "gaps_plain"  # set afterwards, so the class is not registered
        return Plain()

    class Duck:
        """A source that is not a BaseSource: its fetch cannot be observed."""

        def fetch(self, runtime_params: Any) -> List[Any]:
            return [{"data": 1}, {"data": 2}]

    def test_a_later_step_failing_on_a_duck_source_reports_its_input(self) -> None:
        from reflowfy import BaseTransformation

        class Passes(BaseTransformation):
            def apply(self, records: Any, runtime_params: Any) -> Any:
                return records

        class Fails(BaseTransformation):
            def apply(self, records: Any, runtime_params: Any) -> Any:
                raise ValueError("boom")

        report = test_cmd.run_batch(
            self._pipeline([Passes, Fails]), self.Duck(), {}, Opts(dry_run=True)
        )
        assert isinstance(report.error, TransformationError)
        assert report.fetched == 2 and [s.records_in for s in report.applied] == [2]

    def test_a_first_step_failing_on_a_duck_source_reports_its_input(self) -> None:
        from reflowfy import BaseTransformation

        class Fails(BaseTransformation):
            def apply(self, records: Any, runtime_params: Any) -> Any:
                raise ValueError("boom")

        report = test_cmd.run_batch(self._pipeline([Fails]), self.Duck(), {}, Opts(dry_run=True))
        assert report.fetched == 2 and report.applied == []

    def test_a_job_its_source_drops_is_reported_as_dropped(self) -> None:
        from reflowfy import SkipJob
        from reflowfy.sources.static import StaticSource

        class Dropping(StaticSource):
            def fetch(self, runtime_params: Any, limit: Any = None) -> Any:
                raise SkipJob("closed today")

        report = test_cmd.run_batch(self._pipeline([]), Dropping([1]), {}, Opts(dry_run=True))
        assert report.ok and report.fetched == 0 and report.jobs_dropped == ["closed today"]
        text = _render(report_mod.report_batch, report, Opts())
        assert "closed today" in text and "No records returned" not in text

    def test_inside_a_test_session_the_preview_uses_it(self) -> None:
        import httpx

        from reflowfy import BaseTransformation
        from reflowfy.testing import mock_network

        class Calls(BaseTransformation):
            def apply(self, records: Any, runtime_params: Any) -> Any:
                return [{**r, "x": httpx.get("https://a.test/x").json()} for r in records]

        with mock_network() as net:
            net.http.get("https://a.test/x", json=7)
            report = test_cmd.run_batch(
                self._pipeline([Calls]), self.Duck(), {}, Opts(dry_run=True)
            )
        assert report.ok and [r["x"] for r in report.transformed] == [7, 7]


def test_a_file_that_cannot_be_loaded_as_a_module_exits(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(importlib.util, "spec_from_file_location", lambda *a, **k: None)
    printed: List[str] = []
    monkeypatch.setattr(console, "print", lambda msg, *a, **k: printed.append(str(msg)))

    with pytest.raises(typer.Exit):
        inputs_mod.load_from_path(tmp_path / "p.py")
    assert printed == [f"[red]❌ Cannot load: {tmp_path / 'p.py'}[/red]"]


# ----- the `test` command end to end ----------------------------------------------------


@pytest.fixture
def cli_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[None]:
    saved = dict(pipeline_registry._pipelines)
    saved_failures = dict(pipeline_registry._failures)
    saved_tx = dict(transformation_registry._transformations)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setenv("LOG_JSON", "false")
    monkeypatch.setenv("LOG_LEVEL", "INFO")
    monkeypatch.setattr(test_cmd, "setup_logging", lambda service_name="cli": None)
    monkeypatch.setattr(
        "reflowfy.core.pipeline_discovery.discover_and_load_pipelines", lambda *a, **k: None
    )
    monkeypatch.setattr(console, "_width", 250)
    monkeypatch.setattr(console, "quiet", False)
    try:
        yield
    finally:
        pipeline_registry._pipelines.clear()
        pipeline_registry._pipelines.update(saved)
        pipeline_registry._failures.clear()
        pipeline_registry._failures.update(saved_failures)
        transformation_registry._transformations.clear()
        transformation_registry._transformations.update(saved_tx)


def _failing_id_pipeline(name: str, bad_id: Any) -> None:
    def fail_on(self: Any, records: Any, params: Any) -> Any:
        if bad_id in params["pushed_records"]:
            raise ValueError(f"cannot enrich {bad_id}")
        return records

    tx_ns = {"name": f"{name}_enrich", "apply": fail_on, "__module__": __name__}
    enrich = types.new_class("Enrich", (BaseTransformation,), {}, lambda n: n.update(tx_ns))()

    ns = {
        "name": name,
        "records_per_job": 1,
        "__module__": __name__,
        "define_source": lambda self, p: MockSource(
            data=[{"id": i} for i in p["pushed_records"]], batch_size=10
        ),
        "define_transformations": lambda self, records, p: [enrich],
        "define_destination": lambda self, records, p: console_destination(),
    }
    types.new_class(f"_{name}", (PushPipeline[RuntimeParams],), {}, lambda n: n.update(ns))


def test_fail_fast_stops_at_the_first_batch_whose_chain_fails(cli_env: None) -> None:
    _failing_id_pipeline("gaps_cli_ids_fail_fast", bad_id="2")  # -p values are strings
    # cwd is already importable: it is not added a second time
    sys.path.insert(0, str(Path.cwd()))

    result = runner.invoke(
        app,
        [
            "test",
            "gaps_cli_ids_fail_fast",
            "--no-input",
            "--dry-run",
            "--fail-fast",
            "-p",
            "records=1,2,3",
        ],
    )

    assert result.exit_code == 1, result.output
    assert "cannot enrich 2" in result.output
    assert "stopping — --fail-fast is set" in result.output
    assert "Batch 3/3" not in result.output
    assert sys.path.count(str(Path.cwd())) == 1


def test_brackets_in_a_users_text_are_printed_as_they_are() -> None:
    """Rich reads [region] as markup: it vanished, and a [/data] stopped the command."""
    text = "bad [/data/x] in [region]"
    steps = [
        _step(f"clean {text}", 3, 2, skip_reasons={f"reason {text}": 1}),
        _step(f"tag {text}", 2, 2, mode="skipped"),
    ]
    request = StartRequest("child", params={"path": f"param {text}"}, records=[1])
    broken = TransformationError(f"broken {text}", "boom", ValueError("boom"))
    report = BatchReport(applied=steps, error=broken, fetched=3, jobs_dropped=[f"drop {text}"])

    batch = _render(report_mod.report_batch, report, Opts())
    starts = _render(report_mod.render_starts, BatchReport(started_pipelines=[request]))
    params = _render(report_mod.render_params, {text: 1}, Opts(verbose=1))

    for said in ("clean", "reason", "tag", "drop"):
        assert f"{said} {text}" in batch
    assert batch.count(f"broken {text}") == 2  # its step line and the failure card
    assert f"param {text}" in starts and text in params
