"""`reflowfy test`, driven through the real typer app with CliRunner."""

from reflowfy import transformation
import json
import logging
import sys
from pathlib import Path
import textwrap
import types
from datetime import date
from typing import Any, Dict, Iterator, List, Literal, Optional, Tuple
from unittest.mock import AsyncMock, patch

import pytest
from typer.testing import CliRunner
from typing_extensions import Annotated, NotRequired, Required, TypedDict

from reflowfy import (
    AbstractPipeline,
    PushPipeline,
    Param,
    PipelineError,
    RuntimeParams,
    SkipJob,
    SkipRecord,
    pipeline_registry,
)
from reflowfy.cli.commands import test as test_cmd
from reflowfy.cli.commands.preview_inputs import collect_params
from reflowfy.cli.commands import preview_report as report_mod
from reflowfy.cli.main import app
from reflowfy.cli.utils import console
from reflowfy.destinations.console import console_destination
from reflowfy.core.authoring_checks import failure_reason
from reflowfy.destinations.decorators import destination
from reflowfy.sources.base import BaseSource
from reflowfy.sources.mock import MockSource
from reflowfy.transformations.base import BaseTransformation

runner = CliRunner()


# ---------------------------------------------------------------------------
# Fixtures and pipeline builders
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def cli_env(monkeypatch, tmp_path) -> Iterator[None]:
    """Isolated registry, cwd, sys.path and env; discovery and logging stubbed."""
    saved = dict(pipeline_registry._pipelines)
    saved_failures = dict(pipeline_registry._failures)
    pipeline_registry._pipelines.clear()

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


def _destination() -> AsyncMock:
    destination = AsyncMock()
    destination.health_check.return_value = True
    return destination


class SkipAtFetch(BaseSource):
    """A source that drops its job (SkipJob from fetch): 0 records, but not an empty source."""

    def __init__(self) -> None:
        super().__init__({})

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> Any:
        raise SkipJob("not today")

    def health_check(self) -> bool:
        return True


class DropJob(BaseTransformation):
    name = "drop_job"

    def apply(self, records: Any, runtime_params: Dict[str, Any]) -> Any:
        raise SkipJob("not this one")


@pytest.fixture
def skip_logs() -> Iterator[List[logging.LogRecord]]:
    """Records the test command logs (setup_logging is stubbed in this module)."""
    seen: List[logging.LogRecord] = []
    handler = logging.Handler()
    handler.emit = seen.append  # type: ignore[method-assign]
    cli_logger = logging.getLogger("reflowfy.cli.test")
    cli_logger.addHandler(handler)
    cli_logger.setLevel(logging.INFO)
    try:
        yield seen
    finally:
        cli_logger.removeHandler(handler)


class Upper(BaseTransformation):
    name = "upper_names"

    def apply(self, records: Any, runtime_params: Dict[str, Any]) -> Any:
        return [{**r, "data": {**r["data"], "name": r["data"]["name"].upper()}} for r in records]


class DropAll(BaseTransformation):
    name = "drop_all"

    def apply(self, records: Any, runtime_params: Dict[str, Any]) -> Any:
        return []


class Explode(BaseTransformation):
    name = "explode_on_bob"

    def apply(self, records: Any, runtime_params: Dict[str, Any]) -> Any:
        for r in records:
            if r["data"]["name"].lower() == "bob":
                raise KeyError("missing_field")
        return records


# MockSource wraps each of these as {"data": <record>}.
RECORDS = [{"id": 1, "name": "alice"}, {"id": 2, "name": "bob"}, {"id": 3, "name": "carol"}]


@transformation("skip_odd", per_record=True)
async def skip_odd(record: Any, runtime_params: Any) -> Any:
    if record["data"]["id"] % 2:
        raise SkipRecord("odd id")
    return record


class CliParams(RuntimeParams, total=False):
    env: Required[str]
    limit_rows: Annotated[NotRequired[int], Param("Rows", default=10)]
    tags: NotRequired[List[str]]
    flag: NotRequired[bool]


def _pipeline(
    name: str,
    *,
    transforms: Optional[List[BaseTransformation]] = None,
    destination: Any = None,
    params_type: Any = RuntimeParams,
    source_error: Optional[BaseException] = None,
    batch_size: int = 10,
    declined: Tuple[str, ...] = (),
    data: Optional[List[Dict[str, Any]]] = None,
    source: Optional[BaseSource] = None,
) -> AbstractPipeline[Any]:
    dest = destination if destination is not None else _destination()

    def define_source(self, runtime_params):  # type: ignore[no-untyped-def]
        if source_error is not None:
            raise source_error
        if source is not None:
            return source
        rows = RECORDS if data is None else data
        return MockSource(data=[dict(r) for r in rows], batch_size=batch_size)

    def define_transformations(self, records, runtime_params):  # type: ignore[no-untyped-def]
        return list(transforms or [])

    def define_destination(self, records, runtime_params):  # type: ignore[no-untyped-def]
        return dest

    ns: Dict[str, Any] = {
        "name": name,
        "define_source": define_source,
        "define_transformations": define_transformations,
        "define_destination": define_destination,
    }
    if declined:

        def should_apply_transformation(self, transformation, runtime_params, records):  # type: ignore[no-untyped-def]
            return transformation.name not in declined

        ns["should_apply_transformation"] = should_apply_transformation
    types.new_class(f"_{name}", (AbstractPipeline[params_type],), {}, lambda n: n.update(ns))
    pipeline = pipeline_registry.get(name)
    assert pipeline is not None
    return pipeline


def _push_keys_pipeline(
    name: str, destination: AsyncMock, bad_id: Any = None, all_bad: bool = False
) -> None:
    def define_source(self, runtime_params):  # type: ignore[no-untyped-def]
        ids = runtime_params["pushed_records"]
        if all_bad:
            raise PipelineError(f"cannot resolve id {ids[0]}")
        if bad_id in ids:
            raise PipelineError(f"cannot resolve id {bad_id}")
        return MockSource(data=[{"id": i, "name": f"n{i}"} for i in ids], batch_size=10)

    def define_transformations(self, records, runtime_params):  # type: ignore[no-untyped-def]
        return []

    def define_destination(self, records, runtime_params):  # type: ignore[no-untyped-def]
        return destination

    ns = {
        "name": name,
        "records_per_job": 2,
        "define_source": define_source,
        "define_transformations": define_transformations,
        "define_destination": define_destination,
    }
    types.new_class(f"_{name}", (PushPipeline[RuntimeParams],), {}, lambda n: n.update(ns))


def invoke(*args: str, input: Optional[str] = None) -> Any:
    return runner.invoke(app, ["test", *args], input=input)


# ---------------------------------------------------------------------------
# resolve_pipeline
# ---------------------------------------------------------------------------


def _two_pipelines_file(path: Any, first: str, second: str) -> None:
    """A file defining two pipelines, as a user's module would."""
    body = "\n".join(textwrap.dedent(f"""
            class P{i}(AbstractPipeline[RuntimeParams]):
                name = "{name}"

                def define_source(self, runtime_params):
                    return MockSource(data=[{{"id": 1}}])

                def define_transformations(self, records, runtime_params):
                    return []

                def define_destination(self, records, runtime_params):
                    return console_destination()
            """) for i, name in enumerate((first, second)))
    path.write_text(
        "from reflowfy import AbstractPipeline, RuntimeParams\n"
        "from reflowfy.sources.mock import MockSource\n"
        "from reflowfy.destinations.console import console_destination\n" + body
    )


class TestResolvePipeline:
    def test_by_name(self):
        _pipeline("cli_by_name")
        result = invoke("cli_by_name", "--no-input", "--dry-run")
        assert result.exit_code == 0, result.output
        assert "Testing cli_by_name" in result.output
        assert "Fetched 3 records" in result.output
        assert "Test complete: 3 records processed" in result.output

    def test_unknown_name_lists_the_registered_ones(self):
        _pipeline("cli_known_b")
        _pipeline("cli_known_a")
        result = invoke("cli_typo", "--no-input")
        assert result.exit_code == 1
        assert "No pipeline named 'cli_typo'" in result.output
        assert "Registered pipelines: cli_known_a, cli_known_b" in result.output

    def test_unknown_name_explains_a_registration_failure(self):
        pipeline_registry.record_failure("cli_broken", ValueError("missing ES_URL"))
        result = invoke("cli_broken", "--no-input")
        assert result.exit_code == 1
        assert "it failed to register: ValueError: missing ES_URL" in result.output

    def test_by_path(self, tmp_path):
        path = tmp_path / "my_pipe.py"
        path.write_text(textwrap.dedent("""
                from reflowfy import AbstractPipeline, RuntimeParams
                from reflowfy.sources.mock import MockSource
                from reflowfy.destinations.console import console_destination

                class FilePipe(AbstractPipeline[RuntimeParams]):
                    name = "cli_from_file"

                    def define_source(self, runtime_params):
                        return MockSource(data=[{"id": 1}, {"id": 2}])

                    def define_transformations(self, records, runtime_params):
                        return []

                    def define_destination(self, records, runtime_params):
                        return console_destination()
                """))
        result = invoke(str(path), "--no-input", "--dry-run")
        assert result.exit_code == 0, result.output
        assert "Testing cli_from_file" in result.output
        assert "Fetched 2 records" in result.output

    def test_by_path_discovers_the_rest_of_the_project(self, tmp_path, monkeypatch):
        # A pipeline the file starts lives in another file: it must be registered too.
        project = tmp_path / "cli_path_project"
        project.mkdir()
        _two_pipelines_file(project / "parent.py", "cli_path_parent", "cli_path_other")
        calls: List[str] = []

        def discover(*args: Any, **kwargs: Any) -> int:
            calls.append("discover")
            _pipeline("cli_path_child")  # another project file
            import importlib

            sys.path.insert(0, str(tmp_path))  # as discovery does with the cwd
            importlib.import_module("cli_path_project.parent")
            return 2

        monkeypatch.setattr(
            "reflowfy.core.pipeline_discovery.discover_and_load_pipelines", discover
        )
        result = invoke(str(project / "parent.py"), "--no-input", input="1\n")

        assert calls == ["discover"]
        assert pipeline_registry.get("cli_path_child") is not None
        # Only the file's own pipelines are offered, not the whole project's. Not naming
        # one with --no-input is a usage error.
        assert result.exit_code == 2, result.output
        assert "Found: cli_path_parent, cli_path_other" in result.output

    def test_a_file_outside_the_project_is_loaded_once(self, tmp_path):
        _pipeline("cli_project_pipeline")  # registered by discovery, not in the file
        path = tmp_path / "elsewhere.py"
        _two_pipelines_file(path, "cli_outside_one", "cli_outside_two")
        result = invoke(str(path), "--no-input")
        assert result.exit_code == 2
        assert "Found: cli_outside_one, cli_outside_two" in result.output

    def test_by_path_as_typed_inside_src(self, tmp_path, monkeypatch):
        pipelines = tmp_path / "src" / "pipelines"
        pipelines.mkdir(parents=True)
        _two_pipelines_file(pipelines / "pair.py", "cli_src_one", "cli_src_two")
        monkeypatch.chdir(tmp_path)
        result = invoke("pipelines/pair.py", "--no-input")
        assert result.exit_code == 2, result.output
        assert "Found: cli_src_one, cli_src_two" in result.output

    def test_a_name_wins_over_a_folder_called_the_same(self, tmp_path, monkeypatch):
        _pipeline("cli_same_name")
        (tmp_path / "cli_same_name").mkdir()
        monkeypatch.chdir(tmp_path)
        result = invoke("cli_same_name", "--no-input", "--dry-run")
        assert result.exit_code == 0, result.output
        assert "Testing cli_same_name" in result.output

    def test_missing_file(self):
        result = invoke("nowhere/missing.py", "--no-input")
        assert result.exit_code == 1
        assert "File not found: nowhere/missing.py" in result.output

    def test_file_that_fails_to_import(self, tmp_path):
        path = tmp_path / "broken.py"
        path.write_text("raise RuntimeError('import time boom')\n")
        result = invoke(str(path), "--no-input")
        assert result.exit_code == 1
        assert "Error loading pipeline file: import time boom" in result.output

    def test_file_without_pipelines(self, tmp_path):
        path = tmp_path / "empty.py"
        path.write_text("X = 1\n")
        result = invoke(str(path), "--no-input")
        assert result.exit_code == 1
        assert "No pipelines found in the file" in result.output

    def test_several_pipelines_with_no_input_refuses_to_guess(self, tmp_path):
        _two_pipelines_file(tmp_path / "several.py", "cli_multi_one", "cli_multi_two")
        result = invoke("several.py", "--no-input")
        assert result.exit_code == 2  # a usage error, like a missing parameter
        assert "2 pipelines in that file; name the one you want" in result.output
        assert "Found: cli_multi_one, cli_multi_two" in result.output

    @pytest.mark.parametrize("choice, expected", [("2", "cli_pick_two"), ("", "cli_pick_one")])
    def test_several_pipelines_prompts_for_one(self, tmp_path, choice, expected):
        _two_pipelines_file(tmp_path / "several.py", "cli_pick_one", "cli_pick_two")
        result = invoke("several.py", "--dry-run", input=f"{choice}\n")
        assert result.exit_code == 0, result.output
        assert "Found multiple pipelines" in result.output
        assert f"Testing {expected}" in result.output

    def test_several_pipelines_invalid_choice(self, tmp_path):
        _two_pipelines_file(tmp_path / "several.py", "cli_bad_one", "cli_bad_two")
        result = invoke("several.py", input="9\n")
        assert result.exit_code == 1
        assert "Invalid choice" in result.output


# ---------------------------------------------------------------------------
# collect_params / parse_param_flags
# ---------------------------------------------------------------------------


class TestParams:
    def test_flags_are_coerced_to_declared_types(self):
        _pipeline("cli_params", params_type=CliParams)
        result = invoke(
            "cli_params",
            "--no-input",
            "--dry-run",
            "--json",
            "-p",
            "env=prod",
            "-p",
            "limit_rows=5",
            "-p",
            "tags=a, b",
            "-p",
            "flag=yes",
        )
        assert result.exit_code == 0, result.output
        payload = json.loads(result.stdout)
        assert payload["params"] == {
            "env": "prod",
            "limit_rows": 5,
            "tags": ["a", "b"],
            "flag": True,
        }

    def test_no_input_uses_defaults(self):
        _pipeline("cli_defaults", params_type=CliParams)
        result = invoke("cli_defaults", "--no-input", "--dry-run", "-p", "env=dev")
        assert result.exit_code == 0, result.output
        assert "limit_rows = 10 (default)" in result.output
        assert "env = 'dev' (--param)" in result.output

    def test_credential_params_are_not_echoed(self):
        class SecretParams(RuntimeParams, total=False):
            api_token: NotRequired[str]
            dsn: NotRequired[str]
            region: NotRequired[str]

        _pipeline("cli_secret_params", params_type=SecretParams)
        args = ("cli_secret_params", "--no-input", "-p", "api_token=TOPSECRET-1")
        args += ("-p", "dsn=postgresql://u:dsnpw@h/db", "-p", "region=us")
        result = invoke(*args, "-v")
        assert result.exit_code == 0, result.output
        assert "TOPSECRET-1" not in result.output and "dsnpw" not in result.output
        assert "api_token = '***' (--param)" in result.output
        assert "'dsn': 'postgresql://u:***@h/db'" in result.output  # the Params line
        assert "region = 'us'" in result.output

        report = json.loads(invoke(*args, "--dry-run", "--json").stdout)
        assert report["params"] == {
            "api_token": "***",
            "dsn": "postgresql://u:***@h/db",
            "region": "us",
        }

    def test_no_input_missing_required_fails_with_exit_2(self):
        _pipeline("cli_required", params_type=CliParams)
        result = invoke("cli_required", "--no-input")
        assert result.exit_code == 2
        assert "Required parameter 'env' not supplied" in result.output

    def test_with_json_a_failure_before_the_report_is_said_on_stderr(self):
        # It used to exit 2 with nothing on either stream: --json muted the console.
        _pipeline("cli_required_json", params_type=CliParams)
        result = invoke("cli_required_json", "--no-input", "--json")
        assert result.exit_code == 2
        assert result.stdout == ""  # stdout is for the report alone
        assert "Required parameter 'env' not supplied" in result.stderr

        unknown = invoke("cli_no_such_pipeline", "--no-input", "--json")
        assert unknown.exit_code != 0
        assert unknown.stdout == ""
        assert "cli_no_such_pipeline" in unknown.stderr

    def test_an_empty_value_for_a_typed_param_exits_2(self):
        # It passed as "" and failed inside a step with a TypeError (exit 1).
        _pipeline("cli_empty_int", params_type=CliParams)
        for flag in ("limit_rows=", "flag=", "tags="):
            result = invoke("cli_empty_int", "--no-input", "--dry-run", "-p", "env=x", "-p", flag)
            assert result.exit_code == 2, result.output
            assert "empty value for a" in result.output
        result = invoke(
            "cli_empty_int", "--no-input", "--dry-run", "-p", "env=x", "-p", "limit_rows="
        )
        assert "empty value for an integer parameter" in result.output  # was "a integer"
        # A str parameter may be empty.
        result = invoke("cli_empty_int", "--no-input", "--dry-run", "-p", "env=")
        assert result.exit_code == 0, result.output

    def test_malformed_param_flag(self):
        _pipeline("cli_malformed", params_type=CliParams)
        result = invoke("cli_malformed", "--no-input", "-p", "env")
        assert result.exit_code == 2
        assert "--param expects key=value, got 'env'" in result.output

    def test_params_for_a_pipeline_that_declares_none_pass_through(self):
        _pipeline("cli_no_params")
        result = invoke("cli_no_params", "--no-input", "--dry-run", "--json", "-p", "x=1")
        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout)["params"] == {"x": "1"}

    def test_no_params_message(self):
        _pipeline("cli_no_params_msg")
        result = invoke("cli_no_params_msg", "--no-input", "--dry-run")
        assert "No parameters needed for this pipeline" in result.output

    def test_interactive_prompts(self):
        _pipeline("cli_prompted", params_type=CliParams)
        # env (required str), limit_rows (default 10 -> accept), tags (optional,
        # blank), flag (bool Confirm without default -> "y")
        result = invoke("cli_prompted", "--dry-run", "--json", input="staging\n\n\ny\n")
        assert result.exit_code == 0, result.output
        params = json.loads(result.stdout[result.stdout.index("{") :])["params"]
        assert params["env"] == "staging"
        assert params["limit_rows"] == 10
        assert params["flag"] is True
        assert "tags" not in params  # Enter on an optional parameter leaves it unset

    def test_enter_takes_the_default_of_a_dict(self):
        """It was shown as Python writes it, and refused when its text was read back."""
        default = {"region": "eu", "on": True, "since": date(2026, 1, 2)}

        class ShapeParams(RuntimeParams, total=False):
            shape: Annotated[NotRequired[Dict[str, Any]], Param(default=default)]

        made = _pipeline("cli_dict_default", params_type=ShapeParams)
        with patch("rich.prompt.Prompt.ask", side_effect=lambda _text, default: default) as asked:
            params = collect_params(made, {}, no_input=False)
        assert params == {"shape": default} and params["shape"] is not default
        shown = asked.call_args.kwargs["default"]
        assert shown == '{"region": "eu", "on": true, "since": "2026-01-02"}'

    def test_prompting_from_a_pipe_says_so_once(self):
        # An agent's or a script's shell keeps stdin open: the run waited at a prompt
        # with no sign of why.
        _pipeline("cli_pipe_hint", params_type=CliParams)
        result = invoke("cli_pipe_hint", "--dry-run", input="staging\n\n\ny\n")
        assert result.exit_code == 0, result.output
        assert result.output.count("which is not a terminal") == 1
        assert "--no-input" in result.output

    def test_a_missing_or_closed_stdin_is_not_a_terminal(self, monkeypatch):
        import io
        import sys as sys_mod

        from reflowfy.cli.commands.preview_inputs import stdin_is_terminal

        monkeypatch.setattr(sys_mod, "stdin", None)
        assert stdin_is_terminal() is False
        closed = io.StringIO()
        closed.close()
        monkeypatch.setattr(sys_mod, "stdin", closed)
        assert stdin_is_terminal() is False

    def test_no_more_input_uses_defaults_as_no_input_does(self):
        # stdin at its end (a script, </dev/null) aborted at the first prompt, exit 1.
        _pipeline("cli_eof_defaults", params_type=CliParams)
        result = invoke("cli_eof_defaults", "--dry-run", "--json", input="staging\n")
        assert result.exit_code == 0, result.output
        assert "No more input: using defaults" in result.output
        params = json.loads(result.stdout[result.stdout.index("{") :])["params"]
        assert params == {"env": "staging", "limit_rows": 10}

    def test_no_input_at_all_and_a_required_parameter_exits_2(self):
        _pipeline("cli_eof_required", params_type=CliParams)
        result = invoke("cli_eof_required", "--dry-run", input="")
        assert result.exit_code == 2, result.output
        assert "Required parameter 'env' not supplied" in result.output
        assert "there is no input to prompt for it" in result.output
        # Not "using defaults" first: a required parameter has none.
        assert "using defaults" not in result.output

    def test_a_value_of_the_wrong_type_is_asked_again(self):
        _pipeline("cli_reprompt", params_type=CliParams)
        # limit_rows (int) is given "abc" first, then 7.
        result = invoke("cli_reprompt", "--dry-run", "--json", input="staging\nabc\n7\n\ny\n")
        assert result.exit_code == 0, result.output
        assert result.output.count("→ limit_rows") == 2  # asked twice
        params = json.loads(result.stdout[result.stdout.index("{") :])["params"]
        assert params["limit_rows"] == 7

    def test_a_flag_of_the_wrong_type_fails_with_exit_2(self):
        _pipeline("cli_bad_flag", params_type=CliParams)
        result = invoke("cli_bad_flag", "--no-input", "-p", "env=dev", "-p", "limit_rows=abc")
        assert result.exit_code == 2
        assert (
            "--param limit_rows: Parameter 'limit_rows' must be integer, got 'abc'" in result.output
        )

    def test_a_credential_of_the_wrong_type_is_not_echoed(self):
        class TokenParams(RuntimeParams, total=False):
            api_token: Annotated[NotRequired[int], Param("Token id", default=1)]

        _pipeline("cli_bad_token", params_type=TokenParams)
        result = invoke("cli_bad_token", "--no-input", "-p", "api_token=s3cr3t")
        assert result.exit_code == 2
        assert "Parameter 'api_token' must be integer" in result.output
        assert "s3cr3t" not in result.output

    def _choices_pipeline(self):
        class ChoiceParams(RuntimeParams, total=False):
            env: Annotated[NotRequired[Literal["dev", "prod"]], Param("Environment", default="dev")]

        _pipeline("cli_choices", params_type=ChoiceParams)

    def test_prompt_value_outside_choices_is_asked_again(self):
        """/run refuses a value outside choices, so the preview does not run with one."""
        self._choices_pipeline()
        result = invoke("cli_choices", "--dry-run", input="qa\nprod\n")
        assert result.exit_code == 0, result.output
        assert "choices: dev, prod" in result.output
        assert "Invalid value for env: 'qa'" in result.output and "try again" in result.output

    def test_flag_outside_choices_is_a_usage_error(self):
        self._choices_pipeline()
        result = invoke("cli_choices", "--no-input", "--dry-run", "-p", "env=qa")
        assert result.exit_code == 2
        assert "--param env: Invalid value for env: 'qa'" in result.output

    def test_an_undeclared_flag_is_a_usage_error_with_a_suggestion(self):
        """A pipeline that declares its parameters never reads another: a typo exits 2."""
        self._choices_pipeline()
        result = invoke("cli_choices", "--no-input", "--dry-run", "-p", "evn=qa")
        assert result.exit_code == 2, result.output
        assert "--param evn: not a parameter of cli_choices — did you mean 'env'?" in result.output
        assert "Parameters: env" in result.output
        assert "Fetched" not in result.output  # the source never ran

    def test_an_undeclared_flag_with_nothing_close_has_no_suggestion(self):
        self._choices_pipeline()
        result = invoke("cli_choices", "--no-input", "--dry-run", "-p", "zzzz=1")
        assert result.exit_code == 2, result.output
        assert "--param zzzz: not a parameter of cli_choices" in result.output
        assert "did you mean" not in result.output

    def test_a_pipeline_that_declares_none_warns_and_passes_unknown_keys(self):
        _pipeline("cli_no_params_warn")
        result = invoke("cli_no_params_warn", "--no-input", "--dry-run", "-p", "anything=1")
        assert result.exit_code == 0, result.output
        assert "Pipeline declares no parameters; passing anything through anyway" in result.output
        assert "Fetched 3 records" in result.output

    def test_records_for_a_pipeline_that_is_not_a_push_pipeline_exit_2(self):
        """It pulls from its own source: the records were dropped and the source ran."""
        dest = _destination()
        _pipeline("cli_not_push", destination=dest)
        result = invoke("cli_not_push", "--no-input", "-p", "records=1,2")
        assert result.exit_code == 2, result.output
        assert "--param records: cli_not_push is not a PushPipeline" in result.output
        assert "Fetched" not in result.output
        dest.send_with_retry.assert_not_called()

    @pytest.mark.parametrize("flag", [["--limit", "0"], ["-l", "-5"]])
    def test_a_limit_below_one_is_a_usage_error(self, flag):
        dest = _destination()
        _pipeline("cli_bad_limit", destination=dest)
        result = invoke("cli_bad_limit", "--no-input", *flag)
        assert result.exit_code == 2, result.output
        assert "Testing cli_bad_limit" not in result.output
        dest.send_with_retry.assert_not_called()


# ---------------------------------------------------------------------------
# Running: --json, --dry-run, sending, failures
# ---------------------------------------------------------------------------


class TestRun:
    def test_json_report_shape(self):
        _pipeline("cli_json", transforms=[Upper()])
        result = invoke("cli_json", "--no-input", "--dry-run", "--json", "--limit", "2")
        assert result.exit_code == 0, result.output
        payload = json.loads(result.stdout)
        assert set(payload) == {
            "pipeline",
            "params",
            "limit",
            "dry_run",
            "batches",
            "records_out",
            "records_skipped",
            "records_failed",
            "no_data",
            "ok",
        }
        assert payload["pipeline"] == "cli_json"
        assert payload["limit"] == 2
        assert payload["dry_run"] is True
        assert payload["ok"] is True
        assert payload["records_out"] == 2
        assert payload["no_data"] is False
        [batch] = payload["batches"]
        assert batch["records_fetched"] == 2
        assert batch["sent"] is False
        assert [s["name"] for s in batch["steps"]] == ["upper_names"]
        assert batch["steps"][0]["records_in"] == 2
        assert "error" not in batch

    def test_a_source_with_no_data_says_so_and_sends_nothing(self, skip_logs):
        dest = _destination()
        _pipeline("cli_no_data", destination=dest, data=[])
        result = invoke("cli_no_data", "--no-input")
        assert result.exit_code == 0, result.output
        assert "Source returned no data: 0 records fetched, nothing was sent" in result.output
        assert "Test complete" not in result.output
        dest.send_with_retry.assert_not_called()
        [rec] = [r for r in skip_logs if getattr(r, "event", None) == "preview_no_data"]
        assert rec.getMessage() == "Source returned no data: 0 records fetched, nothing to run"

    def test_a_job_dropped_at_fetch_is_not_no_data(self, skip_logs):
        _pipeline("cli_skip_at_fetch", source=SkipAtFetch())
        result = invoke("cli_skip_at_fetch", "--no-input", "--dry-run", "--json")
        assert result.exit_code == 0, result.output
        payload = json.loads(result.stdout)
        assert payload["no_data"] is False
        assert payload["batches"][0]["records_fetched"] == 0
        assert not [r for r in skip_logs if getattr(r, "event", None) == "preview_no_data"]

    def test_no_data_in_json(self):
        _pipeline("cli_no_data_json", data=[])
        result = invoke("cli_no_data_json", "--no-input", "--dry-run", "--json")
        assert result.exit_code == 0, result.output
        payload = json.loads(result.stdout)
        assert payload["no_data"] is True
        assert payload["ok"] is True
        assert payload["records_out"] == 0

    def test_skip_record_reported(self):
        dest = _destination()
        _pipeline("cli_skip", transforms=[skip_odd()], destination=dest)
        result = invoke("cli_skip", "--no-input")
        assert result.exit_code == 0, result.output
        assert "skipped 2: odd id" in result.output
        assert "1 records sent successfully, 2 skipped (skip_odd: 2)" in result.output
        assert "by SkipRecord" not in result.output
        sent = dest.send_with_retry.call_args.args[0]
        assert [r["data"]["id"] for r in sent] == [2]

    def test_the_skip_summary_names_only_the_steps_that_skipped(self):
        @transformation("cli_keep_all")
        def keep_all(records: Any, runtime_params: Any) -> Any:
            return records

        _pipeline("cli_skip_two_steps", transforms=[skip_odd(), keep_all()])
        result = invoke("cli_skip_two_steps", "--no-input")
        assert result.exit_code == 0, result.output
        assert "2 skipped (skip_odd: 2)" in result.output
        assert "cli_keep_all:" not in result.output

    def test_brackets_in_a_skip_reason_and_a_step_name_are_printed(self, tmp_path):
        @transformation("cli_step [/x]", per_record=True)
        def bracketed(record: Any, runtime_params: Any) -> Any:
            if record["data"]["id"] == 1:
                raise SkipRecord("bad path [/data/x]")
            return record

        _pipeline("cli_brackets", transforms=[bracketed()])
        result = invoke("cli_brackets", "--no-input")
        assert result.exit_code == 0, result.output
        assert "skipped 1: bad path [/data/x]" in result.output
        assert "1 skipped (cli_step [/x]: 1)" in result.output

        _pipeline("cli_brackets_kept", transforms=[bracketed()], destination=console_destination())
        save = ["cli_brackets_kept", "--no-input", "--save-fixture", str(tmp_path / "f.json")]
        assert "1 skipped ('bad path [/data/x]' x1)" in invoke(*save).output
        frozen = invoke(*save, "--freeze-step", "cli_step [/x]")
        assert "Frozen step(s): cli_step [/x]" in frozen.output

    def test_skip_record_in_json(self):
        _pipeline("cli_skip_json", transforms=[skip_odd()])
        result = invoke("cli_skip_json", "--no-input", "--dry-run", "--json")
        assert result.exit_code == 0, result.output
        payload = json.loads(result.stdout)
        assert payload["records_out"] == 1
        assert payload["records_skipped"] == 2
        [batch] = payload["batches"]
        assert batch["records_skipped"] == 2
        [step] = batch["steps"]
        assert step["records_skipped"] == 2
        assert step["skip_reasons"] == {"odd id": 2}

    def test_skips_are_logged_like_the_worker(self, skip_logs):
        _pipeline("cli_skip_log", transforms=[skip_odd()])
        result = invoke("cli_skip_log", "--no-input", "--dry-run")
        assert result.exit_code == 0, result.output
        [rec] = [r for r in skip_logs if getattr(r, "event", None) == "records_skipped"]
        assert rec.getMessage() == "skip_odd skipped 2 records ('odd id' x2)"
        assert rec.__dict__["transformation"] == "skip_odd"
        assert rec.__dict__["records_skipped"] == 2
        assert rec.__dict__["pipeline_name"] == "cli_skip_log"
        assert rec.__dict__["execution_id"]

    def test_a_declined_step_is_shown(self):
        _pipeline("cli_declined", transforms=[Upper(), DropAll()], declined=("drop_all",))
        result = invoke("cli_declined", "--no-input", "--dry-run")
        assert result.exit_code == 0, result.output
        assert "drop_all  not applied (should_apply_transformation declined it)" in result.output
        assert "this step emptied the batch" not in result.output

    def test_a_declined_step_in_json(self):
        _pipeline("cli_declined_json", transforms=[Upper(), DropAll()], declined=("drop_all",))
        result = invoke("cli_declined_json", "--no-input", "--dry-run", "--json")
        assert result.exit_code == 0, result.output
        payload = json.loads(result.stdout)
        assert payload["records_out"] == 3
        [batch] = payload["batches"]
        assert [(s["name"], s["mode"]) for s in batch["steps"]] == [
            ("upper_names", "sync"),
            ("drop_all", "skipped"),
        ]
        assert batch["steps"][1]["records_in"] == batch["steps"][1]["records_out"] == 3

    def test_skip_job_is_logged_and_reported(self, skip_logs):
        dest = _destination()
        _pipeline("cli_skip_job", transforms=[DropJob()], destination=dest)
        result = invoke("cli_skip_job", "--no-input")
        assert result.exit_code == 0, result.output
        assert "Job dropped by pipeline (SkipJob): not this one" in result.output
        assert "No records returned from source" not in result.output
        # The summary says so too, apart from the records skipped.
        assert "Test complete: 0 records processed, 1 job(s) dropped by SkipJob" in result.output
        dest.send_with_retry.assert_not_called()
        [rec] = [r for r in skip_logs if getattr(r, "event", None) == "job_dropped"]
        assert rec.__dict__["skip_reason"] == "not this one"
        assert rec.__dict__["pipeline_name"] == "cli_skip_job"

    def test_skip_job_in_json_and_logs_kept_off_stdout(self, monkeypatch):
        root = logging.getLogger("reflowfy")
        handlers: List[logging.Handler] = []

        def setup(service_name: str = "cli") -> None:
            # Built inside the run, as setup_logging does: sys.stdout is the runner's.
            handlers.append(logging.StreamHandler(sys.stdout))
            root.addHandler(handlers[0])

        monkeypatch.setattr(test_cmd, "setup_logging", setup)
        monkeypatch.setattr(root, "level", logging.INFO)
        try:
            _pipeline("cli_skip_job_json", transforms=[DropJob()])
            result = invoke("cli_skip_job_json", "--no-input", "--dry-run", "--json")
        finally:
            root.removeHandler(handlers[0])
        assert result.exit_code == 0, result.output
        assert "Job dropped by pipeline" not in result.stdout
        [batch] = json.loads(result.stdout)["batches"]
        assert batch["jobs_dropped"] == ["not this one"]

    def test_dry_run_sends_nothing(self):
        dest = _destination()
        _pipeline("cli_dry", destination=dest)
        result = invoke("cli_dry", "--no-input", "--dry-run")
        assert result.exit_code == 0, result.output
        assert "Dry run — skipped destination send" in result.output
        dest.send_with_retry.assert_not_called()
        dest.health_check.assert_not_called()

    def test_a_run_the_pipeline_refuses_is_not_made(self, monkeypatch):
        # /run answers it with a 422; here it was sent.
        dest = _destination()
        pipe = _pipeline("cli_refused", destination=dest)
        asked = []

        def refuse(params):
            asked.append(params)
            return ["to_day is before from_day", "no such shop: https://u:pa55@shop/[eu]"]

        monkeypatch.setattr(pipe, "validate_parameters", refuse)
        result = invoke("cli_refused", "--no-input")
        assert result.exit_code == 2, result.output
        assert "❌ to_day is before from_day" in result.output
        assert "https://u:***@shop/[eu]" in result.output
        assert len(asked) == 1
        dest.send_with_retry.assert_not_called()

        # A method that ends without `return errors` refuses nothing, as in a run.
        monkeypatch.setattr(pipe, "validate_parameters", lambda params: None)
        assert invoke("cli_refused", "--no-input", "--dry-run").exit_code == 0

        def fail(params):
            raise ConnectionError("no answer from the calendar")

        monkeypatch.setattr(pipe, "validate_parameters", fail)
        result = invoke("cli_refused", "--no-input")
        assert result.exit_code == 1, result.output
        assert "ConnectionError: no answer from the calendar" in result.output
        dest.send_with_retry.assert_not_called()

    def test_real_run_sends_each_job(self):
        dest = _destination()
        _pipeline("cli_send", destination=dest, batch_size=2)
        result = invoke("cli_send", "--no-input")
        assert result.exit_code == 0, result.output
        assert dest.send_with_retry.call_count == 2  # 3 records, 2 per job
        assert "Test complete: 3 records sent successfully" in result.output

    def test_failed_health_check_fails_the_run(self):
        dest = _destination()
        dest.health_check.return_value = False
        _pipeline("cli_unhealthy", destination=dest)
        result = invoke("cli_unhealthy", "--no-input", "--json")
        assert result.exit_code == 1
        payload = json.loads(result.stdout)
        assert payload["ok"] is False
        assert payload["batches"][0]["error"]["message"] == "Destination health check failed"
        dest.send_with_retry.assert_not_called()

    def test_step_that_empties_the_batch_is_flagged(self):
        _pipeline("cli_emptied", transforms=[DropAll()])
        result = invoke("cli_emptied", "--no-input", "--dry-run")
        assert result.exit_code == 0, result.output
        assert "this step emptied the batch" in result.output

    def test_transformation_failure_names_the_step_and_record(self):
        _pipeline("cli_tx_fail", transforms=[Upper(), Explode()])
        result = invoke("cli_tx_fail", "--no-input", "--dry-run")
        assert result.exit_code == 1
        out = result.output
        assert "Transformation #2 failed: explode_on_bob" in out
        # No record has the key, so none is named as the culprit (it may be missing from a
        # lookup table).
        assert "Failing record" not in out
        assert "no single record identified" in out
        assert "test_cli_test_command.py" in out  # "Where" points at user code
        assert "KeyError" in out
        assert "Test failed: 1 of 1 batch(es) errored" in out

    def test_transformation_failure_json(self):
        _pipeline("cli_tx_fail_json", transforms=[Explode()])
        result = invoke("cli_tx_fail_json", "--no-input", "--dry-run", "--json")
        assert result.exit_code == 1
        error = json.loads(result.stdout)["batches"][0]["error"]
        assert error["type"] == "TransformationError"
        assert error["transformation"] == "explode_on_bob"
        assert error["step_index"] == 0
        assert error["records_in"] == 3

    def test_source_failure_names_the_pipeline_step(self):
        _pipeline("cli_src_fail", source_error=ValueError("bad index"))
        result = invoke("cli_src_fail", "--no-input", "--dry-run")
        assert result.exit_code == 1
        assert "ValueError: bad index" in result.output
        assert "Test failed" in result.output

    def test_brackets_in_the_full_traceback_are_kept(self):
        # Rich read "[nope]" as a style tag: "No mapping found for  in order to sort on".
        _pipeline("cli_tb_brackets", source_error=ValueError("No mapping found for [nope]"))
        result = invoke("cli_tb_brackets", "--no-input", "--dry-run", "-vv")
        assert result.exit_code == 1
        traceback_part = result.output.split("--- full traceback ---", 1)[1]
        assert "No mapping found for [nope]" in traceback_part

    def test_a_failed_job_says_the_rest_of_the_plan_was_not_run(self):
        # bob's job (2 of 3) failed and carol's was silently never run.
        _pipeline("cli_not_run", transforms=[Explode()], batch_size=1)
        result = invoke("cli_not_run", "--no-input", "--dry-run")
        assert result.exit_code == 1
        assert "the plan's later jobs were not run" in " ".join(result.output.split())
        as_json = invoke("cli_not_run", "--no-input", "--dry-run", "--json")
        assert json.loads(as_json.stdout)["batches"][0]["jobs_not_run"] is True

    def test_a_failed_last_job_has_no_such_note(self):
        _pipeline("cli_last_fails", transforms=[Explode()], data=RECORDS[:2], batch_size=1)
        result = invoke("cli_last_fails", "--no-input", "--dry-run", "--json")
        assert result.exit_code == 1
        assert "jobs_not_run" not in json.loads(result.stdout)["batches"][0]

    def test_verbose_shows_params_timings_and_full_traceback(self):
        _pipeline("cli_verbose", transforms=[Upper(), Explode()])
        result = invoke("cli_verbose", "--no-input", "--dry-run", "-vv")
        assert result.exit_code == 1
        assert "runtime_params:" in result.output
        assert "pipeline_name = 'cli_verbose'" in result.output
        assert "ms" in result.output
        assert "--- full traceback ---" in result.output


class TestPushBatches:
    def test_records_are_previewed_one_job_at_a_time(self):
        dest = _destination()
        _push_keys_pipeline("cli_ids", dest)
        result = invoke("cli_ids", "--no-input", "-p", "records=1,2,3")
        assert result.exit_code == 0, result.output
        assert "3 record(s) in 2 job(s) (records_per_job=2)" in result.output
        assert "Job 1/2: 2 record(s)" in result.output
        assert "Job 2/2: 1 record(s)" in result.output
        assert dest.send_with_retry.call_count == 2

    def test_one_bad_batch_is_tolerated_without_fail_fast(self):
        _push_keys_pipeline("cli_ids_partial", _destination(), bad_id="1")
        result = invoke("cli_ids_partial", "--no-input", "-p", "records=1,2,3")
        assert result.exit_code == 0, result.output
        assert "cannot resolve id 1" in result.output
        assert "Finished with failures" in result.output
        assert "from 1 of 2 batch(es)" in result.output

    def test_fail_fast_stops_and_exits_non_zero(self):
        _push_keys_pipeline("cli_ids_fast", _destination(), bad_id="3")
        result = invoke(
            "cli_ids_fast", "--no-input", "--dry-run", "--fail-fast", "-p", "records=1,2,3,4,5"
        )
        assert result.exit_code == 1
        assert "Job 2/3" in result.output
        assert "Job 3/3" not in result.output

    def test_json_partial_failure_exits_zero_but_reports_not_ok(self):
        _push_keys_pipeline("cli_ids_json", _destination(), bad_id="1")
        result = invoke("cli_ids_json", "--no-input", "--json", "-p", "records=1,2,3")
        assert result.exit_code == 0, result.output
        payload = json.loads(result.stdout)
        assert payload["ok"] is False
        assert [b["ok"] for b in payload["batches"]] == [False, True]

    def test_every_job_failing_exits_one_in_text_and_json(self):
        # A push run whose every job failed processed nothing: not a partial success.
        _push_keys_pipeline("cli_ids_all_bad", _destination(), all_bad=True)
        result = invoke("cli_ids_all_bad", "--no-input", "-p", "records=1,2,3")
        assert result.exit_code == 1, result.output
        assert "Job 2/2" in result.output
        as_json = invoke("cli_ids_all_bad", "--no-input", "--json", "-p", "records=1,2,3")
        assert as_json.exit_code == 1, as_json.output
        payload = json.loads(as_json.stdout)
        assert payload["ok"] is False
        assert [b["ok"] for b in payload["batches"]] == [False, False]

    def test_a_limit_below_the_pushed_records_is_a_warning(self):
        _push_keys_pipeline("cli_ids_limited", _destination())
        result = invoke("cli_ids_limited", "--no-input", "-l", "2", "-p", "records=1,2,3,4,5")
        assert result.exit_code == 0, result.output
        assert "previewing the first 2 of 5 pushed records; production runs all 5" in (
            " ".join(result.output.split())
        )
        assert "2 record(s) in 1 job(s)" in result.output

    @pytest.mark.parametrize(
        "text, reason, at",
        [
            ('[{"id":1},{"id"', "Expecting ':' delimiter", 16),
            ('{"id":1', "Expecting ',' delimiter", 8),
        ],
    )
    def test_broken_json_says_where_it_breaks(self, text, reason, at):
        # It said "must be array, got str", which did not say the JSON was broken.
        _push_keys_pipeline("cli_ids_broken", _destination())
        result = invoke("cli_ids_broken", "--no-input", "-p", f"records={text}")
        assert result.exit_code == 2
        output = " ".join(result.output.split())
        assert f"--param records: not valid JSON ({reason} at character {at})" in output

    def test_one_json_object_is_refused_not_wrapped(self):
        # It became a one-record list; /run and reflowfy.testing refuse a dict.
        _push_keys_pipeline("cli_ids_object", _destination())
        result = invoke("cli_ids_object", "--no-input", "--dry-run", "-p", 'records={"id": 1}')
        assert result.exit_code == 2
        assert "one JSON object, but records is a list" in " ".join(result.output.split())

    @pytest.mark.parametrize(
        "raw, problem",
        [
            (
                "{bad",
                "not valid JSON (Expecting property name enclosed in double quotes at character 2)",
            ),
            ('{"a": 1', "not valid JSON (Expecting ',' delimiter at character 8)"),
            ('{"a": 1}', None),
        ],
    )
    def test_a_broken_json_object_param_says_where_it_breaks(self, raw: str, problem: Any):
        # It said "must be object, got '{bad'"; a list param already named the break.
        from reflowfy.core.abstract_pipeline import PipelineParameter
        from reflowfy.cli.commands.preview_inputs import _type_problem

        param = PipelineParameter(name="opts", param_type=dict, required=True)
        assert _type_problem(param, raw, param.coerce(raw)) == problem

    def test_text_that_parses_is_not_called_broken(self):
        from reflowfy.cli.commands.preview_inputs import _broken_list

        assert _broken_list("[1]") == "not a list"

    def test_no_records(self):
        _push_keys_pipeline("cli_ids_none", _destination())
        result = invoke("cli_ids_none", "--no-input", "-p", "records=")
        assert result.exit_code == 2
        assert "--param records: empty value for an array parameter" in result.output

    def test_one_failed_job_of_one_fails_the_run(self):
        """Nothing partial about a run of one job: it fails without --fail-fast."""
        _push_keys_pipeline("cli_ids_single", _destination(), bad_id="1")
        result = invoke("cli_ids_single", "--no-input", "-p", "records=1")
        assert result.exit_code == 1
        assert "cannot resolve id 1" in result.output


class PrintsRecords(BaseTransformation):
    name = "prints_records"

    def apply(self, records: Any, runtime_params: Dict[str, Any]) -> Any:
        print("a print() in a step")
        return records


class TestJsonStdoutIsOnlyTheReport:
    def test_what_the_pipeline_prints_goes_to_stderr(self):
        _pipeline("cli_json_prints", transforms=[PrintsRecords()])
        result = invoke("cli_json_prints", "--no-input", "--dry-run", "--json", "--limit", "2")
        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout)["pipeline"] == "cli_json_prints"
        assert "a print() in a step" in result.stderr

    def test_stdout_is_restored_after_the_command(self):
        import sys

        before = sys.stdout
        _pipeline("cli_json_restore")
        assert invoke("cli_json_restore", "--no-input", "--dry-run", "--json").exit_code == 0
        assert sys.stdout is before


class TestOptionalBoolPrompt:
    def _flag_pipeline(self, name: str) -> None:
        class FlagParams(RuntimeParams, total=False):
            loud: NotRequired[bool]

        _pipeline(name, params_type=FlagParams)

    def test_enter_leaves_it_unset(self):
        self._flag_pipeline("cli_bool_enter")
        result = invoke("cli_bool_enter", "--dry-run", input="\n")
        assert result.exit_code == 0, result.output
        assert "Params: {}" in result.output

    def test_an_answer_sets_it_and_a_wrong_one_asks_again(self):
        self._flag_pipeline("cli_bool_answer")
        result = invoke("cli_bool_answer", "--dry-run", input="maybe\nn\n")
        assert result.exit_code == 0, result.output
        assert "Please enter y or n" in result.output
        assert "Params: {'loud': False}" in result.output

    def test_a_flag_that_is_not_a_boolean_is_a_usage_error(self):
        self._flag_pipeline("cli_bool_flag")
        result = invoke("cli_bool_flag", "--no-input", "-p", "loud=maybe")
        assert result.exit_code == 2


# ---------------------------------------------------------------------------
# Helpers used by the renderers
# ---------------------------------------------------------------------------


class TestHelpers:
    def test_summarize_truncates_below_vv(self):
        """-v does not print records, so it no longer dumps a mock source's config."""
        long = "x" * 500
        short = report_mod.summarize(long, verbose=0)
        assert len(short) < 300
        assert "-vv for full" in short
        assert "-vv for full" in report_mod.summarize(long, verbose=1)
        assert report_mod.summarize(long, verbose=2) == repr(long)

    def test_summarize_escapes_markup(self):
        from rich.markup import escape

        assert report_mod.summarize("[bold]x[/bold]", verbose=0) == escape(repr("[bold]x[/bold]"))
        cut = report_mod.summarize("[red]" * 100, verbose=0)
        assert cut.startswith(escape(repr("[red]" * 100)[: report_mod.REPR_BUDGET]))
        with console.capture() as captured:
            console.print(report_mod.summarize("[bold]x[/bold]", verbose=2))
        assert "'[bold]x[/bold]'" in captured.get()

    def test_a_define_jobs_generator_is_named_not_shown_by_address(self):
        class Plan:
            def define_jobs(self):
                yield 1

        line = report_mod.summarize(Plan().define_jobs(), verbose=0)
        assert line.startswith("jobs planned by ") and line.endswith("Plan.define_jobs")
        assert "0x" not in line

    def test_root_cause_keeps_a_destination_error(self):
        """Its message names the record's position; httpx's error under it has the URL."""
        import httpx

        from reflowfy.core.exceptions import DestinationError

        request = httpx.Request("GET", "https://api.example/users/user-42")
        inner = httpx.HTTPStatusError(
            "Client error for url 'https://api.example/users/user-42'",
            request=request,
            response=httpx.Response(404, request=request),
        )
        err = DestinationError("api", "record 2 of 3: HTTP 404 Not Found", original_error=inner)
        assert report_mod.root_cause(err) is err
        wrapped = PipelineError("send failed", original_error=err)
        assert report_mod.root_cause(wrapped) is err

    def test_describe_error_includes_wrapped_cause(self):
        err = PipelineError("step failed", original_error=ValueError("root"))
        info = report_mod.describe_error(err)
        assert info["type"] == "PipelineError"
        assert info["cause"] == "ValueError: root"
        assert report_mod.root_cause(err).args == ("root",)

    def test_user_frames_without_traceback_is_empty(self):
        assert report_mod.user_frames(ValueError("no tb")) == []

    def test_an_error_no_line_of_the_user_raised_has_no_where(self):
        # Every frame is hidden, as when a broker is down: asyncio's lines were shown as the place.
        try:
            json.loads("{")
        except ValueError as exc:
            error = exc.with_traceback(exc.__traceback__.tb_next)
        assert report_mod.user_frames(error) == []
        with report_mod.console.capture() as capture:
            report_mod.render_failure(error, report_mod.TestOptions())
        assert "Where" not in capture.get()
        assert "(-vv for the full traceback)" in capture.get()
        with report_mod.console.capture() as capture:
            report_mod.render_failure(error, report_mod.TestOptions(verbose=2))
        assert "decoder.py" in capture.get() and "-vv" not in capture.get()

    def test_user_frames_leave_out_the_standard_library(self):
        import copy

        class Boom:
            def __deepcopy__(self, memo):
                raise ValueError("in user code")

        try:
            copy.deepcopy(Boom())
        except ValueError as exc:
            names = [frame.name for frame in report_mod.user_frames(exc)]
        # copy.deepcopy (stdlib) ran between this test and the user's method.
        assert names == ["test_user_frames_leave_out_the_standard_library", "__deepcopy__"]


# ---------------------------------------------------------------------------
# The picker for choices (reflowfy/cli/select.py), wired into the prompts
# ---------------------------------------------------------------------------


class TestChoicePicker:
    @pytest.fixture
    def picks(self, monkeypatch):
        """A terminal, and a picker that answers with what the test queued."""
        from reflowfy.cli.commands import preview_inputs

        asked: List[Dict[str, Any]] = []
        answers: List[Any] = []

        def fake_select(title: str, options: Any, **kwargs: Any) -> Any:
            asked.append({"title": title, "options": list(options), **kwargs})
            return answers.pop(0)

        monkeypatch.setattr(preview_inputs, "interactive", lambda: True)
        monkeypatch.setattr(preview_inputs, "select", fake_select)
        return asked, answers

    def _params(self, name: str, hint: Any) -> None:
        class PickParams(RuntimeParams, total=False):
            env: hint  # type: ignore[valid-type]
            limit: Annotated[NotRequired[int], Param(default=5)]

        _pipeline(name, params_type=PickParams)

    def test_a_choice_param_is_picked_not_typed(self, picks):
        asked, answers = picks
        self._params(
            "cli_pick_env",
            Annotated[NotRequired[Literal["dev", "staging", "prod"]], Param(default="dev")],
        )
        answers.append("prod")
        result = invoke("cli_pick_env", "--dry-run", input="\n")  # Enter for `limit`
        assert result.exit_code == 0, result.output
        (call,) = asked  # `limit` has no choices: typed as before
        assert call["options"] == ["dev", "staging", "prod"]
        assert call["default"] == "dev" and call["allow_unset"] is False
        assert "env = 'prod'" in result.output
        assert "'env': 'prod'" in result.output

    def test_optional_without_default_offers_leave_unset(self, picks):
        from reflowfy.cli.select import UNSET

        asked, answers = picks
        self._params("cli_pick_unset", NotRequired[Literal["a", "b"]])
        answers.append(UNSET)
        result = invoke("cli_pick_unset", "--dry-run", input="\n")
        assert result.exit_code == 0, result.output
        assert asked[0]["allow_unset"] is True and asked[0]["default"] is UNSET
        assert "'env'" not in result.output

    def test_required_has_no_unset_row(self, picks):
        asked, answers = picks
        self._params("cli_pick_req", Required[Literal[1, 2, 3]])
        answers.append(2)
        result = invoke("cli_pick_req", "--dry-run", input="\n")
        assert result.exit_code == 0, result.output
        assert asked[0]["allow_unset"] is False
        assert "'env': 2" in result.output

    def test_flags_and_no_input_never_open_it(self, picks):
        asked, _ = picks
        self._params("cli_pick_flag", Annotated[NotRequired[Literal["a", "b"]], Param(default="a")])
        assert invoke("cli_pick_flag", "--dry-run", "-p", "env=b", input="\n").exit_code == 0
        assert invoke("cli_pick_flag", "--dry-run", "--no-input").exit_code == 0
        assert asked == []

    def test_several_pipelines_in_a_file_are_picked(self, picks, tmp_path):
        asked, answers = picks
        _two_pipelines_file(tmp_path / "several.py", "cli_menu_one", "cli_menu_two")
        answers.append("cli_menu_two")
        result = invoke("several.py", "--dry-run")
        assert result.exit_code == 0, result.output
        assert asked[0]["options"] == ["cli_menu_one", "cli_menu_two"]
        assert "Testing cli_menu_two" in result.output
        assert "Select pipeline number" not in result.output


class TestTypedChoiceByNumber:
    """Not a terminal: the typed prompt also takes a row number."""

    def _params(self, name: str, hint: Any) -> None:
        class NumberParams(RuntimeParams, total=False):
            env: hint  # type: ignore[valid-type]

        _pipeline(name, params_type=NumberParams)

    def test_a_number_picks_that_row(self):
        self._params("cli_num_env", Required[Literal["dev", "staging", "prod"]])
        result = invoke("cli_num_env", "--dry-run", input="2\n")
        assert result.exit_code == 0, result.output
        assert "'env': 'staging'" in result.output

    def test_a_number_out_of_range_is_asked_again(self):
        self._params("cli_num_range", Required[Literal["dev", "prod"]])
        result = invoke("cli_num_range", "--dry-run", input="9\nprod\n")
        assert result.exit_code == 0, result.output
        assert "Invalid value for env: '9'" in result.output
        assert "'env': 'prod'" in result.output

    def test_a_number_that_is_a_choice_means_itself(self):
        self._params("cli_num_ints", Required[Literal[3, 1, 2]])
        result = invoke("cli_num_ints", "--dry-run", input="1\n")
        assert result.exit_code == 0, result.output
        assert "'env': 1" in result.output

    def test_a_number_picks_a_non_string_choice(self):
        self._params("cli_num_bools", Required[Literal[10, 20]])
        result = invoke("cli_num_bools", "--dry-run", input="2\n")
        assert result.exit_code == 0, result.output
        assert "'env': 20" in result.output


# ---------------------------------------------------------------------------
# A broken project fails the command (preview_inputs.check_project)
# ---------------------------------------------------------------------------


class _Collect(logging.Handler):
    """Keeps every record it is given."""

    def __init__(self) -> None:
        super().__init__()
        self.records: List[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


class _MarkupRecorder:
    """Stands in for the console: keeps the markup each print was given."""

    def __init__(self) -> None:
        self.lines: List[str] = []

    def print(self, *args: Any, **kwargs: Any) -> None:
        self.lines.append(" ".join(str(a) for a in args))


def _define_two_pipelines_named(name: str) -> None:
    """Two classes, in one module, that both claim ``name``."""

    class First(AbstractPipeline[RuntimeParams]):
        def define_source(self, runtime_params: Any) -> Any:
            return MockSource(data=[{"id": 1}])

        def define_transformations(self, records: Any, runtime_params: Any) -> Any:
            return []

        def define_destination(self, records: Any, runtime_params: Any) -> Any:
            return _destination()

    types.new_class("First", (First,), {}, lambda ns: ns.update({"name": name}))
    types.new_class("Second", (First,), {}, lambda ns: ns.update({"name": name}))


class TestProjectProblems:
    def test_a_file_that_failed_to_import_fails_the_command(self, monkeypatch):
        from reflowfy.core import pipeline_discovery

        monkeypatch.setitem(
            pipeline_discovery._load_failures,
            "/proj/src/pipelines/broken.py",
            "SyntaxError: invalid syntax (broken.py, line 3)",
        )
        dest = _destination()
        _pipeline("cli_healthy_but_project_broken", destination=dest)
        result = invoke("cli_healthy_but_project_broken", "--no-input")
        assert result.exit_code == 1, result.output
        assert (
            "❌ /proj/src/pipelines/broken.py failed to load: "
            "SyntaxError: invalid syntax (broken.py, line 3)" in result.output
        )
        assert "`reflowfy validate` lists every problem" in result.output
        assert "Fetched" not in result.output
        dest.send_with_retry.assert_not_called()

    def test_a_file_path_target_is_checked_too(self, monkeypatch, tmp_path):
        from reflowfy.core import pipeline_discovery

        monkeypatch.setitem(
            pipeline_discovery._load_failures, "/proj/src/sources/s.py", "ImportError: no x"
        )
        path = tmp_path / "one.py"
        _two_pipelines_file(path, "cli_path_checked_a", "cli_path_checked_b")
        result = invoke(str(path), "--no-input")
        assert result.exit_code == 1, result.output
        assert "/proj/src/sources/s.py failed to load: ImportError: no x" in result.output
        assert "pipelines in that file" not in result.output

    def test_two_classes_with_one_name_fail_the_command(self):
        registry_log = logging.getLogger("reflowfy.core.registry")
        handler = _Collect()
        registry_log.addHandler(handler)
        try:
            _define_two_pipelines_named("cli_dup_name")
        finally:
            registry_log.removeHandler(handler)
        [conflict] = [
            r for r in handler.records if getattr(r, "event", None) == "pipeline_name_conflict"
        ]
        assert conflict.levelno == logging.ERROR
        assert len(conflict.__dict__["classes"]) == 2

        result = invoke("cli_dup_name", "--no-input", "--dry-run")
        assert result.exit_code == 1, result.output
        out = " ".join(result.output.split())
        assert "❌ Pipeline name 'cli_dup_name' is used by 2 classes:" in out
        assert "First, " in out and "Second — rename one" in out
        assert "Fetched" not in out

    def test_a_pipeline_that_failed_to_register_is_only_a_warning(self):
        pipeline_registry.record_failure("cli_needs_es", ValueError("ES_URL is not set"))
        _pipeline("cli_runs_anyway")
        result = invoke("cli_runs_anyway", "--no-input", "--dry-run")
        assert result.exit_code == 0, result.output
        assert (
            "⚠️  Pipeline 'cli_needs_es' failed to register: ValueError: ES_URL is not set"
            in result.output
        )
        assert "Fetched 3 records" in result.output

    def test_problems_are_red_and_a_registration_failure_yellow(self, monkeypatch):
        import typer

        from reflowfy.cli.commands import preview_inputs
        from reflowfy.core import pipeline_discovery

        recorder = _MarkupRecorder()
        monkeypatch.setattr(preview_inputs, "console", recorder)
        # Only this test's failure: other modules' test pipelines fail to register too.
        monkeypatch.setattr(pipeline_registry, "_failures", {})
        monkeypatch.setattr(pipeline_discovery, "_load_failures", {})
        pipeline_registry.record_failure("cli_color_failure", ValueError("no URL"))

        preview_inputs.check_project()  # a registration failure alone: no exit
        assert recorder.lines == [
            "[yellow]⚠️  Pipeline 'cli_color_failure' failed to register: "
            "ValueError: no URL[/yellow]"
        ]

        recorder.lines.clear()
        monkeypatch.setitem(pipeline_discovery._load_failures, "/p/x.py", "NameError: y")
        with pytest.raises(typer.Exit) as exited:
            preview_inputs.check_project()
        assert exited.value.exit_code == 1
        assert recorder.lines[0] == "[red]❌ /p/x.py failed to load: NameError: y[/red]"
        assert recorder.lines[1].startswith("[yellow]⚠️  Pipeline 'cli_color_failure'")
        assert recorder.lines[2].startswith("[red]Fix the project first")


# ---------------------------------------------------------------------------
# What the report says
# ---------------------------------------------------------------------------


class _Row(TypedDict):
    id: int
    name: str


class BracketsInMessage(BaseTransformation):
    name = "brackets_in_message"

    def apply(self, records: Any, runtime_params: Dict[str, Any]) -> Any:
        raise ValueError("return [records] from apply")


@destination(per_record=True)
def cli_route_fails(record: Any, runtime_params: Any) -> Any:
    raise ValueError("no region for [eu-west]")


class TestOutputAccuracy:
    def test_discovery_progress_is_hidden_unless_verbose(self, monkeypatch):
        discovery_log = logging.getLogger("reflowfy.core.pipeline_discovery")
        before = discovery_log.level
        logging.getLogger("reflowfy").setLevel(logging.DEBUG)  # restored by the conftest
        handler = _Collect()

        def discover(*args: Any, **kwargs: Any) -> int:
            discovery_log.info("Discovering components...")
            discovery_log.warning("Failed to load pipeline broken.py")
            return 1

        monkeypatch.setattr(
            "reflowfy.core.pipeline_discovery.discover_and_load_pipelines", discover
        )
        _pipeline("cli_quiet_discovery")
        discovery_log.addHandler(handler)
        try:
            quiet = invoke("cli_quiet_discovery", "--no-input", "--dry-run")
            quiet_lines = [r.getMessage() for r in handler.records]
            handler.records.clear()
            loud = invoke("cli_quiet_discovery", "--no-input", "--dry-run", "-v")
            loud_lines = [r.getMessage() for r in handler.records]
        finally:
            discovery_log.removeHandler(handler)

        assert quiet.exit_code == 0, quiet.output
        assert loud.exit_code == 0, loud.output
        assert quiet_lines == []  # check_project prints a file that failed, in one line
        assert loud_lines == ["Discovering components...", "Failed to load pipeline broken.py"]
        assert discovery_log.level == before  # put back when the command closes

    def test_the_summary_names_each_step_that_skipped(self):
        from reflowfy.core.types import TypedRecord

        def define_source(self: Any, runtime_params: Any) -> Any:
            rows = [{"id": 1, "name": "a"}, {"id": "two", "name": "b"}, {"id": 4, "name": "d"}]
            return MockSource(data=rows, batch_size=10)

        def define_transformations(self: Any, records: Any, runtime_params: Any) -> Any:
            return [skip_odd()]

        def define_destination(self: Any, records: Any, runtime_params: Any) -> Any:
            return _destination()

        ns: Dict[str, Any] = {
            "name": "cli_typed_skips",
            "record_type": TypedRecord[_Row],
            "on_invalid_record": "skip",
            "define_source": define_source,
            "define_transformations": define_transformations,
            "define_destination": define_destination,
        }
        types.new_class("_Typed", (AbstractPipeline[RuntimeParams],), {}, lambda n: n.update(ns))

        result = invoke("cli_typed_skips", "--no-input", "--dry-run")
        assert result.exit_code == 0, result.output
        assert (
            "Test complete: 1 records processed, 2 skipped (record_type: 1, skip_odd: 1)"
            in result.output
        )
        assert "SkipRecord" not in result.output

    def test_json_batches_count_records_sent_and_say_tree_ok(self):
        dest = _destination()
        _pipeline("cli_json_sent", destination=dest, batch_size=2)
        result = invoke("cli_json_sent", "--no-input", "--json")
        assert result.exit_code == 0, result.output
        [batch] = json.loads(result.stdout)["batches"]
        assert batch["jobs"] == 2
        assert batch["sent_count"] == 2  # sends, one per job
        assert batch["records_sent"] == 3  # records
        assert batch["ok"] is True and batch["tree_ok"] is True

        dry = invoke("cli_json_sent", "--no-input", "--json", "--dry-run")
        [dry_batch] = json.loads(dry.stdout)["batches"]
        assert (dry_batch["sent_count"], dry_batch["records_sent"]) == (0, 0)

    def test_a_failing_route_names_the_destination_and_its_cause(self):
        _pipeline("cli_route_fail", destination=cli_route_fails)
        result = invoke("cli_route_fail", "--no-input", "--dry-run")
        assert result.exit_code == 1, result.output
        out = result.output
        header = out.index("❌ Destination route failed")
        error = out.index(
            "RecordDestinationError: record_destination 'cli_route_fails' failed on "
            "record 1 of 3: ValueError"
        )
        caused = out.index("caused by")
        cause = out.index("ValueError: no region for [eu-west]")  # brackets printed as is
        assert header < error < caused < cause

    def test_user_text_with_brackets_is_printed_literally(self):
        _pipeline("cli_brackets", transforms=[BracketsInMessage()])
        result = invoke("cli_brackets", "--no-input", "--dry-run")
        assert result.exit_code == 1, result.output
        assert "ValueError: return [records] from apply" in result.output
        # The "Where" line of the user's code, brackets and all.
        assert 'raise ValueError("return [records] from apply")' in result.output

        _pipeline("cli_bracket_records", data=[{"id": 1, "name": "[bold]x[/bold]"}])
        records = invoke("cli_bracket_records", "--no-input", "--dry-run")
        assert records.exit_code == 0, records.output
        assert '"name": "[bold]x[/bold]"' in records.output

    def test_a_destination_error_is_shown_without_the_library_error_under_it(self):
        import httpx

        from reflowfy.core.exceptions import DestinationError

        request = httpx.Request("GET", "https://api.example/users/user-42")
        inner = httpx.HTTPStatusError(
            "Client error for url 'https://api.example/users/user-42'",
            request=request,
            response=httpx.Response(404, request=request),
        )
        dest = _destination()
        dest.send_with_retry.side_effect = DestinationError(
            "api", "record 2 of 3: HTTP 404 Not Found", original_error=inner
        )
        _pipeline("cli_dest_error", destination=dest)
        result = invoke("cli_dest_error", "--no-input")
        assert result.exit_code == 1, result.output
        assert "DestinationError: Destination 'api' error: record 2 of 3: HTTP 404" in result.output
        assert "user-42" not in result.output

    def test_a_long_source_is_shown_in_full_only_at_vv(self):
        rows = [{"id": i, "name": f"name-{i}"} for i in range(30)]
        _pipeline("cli_long_source", data=rows, batch_size=100)
        v = invoke("cli_long_source", "--no-input", "--dry-run", "-v")
        assert v.exit_code == 0, v.output
        assert "-vv for full" in v.output
        assert "name-29" not in v.output.split("Source:")[1].split("\n")[0]
        vv = invoke("cli_long_source", "--no-input", "--dry-run", "-vv")
        assert vv.exit_code == 0, vv.output
        assert "-vv for full" not in vv.output


class TestOptionalDestinationFailures:
    """An optional fan_out destination that failed ended "sent successfully"."""

    def test_the_report_says_which_optional_destination_failed(self):
        from reflowfy.core.exceptions import PermanentDestinationError
        from reflowfy.destinations.base import BaseDestination
        from reflowfy.destinations.fan_out import fan_out

        class _Down(BaseDestination):
            async def send(self, records, metadata=None):
                raise PermanentDestinationError("down", "HTTP 400 Bad Request")

            async def health_check(self):
                return True

        class _Up(BaseDestination):
            async def send(self, records, metadata=None):
                return None

            async def health_check(self):
                return True

        down = _Down({"name": "down"})
        _pipeline(
            "cli_optional_fail", destination=fan_out(_Up({"name": "up"}), down, optional=[down])
        )

        result = invoke("cli_optional_fail", "--no-input")
        assert result.exit_code == 0, result.output
        assert "1 optional destination(s) failed" in result.output
        assert "sent successfully" not in result.output
        assert "records sent, but 1 optional destination(s) failed" in result.output

        payload = json.loads(invoke("cli_optional_fail", "--no-input", "--json").stdout)
        assert payload["batches"][0]["destinations_failed_optional"] == 1


class TestErrorsQuoteNoPassword:
    URL = "postgresql://bob:hunter2@db/x"

    @pytest.fixture(autouse=True)
    def failing(self, monkeypatch):
        def refuse(*args: Any, **kwargs: Any) -> Any:
            raise ValueError(f"cannot use {self.URL}")

        for name in ("cli_quotes_json", "cli_quotes_screen"):
            _pipeline(name)
            monkeypatch.setattr(pipeline_registry.get(name), "define_source", refuse)
        yield
        sys.modules.pop("test_pipeline_module", None)  # a file loaded by its path

    def test_in_the_json_report(self):
        result = invoke("cli_quotes_json", "--no-input", "--json")

        assert result.exit_code == 1
        assert "cannot use postgresql://bob:***@db/x" in result.stdout
        assert "hunter2" not in result.output

    def test_on_the_screen_with_the_full_traceback(self):
        result = invoke("cli_quotes_screen", "--no-input", "-vv")

        assert result.exit_code == 1
        assert "full traceback" in result.output
        assert "cannot use postgresql://bob:***@db/x" in result.output
        assert "hunter2" not in result.output

    def test_of_a_file_that_fails_to_import(self, tmp_path):
        path = tmp_path / "broken.py"
        path.write_text(f"raise RuntimeError('[db] {self.URL}')\n")
        result = invoke(str(path), "--no-input")

        assert "[db] postgresql://bob:***@db/x" in result.output
        assert "hunter2" not in result.output

    def test_in_the_line_of_code_that_failed(self, tmp_path):
        path = tmp_path / "inline.py"
        path.write_text(textwrap.dedent(f"""
            from reflowfy import AbstractPipeline

            class Inline(AbstractPipeline):
                name = "cli_quotes_inline"

                def define_source(self, runtime_params):
                    raise ValueError("cannot use {self.URL}")

                def define_transformations(self, records, runtime_params):
                    return []

                def define_destination(self, records, runtime_params):
                    return None
            """))
        result = invoke(str(path), "--no-input")

        assert 'raise ValueError("cannot use postgresql://bob:***@db/x")' in result.output
        assert "hunter2" not in result.output

    def test_in_a_project_file_that_fails(self):
        assert failure_reason(ValueError(self.URL)) == "ValueError: postgresql://bob:***@db/x"

    @pytest.mark.parametrize("flags", [(), ("--json",)])
    def test_in_the_reason_a_job_was_dropped(self, monkeypatch, flags):
        def drop(*args: Any, **kwargs: Any) -> Any:
            raise SkipJob(f"nothing at {self.URL}")

        pipe = _pipeline("cli_quotes_drop")
        monkeypatch.setattr(pipe, "define_transformations", drop)
        result = invoke("cli_quotes_drop", "--no-input", *flags)

        assert "nothing at postgresql://bob:***@db/x" in result.output
        assert "hunter2" not in result.output

    def test_of_parameters_that_cannot_be_declared(self, monkeypatch):
        def refuse() -> Any:
            raise ValueError(f"no choices from {self.URL}")

        monkeypatch.setattr(_pipeline("cli_quotes_params"), "define_parameters", refuse)
        result = invoke("cli_quotes_params", "--no-input")

        assert result.exit_code == 1
        assert isinstance(result.exception, SystemExit)  # not the author's error, uncaught
        assert "no choices from postgresql://bob:***@db/x" in result.output

    def test_in_a_replay_that_fails(self, monkeypatch, tmp_path):
        path = str(tmp_path / "f.json")
        pipe = _pipeline("cli_quotes_replay", destination=console_destination())
        why = "late"

        def drop(*args: Any, **kwargs: Any) -> Any:
            raise SkipJob(f"{why} {self.URL}")

        monkeypatch.setattr(type(pipe), "define_destination", drop)
        assert invoke("cli_quotes_replay", "--no-input", "--save-fixture", path).exit_code == 0
        # As an earlier release saved it.
        saved = Path(path)
        saved.write_text(saved.read_text().replace("bob:***@", "bob:hunter2@"))
        assert "Matches" in invoke("cli_quotes_replay", "--fixture", path).output

        why = "too late"
        differs = invoke("cli_quotes_replay", "--fixture", path)
        assert "too late postgresql://bob:***@db/x" in differs.output
        assert "hunter2" not in differs.output

        def refuse(*args: Any, **kwargs: Any) -> Any:
            raise ValueError(f"cannot use {self.URL}")

        for hook in ("define_transformations", "define_parameters"):
            monkeypatch.setattr(type(pipe), hook, refuse)
            result = invoke("cli_quotes_replay", "--fixture", path)

            assert result.exit_code == 1
            assert isinstance(result.exception, SystemExit)
            assert "cannot use postgresql://bob:***@db/x" in result.output

    def test_of_parameters_that_cannot_be_checked(self, monkeypatch, tmp_path):
        def refuse(*args: Any, **kwargs: Any) -> Any:
            raise RuntimeError(f"cannot ask {self.URL}")

        monkeypatch.setattr(_pipeline("cli_quotes_check"), "validate_parameters", refuse)
        path = str(tmp_path / "f.json")
        result = invoke("cli_quotes_check", "--no-input", "--save-fixture", path)

        assert result.exit_code == 1
        assert isinstance(result.exception, SystemExit)
        assert "cannot ask postgresql://bob:***@db/x" in result.output

    def test_a_record_is_shown_as_it_is_sent(self):
        _pipeline("cli_url_record", data=[{"link": "https://shop/redeem?code=AAA"}])

        assert "redeem?code=AAA" in invoke("cli_url_record", "--no-input").output

    def test_what_the_database_says_of_the_statement_stays(self):
        # Unlike in a log: the line that failed is what the author is looking for.
        said = 'syntax error at or near "FORM"\nLINE 1: SELECT * FORM orders'
        assert report_mod.describe_error(ValueError(said))["message"] == said


class TestFixtureNames:
    """``--save-fixture eu`` / ``--fixture eu``: a name, kept where the pipeline is."""

    @pytest.fixture(autouse=True)
    def project(self, tmp_path, monkeypatch):
        monkeypatch.setenv("PIPELINE_MODULE", "pipelines")
        root = tmp_path / "proj"
        (root / "src" / "pipelines" / "sales").mkdir(parents=True)
        monkeypatch.chdir(root)
        return root

    def _nested(self, name: str, module: str = "pipelines.sales.some_file") -> None:
        type(_pipeline(name, destination=console_destination())).__module__ = module

    def test_a_name_goes_where_the_pipeline_is(self, project, monkeypatch):
        self._nested("cli_named")
        monkeypatch.chdir(project / "src")

        saved = invoke("cli_named", "--no-input", "--save-fixture", "eu.v2")

        assert saved.exit_code == 0, saved.output
        assert (project / "tests/fixtures/sales/cli_named/eu.v2.json").is_file()
        monkeypatch.chdir(project)
        assert "Matches" in invoke("cli_named", "--fixture", "eu.v2").output

    def test_a_pipeline_at_the_top_has_no_folder(self, project):
        self._nested("cli_top", module="pipelines.some_file")
        saved = invoke("cli_top", "--no-input", "--save-fixture", "eu")
        assert saved.exit_code == 0, saved.output
        assert (project / "tests/fixtures/cli_top/eu.json").is_file()

    @pytest.mark.parametrize("path", ["./eu", "eu.json", "own/eu"])
    def test_a_path_is_used_as_it_is(self, project, path):
        self._nested("cli_pathed")
        assert invoke("cli_pathed", "--no-input", "--save-fixture", path).exit_code == 0
        assert (project / path).is_file()

    @pytest.mark.parametrize("name", ["", "..", "a b", "-x"])
    def test_what_is_no_name_is_refused(self, project, name):
        self._nested("cli_misnamed")
        result = invoke("cli_misnamed", "--no-input", f"--save-fixture={name}")
        assert result.exit_code == 2 and "is not a fixture name" in result.output
        assert not (project / "tests").exists()

    @pytest.mark.parametrize(
        ("name", "module"), [("build", "pipelines.x"), ("cli_unseen", "pipelines.a.dist.x")]
    )
    def test_a_name_pytest_would_not_find_is_refused(self, project, name, module):
        """pytest looks in no folder called build or dist: saved there, nothing would run it."""
        self._nested(name, module=module)
        result = invoke(name, "--no-input", "--save-fixture", "eu")
        assert result.exit_code == 2 and "pytest does not look in folders" in result.output
        assert not (project / "tests").exists()

    def test_a_name_needs_the_project(self, project, monkeypatch):
        """In src/pipelines the pipeline's folder is not known: no second tests/ is made."""
        self._nested("cli_lost")
        monkeypatch.chdir(project / "src" / "pipelines")
        result = invoke("cli_lost", "--no-input", "--save-fixture", "eu")
        assert result.exit_code == 1 and "not the root" in result.output
        assert not list(project.rglob("*.json"))
