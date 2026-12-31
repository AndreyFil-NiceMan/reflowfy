"""``reflowfy test`` inputs: finding the pipeline and collecting its parameters."""

import copy
import re
import sys
import importlib.util
import json
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, Iterable, List, NoReturn, Optional, Sequence, Tuple

import typer
from rich.markup import escape

if TYPE_CHECKING:  # Runtime imports stay lazy — these are only for annotations.
    from reflowfy.core.abstract_pipeline import AbstractPipeline
from reflowfy.core.literal import literal_params
from reflowfy.core.moments import plain_moments, typed_moment, zone_named
from reflowfy.cli.select import UNSET, interactive, label, select
from reflowfy.cli.project import components_dir, not_in_project, project_root
from reflowfy.cli.utils import console, error_text, masked_value
from reflowfy.execution.job_runner import preview_runtime_params


def _is_json_object(text: object) -> bool:
    """True for text that parses as one JSON object (``{"id": 1}``)."""
    try:
        return isinstance(json.loads(str(text)), dict)
    except ValueError:
        return False


def did_you_mean(name: str, known: Iterable[str]) -> str:
    """ " — did you mean 'x'?" for the known name closest to ``name``, or nothing."""
    import difflib

    close = difflib.get_close_matches(name, list(known), n=1)
    return f" — did you mean '{close[0]}'?" if close else ""


def _article(word: str) -> str:
    """'an' before a vowel ("an integer"), else 'a'."""
    return "an" if word[:1].lower() in "aeiou" else "a"


def build_flat_params(pipeline: "AbstractPipeline[Any]", params: Dict[str, Any]) -> Dict[str, Any]:
    """The flat runtime_params a run starts from (mirrors the local executor)."""
    given: Dict[str, Any] = pipeline.apply_defaults(params)
    given = plain_moments(literal_params(pipeline, given))
    return preview_runtime_params(pipeline.name, given)


#: The module name of a pipeline file loaded on its own.
_BY_PATH = "test_pipeline_module"


def load_from_path(path: Path) -> None:
    """Import a single pipeline file, triggering metaclass registration."""
    spec = importlib.util.spec_from_file_location(_BY_PATH, str(path))
    if spec is None or spec.loader is None:
        console.print(f"[red]❌ Cannot load: {path}[/red]")
        raise typer.Exit(1)
    try:
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module  # what the checks of its classes find the file by
        spec.loader.exec_module(module)
    except Exception as exc:
        console.print(f"[red]❌ Error loading pipeline file: {escape(error_text(exc))}[/red]")
        raise typer.Exit(1)


def _pipelines_in_file(path: Path) -> List["AbstractPipeline[Any]"]:
    """The registered pipelines whose class is defined in ``path``."""
    from reflowfy.core.registry import pipeline_registry

    found: List["AbstractPipeline[Any]"] = []
    for pipeline in pipeline_registry.list_all():
        module = sys.modules.get(type(pipeline).__module__)
        filename = getattr(module, "__file__", None)
        if filename and Path(filename).resolve() == path:
            found.append(pipeline)
    return found


def check_project(target: Optional[str] = None) -> None:
    """Fail on a project that would not load the same on the services.

    A component file that did not import (a syntax error, a missing import) or one
    pipeline name claimed by two classes exits 1, whichever pipeline is being
    tested: the run would be green while the deployed project is broken, or the
    name would run another file's pipeline. A pipeline whose construction raised is
    only warned about here: it may need settings this machine lacks. Not the ``target``
    pipeline's own: the caller's "No pipeline named" gives that reason.
    """
    from reflowfy.core.pipeline_discovery import (
        load_failures,
        registration_problems,
        unnamed_problems,
    )

    broken = load_failures()
    for path, reason in sorted(broken.items()):
        console.print(f"[red]❌ {escape(path)} failed to load: {escape(reason)}[/red]")
    conflicts = _say_name_problems()
    for problem in unnamed_problems():
        console.print(f"[yellow]⚠️  {escape(problem)}[/yellow]")
    for name, problem in registration_problems().items():
        if name != target:
            console.print(f"[yellow]⚠️  {_as_sentence(problem)}[/yellow]")
    if broken or conflicts:
        console.print(
            "[red]Fix the project first: the services would load it the same way "
            "(`reflowfy validate` lists every problem).[/red]"
        )
        if broken:
            console.print("[dim]-v shows the traceback.[/dim]")
        raise typer.Exit(1)


def _as_sentence(problem: str) -> str:
    """A problem as ``core.pipeline_discovery`` words it, to start a line of markup."""
    return escape(problem[0].upper() + problem[1:])


def _say_name_problems() -> bool:
    """Print the pipeline names that two classes claim. True if there are any."""
    from reflowfy.core.pipeline_discovery import name_problems

    problems = name_problems()
    for problem in problems:
        console.print(f"[red]❌ {_as_sentence(problem)} — rename one[/red]")
    return bool(problems)


def _say_why_not_registered(known: Dict[str, str]) -> None:
    """The pipelines of a file loaded on its own that did not register, beyond the ``known``
    problems."""
    from reflowfy.core.authoring_checks import unnamed_pipelines
    from reflowfy.core.pipeline_discovery import registration_problems

    for problem in unnamed_pipelines([_BY_PATH]):
        console.print(f"[yellow]⚠️  {escape(problem)}[/yellow]")
    for name, problem in registration_problems().items():
        if known.get(name) != problem:
            console.print(f"[red]❌ {_as_sentence(problem)}[/red]")
    _say_name_problems()


def refuse_misspelled(pipeline: "AbstractPipeline[Any]") -> None:
    """Exit 1 when ``pipeline`` has a setting or hook that is a typo of reflowfy's.

    Python accepts any name on a class, so ``ratelimit = 5`` ran with no limit and the
    test was green. Only the tested pipeline's: ``reflowfy validate`` checks them all.
    """
    from reflowfy.core.authoring_checks import misspellings

    found = misspellings(pipeline)
    for line in found:
        console.print(f"[red]❌ {escape(line)}[/red]")
    if found:
        raise typer.Exit(1)


def _say_where_the_project_is() -> None:
    """After "no pipelines": a run in the wrong folder finds none, whatever the name."""
    if components_dir() is None:
        console.print(not_in_project(), style="yellow", markup=False, soft_wrap=True)


def refuse_no_name() -> NoReturn:
    """`reflowfy test` with no name: say which names there are. Exits 2, a usage
    error, or 1 when a file of the project is broken."""
    from reflowfy.core.pipeline_discovery import discover_and_load_pipelines
    from reflowfy.core.registry import pipeline_registry

    discover_and_load_pipelines()
    names = sorted(pipeline_registry.list_names())
    console.print("[red]❌ Which pipeline? Run: reflowfy test <name>[/red]")
    if names:
        console.print("Pipelines in this project:")
        for name in names:
            console.print(f"  {name}", markup=False, highlight=False, soft_wrap=True)
    check_project()
    if not names:
        console.print("[yellow]No pipelines found.[/yellow]")
        _say_where_the_project_is()
    raise typer.Exit(2)


def resolve_pipeline(target: str, no_input: bool) -> "AbstractPipeline[Any]":
    """Find the pipeline named (or filed at) ``target``.

    What ends in ``.py`` is a path, from this folder or from the one that holds the project's
    code (``pipelines/orders.py`` in the root is ``src/pipelines/orders.py``). Anything else is
    a name, also when a folder here is called the same.
    """
    from reflowfy.core.registry import pipeline_registry

    from reflowfy.core.authoring_checks import loaded_files
    from reflowfy.core.pipeline_discovery import (
        discover_and_load_pipelines,
        registration_problems,
    )

    path = Path(target)
    if path.suffix == ".py":
        if not path.exists():
            path = (components_dir() or Path(".")) / path
        if not path.exists():
            console.print(f"[red]❌ File not found: {target}[/red]")
            raise typer.Exit(1)
        # The whole project, not just this file: a pipeline it starts (start_pipeline,
        # pipeline_destination) or a shared transformation lives in another file.
        discover_and_load_pipelines()
        check_project()
        pipelines = _pipelines_in_file(path.resolve())
        if not pipelines and str(path.resolve()) not in loaded_files():
            # A file outside the project's pipeline folders. Imported on its own, once:
            # a file discovery already imported would register its steps twice (and
            # what is wrong in it was said).
            before = set(pipeline_registry.list_names())
            broken = registration_problems()
            load_from_path(path.resolve())
            _say_why_not_registered(broken)
            pipelines = [p for p in pipeline_registry.list_all() if p.name not in before]
    else:
        discover_and_load_pipelines()
        check_project(target)
        pipeline = pipeline_registry.get(target)
        if pipeline is not None:
            return pipeline
        known = pipeline_registry.list_names()
        why = pipeline_registry.describe_missing(target) or did_you_mean(target, known)
        console.print(f"[red]❌ No pipeline named '{escape(target)}'{escape(why)}[/red]")
        if known:
            console.print(f"[dim]Registered pipelines: {', '.join(sorted(known))}[/dim]")
        else:
            _say_where_the_project_is()
        raise typer.Exit(1)

    if not pipelines:
        console.print(
            "[red]❌ No pipelines found in the file. A pipeline registers itself when "
            "its class defines a `name`; if its __init__ raised, it was skipped.[/red]"
        )
        raise typer.Exit(1)

    if len(pipelines) == 1:
        return pipelines[0]

    if no_input:
        console.print(
            f"[red]❌ {len(pipelines)} pipelines in that file; name the one you want.[/red]"
        )
        console.print(f"[dim]Found: {', '.join(p.name for p in pipelines)}[/dim]")
        raise typer.Exit(2)  # a usage error, like a missing parameter with --no-input

    from rich.prompt import Prompt

    console.print("\n[bold]Found multiple pipelines:[/bold]")
    if interactive():
        names = [p.name for p in pipelines]
        picked = select("pipeline", names, console=console)
        return pipelines[names.index(picked)]
    for i, p in enumerate(pipelines, 1):
        console.print(f"  {i}. {p.name}")
    choice = Prompt.ask("Select pipeline number", default="1")
    try:
        return pipelines[int(choice) - 1]
    except (ValueError, IndexError):
        console.print("[red]Invalid choice[/red]")
        raise typer.Exit(1)


#: Folders pytest does not look in by default, among the names a pipeline or its folder can have.
_SKIPPED_BY_PYTEST = {"build", "dist", "venv", "node_modules", "CVS", "_darcs"}


def fixture_file(value: str, pipeline: "AbstractPipeline[Any]") -> Path:
    """The file ``--save-fixture`` / ``--fixture`` means. What has a slash or ends in ``.json``
    is a path. Anything else is a name, kept under the pipeline's own folder: ``eu`` of the
    pipeline ``orders`` in ``pipelines/sales/`` is ``tests/fixtures/sales/orders/eu.json``."""
    from reflowfy.core.pipeline_discovery import pipeline_folder

    if "/" in value or "\\" in value or value.lower().endswith(".json"):
        return Path(value)
    if not re.fullmatch(r"\w[\w.-]*", value):
        console.print(
            f"[red]❌ {escape(repr(value))} is not a fixture name: use letters, digits, '_', '-' "
            "and '.' (e.g. eu_orders), or give a path ending in .json[/red]"
        )
        raise typer.Exit(2)
    root = project_root()
    if root is None:
        console.print(f"❌ {not_in_project()}", style="red", markup=False, soft_wrap=True)
        console.print("A fixture's name is looked up in the project; a path works anywhere.")
        raise typer.Exit(1)
    fixtures = root / "tests" / "fixtures"
    kept = Path(pipeline_folder(pipeline)) / pipeline.name
    unseen = sorted(_SKIPPED_BY_PYTEST.intersection(kept.parts))
    if unseen:  # saved there, the fixture would never be run, and nothing would say so
        console.print(
            f"❌ pytest does not look in folders called '{unseen[0]}', so it would never run "
            f"{(fixtures / kept / value).as_posix()}.json. Give a path instead, e.g. "
            f"{(fixtures / f'{pipeline.name}_{value}').as_posix()}.json",
            style="red",
            markup=False,
            soft_wrap=True,
        )
        raise typer.Exit(2)
    return fixtures / kept / f"{value}.json"


def parse_param_flags(values: Sequence[str]) -> Dict[str, str]:
    """Turn ``--param key=value`` repeats into a dict."""
    parsed: Dict[str, str] = {}
    for raw in values:
        key, sep, value = raw.partition("=")
        if not sep or not key:
            console.print(f"[red]❌ --param expects key=value, got '{raw}'[/red]")
            raise typer.Exit(2)
        parsed[key.strip()] = value
    return parsed


def collect_params(
    pipeline: "AbstractPipeline[Any]", supplied: Dict[str, str], no_input: bool
) -> Dict[str, Any]:
    """Resolve the pipeline's declared parameters from flags, defaults, prompts."""
    from rich.prompt import Confirm, Prompt

    from reflowfy.core.abstract_pipeline import reserved_parameter
    from reflowfy.core.push_pipeline import PushPipeline
    from reflowfy.core.runtime_params import FRAMEWORK_KEYS, RECORDS_PARAM

    params: Dict[str, Any] = {}
    parameters = pipeline.get_all_parameters()

    # Every other way to run it refuses these; the preview replaced the value unsaid.
    reserved = [param.name for param in parameters if param.name in FRAMEWORK_KEYS]
    if reserved:
        for name in reserved:
            console.print(f"[red]❌ {escape(reserved_parameter(name))}[/red]")
        raise typer.Exit(1)
    # A wrong format= too: every run of the pipeline is refused with it.
    wrong = [problem for p in parameters if (problem := p.problem(f"Parameter '{p.name}'"))]
    if wrong:
        for problem in wrong:
            console.print(f"[red]❌ {escape(problem)}[/red]")
        raise typer.Exit(1)

    if RECORDS_PARAM in supplied and not isinstance(pipeline, PushPipeline):
        # A pipeline pulls its records from its own source: these were dropped and the
        # source ran, which looked like the records had been tested.
        console.print(
            f"[red]❌ --param records: {escape(pipeline.name)} is not a PushPipeline, so "
            "it does not take pushed records; it reads them from its own source[/red]"
        )
        raise typer.Exit(2)

    if not parameters:
        if supplied:
            console.print(
                f"[yellow]⚠️  Pipeline declares no parameters; passing "
                f"{', '.join(supplied)} through anyway[/yellow]"
            )
            params.update(supplied)
        else:
            console.print("\n[dim]No parameters needed for this pipeline.[/dim]")
        return params

    # A pipeline that declares its parameters never reads an undeclared one, so a
    # key it does not declare is a typo: the run used to go on with a warning and
    # the default, and exit 0. (A pipeline that declares none still gets them all.)
    declared = {param.name for param in parameters}
    undeclared = pipeline.undeclared_names(supplied, exact=True)
    if undeclared:
        for key in undeclared:
            console.print(
                f"[red]❌ --param {escape(key)}: not a parameter of "
                f"{escape(pipeline.name)}{escape(did_you_mean(key, declared))}[/red]"
            )
        console.print(f"[dim]Parameters: {escape(', '.join(sorted(declared)))}[/dim]")
        raise typer.Exit(2)

    console.print("\n[bold]📝 Pipeline parameters:[/bold]")
    told_not_a_terminal = False
    for param in parameters:
        # 1. Given on the command line.
        if param.name in supplied:
            if supplied[param.name] == "" and param.param_type is not str:
                # An empty value is not a number, a bool or a list; it used to pass as
                # "" and fail inside a step with a TypeError (exit 1).
                console.print(
                    f"[red]❌ --param {escape(param.name)}: empty value for "
                    f"{_article(param.type_name)} {escape(param.type_name)} parameter; "
                    "leave the --param out to use "
                    "the default[/red]"
                )
                raise typer.Exit(2)
            if param.name == RECORDS_PARAM and _is_json_object(supplied[param.name]):
                # One object was wrapped as a one-record list; /run and reflowfy.testing
                # refuse it (records is a list), so a preview should too.
                console.print(
                    "[red]❌ --param records: one JSON object, but records is a list; "
                    """wrap it: -p 'records=[{"id": 1}]'[/red]"""
                )
                raise typer.Exit(2)
            params[param.name], problem = _read_typed(param, supplied[param.name])
            if problem:
                console.print(f"[red]❌ --param {escape(param.name)}: {escape(problem)}[/red]")
                raise typer.Exit(2)
            console.print(
                f"  [dim]{param.name}[/dim] = {escape(repr(masked_value(param.name, params[param.name])))} [dim](--param)[/dim]"
            )
            continue

        hints = [_hint(param)]
        if param.choices:
            hints.append("choices: " + ", ".join(label(c) for c in param.choices))
        if param.param_type is list:
            hints.append("JSON [1, 2] or a plain list 1,2 / 1 2 (plain values are strings)")
        if param.required:
            hints.append("required")
        heading = f"  {param.name}"
        if param.description:
            heading += f" [dim]({param.description})[/dim]"

        # 2. Non-interactive: default, or fail.
        if no_input:
            _use_default(param, params, "--no-input is set")
            continue

        # stdin is a pipe (a script, an agent's shell, CI): the prompt reads from it, and a
        # pipe left open made the run wait with no sign of why. Say so once.
        if not told_not_a_terminal and not stdin_is_terminal():
            console.print(
                "  [yellow]Reading answers from stdin, which is not a terminal: "
                "the run waits until it gets a line or end of input "
                "(pass --no-input, or -p key=value, to not be asked)[/yellow]"
            )
            told_not_a_terminal = True

        # 3. Prompt. End of input (stdin is a file or /dev/null) used to abort the
        # run with exit 1 at the first prompt, defaults or not: it is taken as
        # --no-input from here on.
        try:
            console.print(f"{heading}  [dim]{escape(', '.join(hints))}[/dim]")
            default_val = param.default
            if param.choices and interactive():
                picked = select(
                    param.name,
                    param.choices,
                    default=UNSET if default_val is None else default_val,
                    allow_unset=not param.required and default_val is None,
                    console=console,
                )
                if picked is UNSET:
                    continue
                console.print(f"    [dim]{param.name}[/dim] = {escape(repr(picked))}")
                value = picked
            elif param.param_type is bool and (default_val is not None or param.required):
                value = (
                    Confirm.ask(f"    → {param.name}", default=bool(default_val))
                    if default_val is not None
                    else Confirm.ask(f"    → {param.name}")
                )
            elif param.param_type is bool:
                # Optional, no default: Enter leaves it unset (Confirm would insist on y/n).
                maybe = _ask_optional_bool(param.name)
                if maybe is None:
                    continue
                value = maybe
            else:
                if default_val is not None:
                    default_str: Any = _shown_default(default_val)
                elif not param.required:
                    default_str = ""  # Enter leaves it unset
                else:
                    default_str = ...
                while True:
                    answer = Prompt.ask(f"    → {param.name}", default=default_str)
                    if default_val is not None and answer is default_str:
                        # Enter: the default itself, not its text read back.
                        value = copy.deepcopy(default_val)
                        break
                    raw = _choice_by_number(param, answer)
                    if raw == "" and default_str == "":
                        value = UNSET  # optional, no default: left unset (it was set to "")
                        break
                    value, problem = _read_typed(param, raw)
                    if not problem:
                        break
                    console.print(f"    [red]{escape(problem)} — try again[/red]")

            if value is not UNSET:
                params[param.name] = value
        except EOFError:
            # A required parameter with no default has nothing to fall back on: saying
            # "using defaults" right before "Required parameter … not supplied" read as
            # a contradiction.
            if not (param.required and param.default is None):
                console.print(
                    "\n[yellow]No more input: using defaults, as --no-input does "
                    "(pass --no-input or -p key=value in scripts)[/yellow]"
                )
            no_input = True
            _use_default(param, params, "there is no input to prompt for it")

    return params


def _shown_default(default: Any) -> str:
    """A default as the prompt shows it: a dict or list as the JSON it would be typed as."""
    if isinstance(default, (dict, list)):
        # Only shown: what JSON cannot hold (a date, a key that is a tuple) must not stop it.
        return json.dumps(default, ensure_ascii=False, default=str, skipkeys=True)
    return f"{default}"


def stdin_is_terminal() -> bool:
    """True when stdin is a terminal (a person is there to answer a prompt)."""
    try:
        return sys.stdin.isatty()
    except (AttributeError, ValueError):
        return False


def _use_default(param: Any, params: Dict[str, Any], why: str) -> None:
    """Without a prompt: the parameter's default, or exit 2 when it is required."""
    if param.required and param.default is None:
        console.print(
            f"[red]❌ Required parameter '{param.name}' not supplied "
            f"(--param {param.name}=...) and {why}[/red]"
        )
        raise typer.Exit(2)
    if param.default is not None:
        params[param.name] = param.default
        console.print(
            f"  [dim]{param.name}[/dim] = {escape(repr(masked_value(param.name, param.default)))} [dim](default)[/dim]"
        )


_YES = ("y", "yes", "true", "1")
_NO = ("n", "no", "false", "0")


def _ask_optional_bool(name: str) -> Optional[bool]:
    """y/n, or None for Enter."""
    from rich.prompt import Prompt

    while True:
        raw = Prompt.ask(f"    → {name} [y/n, Enter to leave unset]", default="").strip().lower()
        if raw == "":
            return None
        if raw in _YES or raw in _NO:
            return raw in _YES
        console.print("    [red]Please enter y or n, or press Enter — try again[/red]")


def _choice_by_number(param: Any, raw: str) -> Any:
    """In the typed prompt, a row number picks that choice (``2`` → the second),
    unless what was typed is itself one of the choices (``Literal[1, 2, 3]``)."""
    choices = param.choices
    text = raw.strip()
    if not choices or not text.isdigit() or param.validate(param.coerce(raw)) is None:
        return raw
    number = int(text)
    if 1 <= number <= len(choices):
        picked = choices[number - 1]
        return picked if isinstance(picked, str) else json.dumps(picked)
    return raw


def _clock(param: Any) -> Any:
    """The zone whose clock a moment without a zone is typed on: a moment's ``timezone``."""
    return zone_named(param.timezone) if param.format == "datetime" else None


def _hint(param: Any) -> str:
    """What to type for this parameter."""
    zone = _clock(param)
    if zone is not None:
        return f"date and time in {zone.key}, as 2026-12-27 17:30:00"
    return str(param.date_format.hint if param.date_format else param.type_name)


def _read_typed(param: Any, raw: Any) -> Tuple[Any, Optional[str]]:
    """The value typed for a parameter, and why it cannot be it, or None."""
    zone = _clock(param)
    if zone is None:
        value = param.coerce(raw)
        return value, _type_problem(param, raw, value)
    try:
        value = typed_moment(zone, raw)
    except ValueError as exc:
        return raw, f"Parameter '{param.name}': {exc}"
    problem = _type_problem(param, raw, value)
    if problem:
        problem = problem.replace(param.date_format.wanted, f"a {_hint(param)}")
    return value, problem


def _type_problem(param: Any, raw: Any, value: Any) -> Optional[str]:
    """Why ``value`` (``raw`` as typed, coerced) cannot be this parameter, or None:
    its type, or a value outside ``choices`` — what ``/run`` would refuse. An optional
    parameter left empty stays as it was, but for a date: "" is none.
    """
    if raw == "" and not param.required and not param.date_format:
        return None
    if param.param_type is list and isinstance(raw, str) and isinstance(value, str):
        # The list did not parse, and coercion kept the text: "must be array, got str"
        # did not say the JSON was broken, let alone where.
        return _broken_list(raw)
    if param.param_type is dict and isinstance(value, str):
        # "must be object, got '{bad'" did not say the JSON was broken, nor where.
        try:
            json.loads(value)
        except json.JSONDecodeError as exc:
            return f"not valid JSON ({exc.msg} at character {exc.pos + 1})"
    problem: Optional[str] = param.validate(value)
    if problem and isinstance(raw, str) and isinstance(value, str) and param.param_type is not str:
        # "got str" is the type of anything typed on the command line; say what it was.
        shown = masked_value(param.name, raw)
        problem = problem.replace(", got str", f", got {shown!r}" if shown == raw else "")
    return problem


def _broken_list(raw: str) -> str:
    """Why ``raw`` is not a list: where its JSON breaks.

    Coercion keeps the text only when it starts like JSON (``[`` or ``{``) and does not
    parse, as JSON or as a Python literal.
    """
    text = raw.strip()
    bracketed = text.startswith("[")
    try:
        json.loads(text if bracketed else f"[{text}]")  # objects without their list
    except json.JSONDecodeError as exc:
        where = exc.pos - (0 if bracketed else 1)  # minus the bracket added above
        return f"not valid JSON ({exc.msg} at character {max(where, 0) + 1})"
    return "not a list"


def split_fields(values: Sequence[str]) -> List[str]:
    """``--redact a,b --redact c`` -> ``["a", "b", "c"]``."""
    return [name.strip() for value in values for name in value.split(",") if name.strip()]
