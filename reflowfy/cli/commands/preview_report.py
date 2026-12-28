"""What ``reflowfy test`` prints: options, the per-batch report and its rendering.

Everything here is presentation; running the batch is ``commands.test``.
"""

import inspect
import sysconfig
import json
import traceback
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple


import reflowfy
from rich.markup import escape

from reflowfy.cli.utils import console, error_text, masked
from reflowfy.core.authoring_checks import HookResultError
from reflowfy.core.exceptions import (
    DestinationError,
    PipelineError,
    SkipRecord,
    TransformationError,
)
from reflowfy.destinations.record import RecordDestinationError
from reflowfy.core.secrets import mask_error_text
from reflowfy.core.start_buffer import StartRequest
from reflowfy.execution.kept_records import KeptRecord
from reflowfy.execution.transformation_runner import SKIPPED_MODE, AppliedStep

# Repr length beyond which a source/destination is truncated at verbosity 0.
# A mock source's repr embeds every record it holds; dumping that before the
# run buries the output that matters.
REPR_BUDGET = 160


# Records shown in the sample block, by verbosity level.
SAMPLE_SIZE = {0: 3, 1: 10}

# Records a step set aside (on_error="keep") that are listed under it.
FAILED_RECORDS_SHOWN = 5


# Where the framework lives, so its frames can be dropped from tracebacks.
FRAMEWORK_ROOT = str(Path(reflowfy.__file__).resolve().parent)

# The standard library (asyncio's to_thread, the thread pool) runs every hook too: its
# frames came before the user's line. Installed packages are kept (a library the
# user's code called can be the place to look), though they may live under it.
_STDLIB_ROOTS = tuple(
    {str(Path(sysconfig.get_paths()[key]).resolve()) for key in ("stdlib", "platstdlib")}
)
_PACKAGE_ROOTS = tuple(
    {str(Path(sysconfig.get_paths()[key]).resolve()) for key in ("purelib", "platlib")}
)


def _is_hidden(filename: str) -> bool:
    path = str(Path(filename).resolve())
    if path.startswith(FRAMEWORK_ROOT):
        return True
    return path.startswith(_STDLIB_ROOTS) and not path.startswith(_PACKAGE_ROOTS)


@dataclass
class TestOptions:
    """Everything the flags control, so the renderers take one argument."""

    limit: int = 100
    dry_run: bool = False
    verbose: int = 0
    fail_fast: bool = False
    as_json: bool = False
    follow_starts: bool = False
    """Run what ``start_pipeline``/``pipeline_destination`` ask for, at the call."""
    record_rate_limit: Optional[float] = None
    """``--record-rate-limit``: replaces the pipeline's record rate limit (0: none)."""


@dataclass
class BatchReport:
    """What one batch did. The unit both pipeline shapes report in."""

    label: Optional[str] = None
    fetched: int = 0
    jobs: int = 0
    """Jobs run: the source's split() divides a batch into jobs, as the manager does."""
    transformed: List[Any] = field(default_factory=lambda: [])
    applied: List[AppliedStep] = field(default_factory=lambda: [])
    job_steps: List[List[AppliedStep]] = field(default_factory=lambda: [])
    """``applied``, one list per job (empty: the batch is one job)."""
    error: Optional[BaseException] = None
    sent: bool = False
    sent_count: int = 0
    """Sends: one per job that reached its destination (not a record count)."""
    records_sent: int = 0
    failed_optional: List[str] = field(default_factory=lambda: [])
    """Optional destinations (``fan_out(..., optional=[...])``) that failed, one per failure."""
    jobs_dropped: List[str] = field(default_factory=lambda: [])
    """``SkipJob`` reasons, one per job the pipeline dropped."""
    started_pipelines: List[StartRequest] = field(default_factory=lambda: [])
    """Runs the jobs would start (``start_pipeline``, ``pipeline_destination``)."""
    children: List["ChildRun"] = field(default_factory=lambda: [])
    """The started pipelines this batch ran at the call (``--follow-starts``)."""
    start_notes: List[str] = field(default_factory=lambda: [])
    """Where what ran at the call differs from what production would start."""
    jobs_not_run: bool = False
    """A job failed and the plan had more, which this preview did not run."""
    rate_limit: Optional[float] = None
    """The run's jobs/min limit; its sends waited for it."""
    record_rate_limit: Optional[float] = None
    """The run's records/min limit; its sends waited for it."""
    rate_wait_seconds: float = 0.0
    record_rate_tokens: int = 0
    record_rate_wait_seconds: float = 0.0

    @property
    def ok(self) -> bool:
        return self.error is None

    @property
    def tree_ok(self) -> bool:
        """This batch and every pipeline it started succeeded."""
        return self.ok and all(child.ok for child in self.children)

    @property
    def skipped(self) -> int:
        """Records the batch's steps skipped (SkipRecord, a record_type check, a route)."""
        return sum(s.records_skipped for s in self.applied)

    @property
    def failed_records(self) -> List[KeptRecord]:
        """Records a step failed on and set aside (``on_error="keep"``)."""
        return [kept for step in self.applied for kept in step.kept]

    def to_dict(self) -> Dict[str, Any]:
        out: Dict[str, Any] = {
            "label": self.label,
            "jobs": self.jobs,
            "records_fetched": self.fetched,
            "records_out": len(self.transformed),
            "records_skipped": self.skipped,
            "failed_records": [
                {
                    "position": kept.position,
                    "record_key": kept.error.culprit_key,
                    "error": mask_error_text(str(kept.error)),
                }
                for kept in self.failed_records
            ],
            "sent": self.sent,
            "sent_count": self.sent_count,
            "records_sent": self.records_sent,
            "destinations_failed_optional": len(self.failed_optional),
            "jobs_dropped": list(self.jobs_dropped),
            **({"jobs_not_run": True} if self.jobs_not_run else {}),
            "started_pipelines": [
                {
                    "pipeline": r.pipeline,
                    "records": r.record_count,
                    "params": masked(r.params),
                    "rate_limit": r.rate_limit,
                }
                for r in self.started_pipelines
            ],
            "steps": [
                {
                    "name": s.name,
                    "records_in": s.records_in,
                    "records_out": s.records_out,
                    "mode": s.mode,
                    "duration_ms": round(s.duration * 1000, 3),
                    "records_skipped": s.records_skipped,
                    "skip_reasons": dict(s.skip_reasons or {}),
                }
                for s in self.applied
            ],
            "ok": self.ok,
            # ok is this batch alone; tree_ok also counts the pipelines it started,
            # which is what the command's exit status and top-level "ok" follow.
            "tree_ok": self.tree_ok,
        }
        if self.rate_limit:
            out["rate_limit"] = {
                "jobs_per_minute": self.rate_limit,
                "wait_seconds": round(self.rate_wait_seconds, 3),
            }
        if self.record_rate_limit:
            out["record_rate"] = {
                "records_per_minute": self.record_rate_limit,
                "records": self.record_rate_tokens,
                "wait_seconds": round(self.record_rate_wait_seconds, 3),
            }
        if self.children:
            out["children"] = [child.to_dict() for child in self.children]
        if self.start_notes:
            out["start_notes"] = list(self.start_notes)
        if self.error is not None:
            out["error"] = describe_error(self.error)
        return out


@dataclass
class ChildRun:
    """A started pipeline that ``reflowfy test`` ran at the call."""

    request: StartRequest
    depth: int
    reports: List[BatchReport] = field(default_factory=lambda: [])

    @property
    def ok(self) -> bool:
        return all(report.tree_ok for report in self.reports)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "pipeline": self.request.pipeline,
            "depth": self.depth,
            "origin": self.request.origin,
            "records": self.request.record_count,
            "params": masked(self.request.params),
            "rate_limit": self.request.rate_limit,
            "batches": [report.to_dict() for report in self.reports],
            "ok": self.ok,
        }


def describe_error(exc: BaseException) -> Dict[str, Any]:
    """Structured view of a failure, shared by the rich card and ``--json``."""
    info: Dict[str, Any] = {
        "type": type(exc).__name__,
        "message": error_text(exc),
    }
    if isinstance(exc, TransformationError):
        info["transformation"] = exc.transformation_name
        info["step_index"] = exc.step_index
        info["records_in"] = exc.records_in
        info["culprit_index"] = exc.culprit_index
        info["culprit_record"] = exc.culprit_record
    if isinstance(exc, PipelineError) and exc.original_error is not None:
        info["cause"] = f"{type(exc.original_error).__name__}: {error_text(exc.original_error)}"
    return info


def root_cause(exc: BaseException) -> BaseException:
    """The user's actual exception, unwrapping the framework's wrapper.

    A ``DestinationError`` is kept: its message is written to name the record's
    position and never its values, while the library error under it (httpx's
    ``HTTPStatusError``) carries the request URL, and a per-record URL is filled
    from the record.
    """
    if isinstance(exc, DestinationError):
        return exc
    original = getattr(exc, "original_error", None)
    return original if isinstance(original, BaseException) else exc


def user_frames(exc: BaseException) -> List[traceback.FrameSummary]:
    """Traceback frames belonging to the user's code, framework and stdlib frames dropped.

    The framework sits between the CLI and the user's ``apply``, so an
    unfiltered traceback is mostly reflowfy internals. Empty when no line of the
    user's raised it (a destination that is down): asyncio's lines are no place to look.
    """
    cause = root_cause(exc)
    if isinstance(cause, HookResultError) and cause.frame is not None:
        return [cause.frame]  # the hook had returned: the traceback has none of its lines
    tb = cause.__traceback__ or exc.__traceback__
    if tb is None:
        return []
    frames = traceback.extract_tb(tb)
    return [f for f in frames if not _is_hidden(f.filename)]


def summarize(value: Any, verbose: int) -> str:
    """Repr of a source/destination (as Rich markup), truncated below ``-vv``.

    ``-vv`` is the level that prints records; a source's config can hold every one
    (``mock_source``), so ``-v`` printing it in full dumped them all.
    """
    if inspect.isgenerator(value):
        # define_jobs written as a generator: its repr is an address.
        return escape(f"jobs planned by {value.__qualname__}")
    text = repr(value)
    if verbose >= 2 or len(text) <= REPR_BUDGET:
        return escape(text)
    cut = escape(text[:REPR_BUDGET])
    return f"{cut}… [dim](+{len(text) - REPR_BUDGET} chars, -vv for full)[/dim]"


@dataclass
class StepTotal:
    """One step of the chain over every job of a batch."""

    step: AppliedStep
    jobs: int = 1
    emptied: int = 0
    """Jobs whose batch the step emptied."""


def _emptied(step: AppliedStep) -> bool:
    return step.mode != SKIPPED_MODE and step.records_out == 0 and step.records_in > 0


def total_steps(job_steps: List[List[AppliedStep]]) -> List[StepTotal]:
    """The jobs' steps added up, in chain order: one line for ten jobs, not ten.

    A step only some jobs have goes after the step it followed there. A step listed
    twice in the chain stays two lines, and so do the jobs that ran a step and those
    whose ``should_apply_transformation`` declined it.
    """
    totals: Dict[Tuple[str, int, bool], StepTotal] = {}
    order: List[Tuple[str, int, bool]] = []
    for steps in job_steps:
        seen: Dict[str, int] = {}
        place = 0
        for step in steps:
            seen[step.name] = seen.get(step.name, 0) + 1
            key = (step.name, seen[step.name], step.mode == SKIPPED_MODE)
            total = totals.get(key)
            if total is None:
                totals[key] = StepTotal(step, emptied=int(_emptied(step)))
                order.insert(place, key)
                place += 1
                continue
            place = max(place, order.index(key) + 1)
            reasons = dict(total.step.skip_reasons or {})
            for reason, times in (step.skip_reasons or {}).items():
                reasons[reason] = reasons.get(reason, 0) + times
            total.step = total.step._replace(
                duration=total.step.duration + step.duration,
                records_in=total.step.records_in + step.records_in,
                records_out=total.step.records_out + step.records_out,
                skip_reasons=reasons,
                kept=total.step.kept + step.kept,
            )
            total.jobs += 1
            total.emptied += _emptied(step)
    return [totals[key] for key in order]


def render_steps(report: BatchReport, opts: TestOptions, indent: str = "") -> None:
    """One line per transformation, its counts added up over the batch's jobs.

    Under -v each job's own lines, with timing.
    """
    jobs = report.job_steps or [report.applied]
    if opts.verbose >= 1:
        for number, steps in enumerate(jobs, 1):
            if len(jobs) > 1:
                console.print(f"{indent}  [bold]Job {number}/{len(jobs)}[/bold]")
            _render_step_lines([StepTotal(s, emptied=_emptied(s)) for s in steps], 1, opts, indent)
    else:
        _render_step_lines(total_steps(jobs), len(jobs), opts, indent)

    # The step that broke the chain, in the same shape as the ones that worked.
    error = report.error
    if isinstance(error, TransformationError):
        received = f"{error.records_in} records in" if error.records_in is not None else ""
        console.print(
            f"{indent}  [red]✗[/red] [bold red]{escape(error.transformation_name)}[/bold red]  "
            f"[red]{received} → failed[/red]"
        )

    if opts.verbose >= 1 and report.applied:
        total = sum(s.duration for s in report.applied)
        console.print(f"{indent}  [dim]total transform time: {total * 1000:.1f}ms[/dim]")


def _render_step_lines(totals: List[StepTotal], jobs: int, opts: TestOptions, indent: str) -> None:
    for total in totals:
        step = total.step
        # The others fetched nothing, ended before the step, or declined or never listed it.
        some = f" in {total.jobs} of {jobs} jobs" if total.jobs < jobs else ""
        if step.mode == SKIPPED_MODE:
            # Shown whatever the verbosity: "why didn't my step run?" is the question.
            console.print(
                f"{indent}  [dim]– {escape(step.name)}  not applied{some} "
                f"(should_apply_transformation declined it)[/dim]"
            )
            continue
        delta = step.delta
        if delta < 0:
            change = f"[yellow]{delta}[/yellow]"
        elif delta > 0:
            change = f"[cyan]+{delta}[/cyan]"
        else:
            change = "[dim]±0[/dim]"

        timing = ""
        if opts.verbose >= 1:
            mode = step.mode if step.concurrency is None else f"{step.mode} ×{step.concurrency}"
            timing = f"  [dim]{step.duration * 1000:.1f}ms, {mode}[/dim]"
        marker = "[green]✓[/green]"
        line = (
            f"{indent}  {marker} [bold]{escape(step.name)}[/bold]  "
            f"{step.records_in} → {step.records_out} records  ({change}){some}{timing}"
        )
        console.print(line)
        for reason, times in sorted((step.skip_reasons or {}).items(), key=lambda kv: -kv[1]):
            console.print(f"{indent}    [dim]skipped {times}: {escape(reason)}[/dim]")
        if step.kept:
            console.print(
                f"{indent}    [yellow]set {len(step.kept)} failed record(s) aside "
                f"(on_error='keep'):[/yellow]"
            )
        for kept in step.kept[:FAILED_RECORDS_SHOWN]:
            console.print(
                f"{indent}      [yellow]{escape(mask_error_text(str(kept.error)) or '')}[/yellow]"
            )
        if len(step.kept) > FAILED_RECORDS_SHOWN:
            console.print(f"{indent}      [dim]… --json lists them all[/dim]")

        # An empty batch after a step is the most common silent bug: everything
        # downstream is a no-op and the run still "succeeds".
        if _emptied(step) and total.jobs == jobs:
            console.print(
                f"{indent}    [yellow]⚠️  this step emptied the batch — "
                f"nothing downstream will run[/yellow]"
            )
        elif total.emptied:
            console.print(
                f"{indent}    [yellow]⚠️  this step emptied {total.emptied} of {jobs} jobs — "
                f"their later steps get no records (-v shows each job)[/yellow]"
            )


def render_failure(exc: BaseException, opts: TestOptions, indent: str = "") -> None:
    """The failure card: which step, which record, which line of user code."""
    cause = root_cause(exc)

    if isinstance(exc, TransformationError):
        position = f"#{exc.step_index + 1} " if exc.step_index is not None else ""
        console.print(
            f"\n{indent}[bold red]❌ Transformation {position}failed:[/bold red] "
            f"[bold]{escape(exc.transformation_name)}[/bold]"
        )
    elif isinstance(exc, RecordDestinationError):
        # Its message names the destination, the record's position and the type; the
        # function's own exception follows, as the cause.
        console.print(f"\n{indent}[bold red]❌ Destination route failed[/bold red]")
        console.print(f"{indent}   [red]{escape(error_text(f'{type(exc).__name__}: {exc}'))}[/red]")
        if cause is not exc:
            console.print(f"{indent}   [dim]caused by[/dim]")
    elif isinstance(exc, PipelineError):
        console.print(f"\n{indent}[bold red]❌ Pipeline step failed[/bold red]")
    else:
        console.print(f"\n{indent}[bold red]❌ Failed[/bold red]")

    # escape: a message holding [brackets] (e.g. "return [records]") lost them as markup.
    console.print(f"{indent}   [red]{escape(error_text(f'{type(cause).__name__}: {cause}'))}[/red]")

    if isinstance(exc, TransformationError):
        if isinstance(cause, SkipRecord):
            # The cause is the user's own text; the framework's message says what to do.
            console.print(f"{indent}   [yellow]{escape(error_text(exc))}[/yellow]")
        if exc.records_in is not None:
            console.print(f"{indent}   [dim]received {exc.records_in} records[/dim]")

        if exc.culprit_record is not None and exc.culprit_index is not None:
            where = f"record {exc.culprit_index + 1}"
            if exc.records_in:
                where += f" of {exc.records_in}"
            console.print(f"\n{indent}   [bold]Failing record[/bold] [dim]({where})[/dim]:")
            rendered = json.dumps(exc.culprit_record, default=str, indent=2)
            if opts.verbose == 0 and len(rendered) > 600:
                rendered = rendered[:600] + "\n… (-v for the full record)"
            for line in rendered.splitlines():
                console.print(f"{indent}     [dim]{escape(line)}[/dim]")
        elif isinstance(cause, KeyError):
            console.print(
                f"{indent}   [dim]no single record identified — the key may be "
                f"missing from a nested value[/dim]"
            )

    frames = user_frames(exc)
    if frames:
        console.print(f"\n{indent}   [bold]Where[/bold]:")
        shown = frames if opts.verbose >= 1 else frames[-3:]
        for frame in shown:
            console.print(
                f"{indent}     [cyan]{escape(frame.filename)}:{frame.lineno}[/cyan] in {escape(frame.name)}"
            )
            if frame.line:
                console.print(f"{indent}       [dim]{escape(error_text(frame.line.strip()))}[/dim]")
        if opts.verbose == 0 and len(frames) > len(shown):
            console.print(f"{indent}     [dim](-v for the full traceback)[/dim]")
    elif opts.verbose < 2:
        console.print(f"{indent}   [dim](-vv for the full traceback)[/dim]")

    if opts.verbose >= 2:
        console.print(f"\n{indent}   [dim]--- full traceback ---[/dim]")
        # escape: "No mapping found for [nope]" printed as "No mapping found for ".
        console.print(
            escape(
                error_text("".join(traceback.format_exception(type(exc), exc, exc.__traceback__)))
            ),
            style="dim",
        )


def render_records(report: BatchReport, opts: TestOptions, indent: str = "") -> None:
    """Sample of the transformed records."""
    if not report.transformed:
        return
    count = SAMPLE_SIZE.get(opts.verbose, len(report.transformed))
    shown = report.transformed[: min(count, len(report.transformed))]
    console.print(
        f"\n{indent}[bold]📋 Sample output ({len(shown)} of {len(report.transformed)} "
        f"records):[/bold]"
    )
    budget = 500 if opts.verbose == 0 else 5000
    for i, record in enumerate(shown, 1):
        rendered = json.dumps(record, default=str, indent=2)[:budget]
        console.print(f"{indent}  [dim]Record {i}:[/dim]")
        for line in rendered.splitlines():
            console.print(f"{indent}    {escape(line)}")


def render_params(params: Dict[str, Any], opts: TestOptions, indent: str = "") -> None:
    """Under -v, show the flat runtime_params the chain actually ran with."""
    if opts.verbose < 1:
        return
    console.print(f"\n{indent}[bold]🔧 runtime_params:[/bold]")
    shown = masked(params)
    for key in sorted(shown):
        console.print(f"{indent}  [dim]{escape(key)}[/dim] = {escape(repr(shown[key]))}")


def _render_failure_of(
    error: BaseException, report: BatchReport, opts: TestOptions, indent: str
) -> None:
    render_failure(error, opts, indent)
    if report.jobs_not_run:
        # Nothing said that the rest of the plan was skipped; a worker runs every job.
        console.print(
            f"{indent}   [yellow]stopped at this job: the plan's later jobs were not run "
            f"(production runs every job)[/yellow]"
        )


def report_batch(report: BatchReport, opts: TestOptions, indent: str = "") -> None:
    """Render one batch's outcome."""
    if report.error is not None and report.fetched == 0 and not report.applied:
        _render_failure_of(report.error, report, opts, indent)
        return

    for reason in report.jobs_dropped:
        console.print(
            f"{indent}[yellow]⏭️  Job dropped by pipeline (SkipJob): {escape(reason)}[/yellow]"
        )
    in_jobs = f" in {report.jobs} jobs" if report.jobs > 1 else ""
    console.print(f"{indent}[green]✓ Fetched {report.fetched} records{in_jobs}[/green]")
    if report.fetched == 0:
        if report.jobs_dropped:
            return
        console.print(f"{indent}[yellow]⚠️  No records returned from source[/yellow]")
        return

    render_steps(report, opts, indent)
    if report.error is not None:
        _render_failure_of(report.error, report, opts, indent)
        return
    render_records(report, opts, indent)
    render_starts(report, indent)
    # The batch sent fine, but a run it started failed (printed above, at the call):
    # say so here too, or "Successfully sent" was the batch's last word.
    for child in report.children:
        if not child.ok:
            console.print(
                f"{indent}[red]✗ started pipeline {escape(child.request.pipeline)} "
                f"failed (depth {child.depth}); see above[/red]"
            )


def render_starts(report: BatchReport, indent: str = "") -> None:
    """One line per run the batch's jobs start in production.

    A plain preview starts nothing. Following starts, the runs already ran (above, at
    their calls), so this line is what production would do with them.
    """
    verb = "production would start" if report.children else "would start"
    for request in report.started_pipelines:
        what = f"{request.record_count} records" if request.records is not None else "no records"
        params = f", params {escape(str(masked(request.params)))}" if request.params else ""
        console.print(f"{indent}[cyan]→ {verb} {request.pipeline} ({what}{params})[/cyan]")


def render_start_notes(report: BatchReport, indent: str = "") -> None:
    """Where the runs made at the call differ from what production would start."""
    for note in report.start_notes:
        console.print(f"{indent}[yellow]⚠️  {escape(note)}[/yellow]")
