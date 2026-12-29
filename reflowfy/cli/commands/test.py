"""Test a pipeline locally without Docker.

One execution path serves both plain pipelines and PushPipelines: each "batch" (a
single run, or one job of a PushPipeline) goes through :func:`run_batch`, and everything
else is presentation: the reporting below is the whole point of the command.

Planning, fetching, transforming and sending go through the same loop
``reflowfy.testing`` uses (``reflowfy.testing.runner.execute``), which drives the
worker's per-job core (``reflowfy.execution.job_runner``). What you see here is
what a test asserts and what production does; this module only presents it.
"""

import inspect
import json
import logging
import os
import sys
import threading
import time
import uuid
from contextvars import ContextVar
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Set, Tuple, TypeGuard, cast

import typer
from rich.markup import escape

if TYPE_CHECKING:  # Runtime imports stay lazy — these are only for annotations.
    from reflowfy.core.abstract_pipeline import AbstractPipeline
    from reflowfy.core.push_pipeline import PushPipeline
from reflowfy.cli.utils import console, error_text, masked, quiet_loading
from reflowfy.core.authoring_checks import refuse_unplannable
from reflowfy.core.exceptions import PipelineError, TransformationError
from reflowfy.core.health import health_reasons, unhealthy_message
from reflowfy.core.async_utils import run_coroutine_sync
from reflowfy.core.planning import ResolvedPlan, chunk
from reflowfy.core.delivery import delivering, delivery_scope
from reflowfy.core.runtime_params import RECORDS_PARAM
from reflowfy.destinations.base import BaseDestination
from reflowfy.destinations.pool import loop_pool_scope
from reflowfy.destinations.record import RecordDestination
from reflowfy.execution.record_rate import JobPacer, LocalBucket, log_paced, tokens_for
from reflowfy.sources.static import StaticSource
from reflowfy.observability.logging import TextFormatter, get_logger, setup_logging
from reflowfy.core.record_steps import top_skip_reasons
from reflowfy.core.start_buffer import (
    ORIGIN_DESTINATION,
    StartRequest,
    follow_starts,
    following,
)

from reflowfy.cli.commands.preview_inputs import (
    build_flat_params,
    collect_params,
    fixture_file,
    parse_param_flags,
    refuse_misspelled,
    refuse_no_name,
    resolve_pipeline,
    split_fields,
)
from reflowfy.cli.commands.preview_report import (
    BatchReport,
    ChildRun,
    TestOptions,
    render_failure,
    render_params,
    render_start_notes,
    report_batch,
    summarize,
)

logger = get_logger("cli.test")


def _shell_set(name: str) -> bool:
    """True if ``name`` came from the user's shell, not from the project's ``.env``."""
    from reflowfy.cli import SHELL_ENV

    return name in SHELL_ENV


class RunRates:
    """A preview run's rate limits, kept for the whole run as the manager keeps an
    execution's: one bucket for its jobs (``rate_limit``, jobs/min) and one for its
    records (``record_rate_limit``). Every job of the run (each batch of a push run)
    takes from them right before its send, so the preview sends at the rate an
    execution's workers would, and a run with a record limit is as slow here as there.

    ``record_override`` is ``--record-rate-limit`` (the ``/run`` ``record_rate_limit``):
    it replaces the pipeline's for the run it was given to, not for pipelines it starts.
    """

    def __init__(self, record_override: Optional[float] = None) -> None:
        self.record_override = record_override
        self.resolved = False
        self.rate_limit: Optional[float] = None
        self.record_rate_limit: Optional[float] = None
        self._jobs: Optional[LocalBucket] = None
        self._records: Optional[LocalBucket] = None

    def resolve(self, pipeline: "AbstractPipeline[Any]", flat_params: Dict[str, Any]) -> bool:
        """Resolve the limits once per run, as planning does. True the first time."""
        if self.resolved:
            return False
        from reflowfy.reflow_manager.rate_limiter import (
            resolve_rate_limit,
            resolve_record_rate_limit,
        )

        self.rate_limit = resolve_rate_limit(pipeline, flat_params)
        self.record_rate_limit = resolve_record_rate_limit(
            pipeline, flat_params, persisted=self.record_override
        )
        self._jobs = LocalBucket(self.rate_limit) if self.rate_limit else None
        self._records = LocalBucket(self.record_rate_limit) if self.record_rate_limit else None
        self.resolved = True
        return True

    async def wait_for_job(self) -> float:
        """Take the job's token (``rate_limit``); the seconds it waited."""
        if self._jobs is None or self.rate_limit is None:
            return 0.0
        pacer = JobPacer("jobs", self.rate_limit, self._jobs.take, 1)
        await pacer.acquire(1)
        return pacer.wait_seconds

    def record_pacer(self, destination: Any, records: List[Any]) -> Optional[JobPacer]:
        """The job's record pacer, as a worker builds it; None without a record limit."""
        if self._records is None or self.record_rate_limit is None:
            return None
        return JobPacer(
            "records",
            self.record_rate_limit,
            self._records.take,
            tokens_for(destination, records),
        )


#: The rates of the run in progress in this context (each run_pipeline_test sets its
#: own: a started pipeline is an execution of its own, with its own buckets).
_run_rates: ContextVar[Optional[RunRates]] = ContextVar("reflowfy_test_rates", default=None)


def _report_rates(
    rates: RunRates,
    pacer: Optional[JobPacer],
    job_wait: float,
    send_seconds: float,
    report: BatchReport,
    indent: str,
) -> None:
    """Say what the rate limits cost this job, as the worker logs it."""
    report.rate_wait_seconds += job_wait
    if job_wait > 0:
        console.print(
            f"{indent}[dim]⏱  Waited {job_wait:.2f}s for its rate limit "
            f"({rates.rate_limit:g} jobs/min)[/dim]"
        )
        logger.info(
            "Job waited %.2fs for its rate limit (%g jobs/min)",
            job_wait,
            rates.rate_limit,
            extra={
                "event": "rate_limit_paced",
                "rate_limit": rates.rate_limit,
                "wait_seconds": round(job_wait, 3),
            },
        )
    if pacer is None:
        return
    report.record_rate_tokens += pacer.tokens
    report.record_rate_wait_seconds += pacer.wait_seconds
    if pacer.wait_seconds <= 0:
        return
    console.print(
        f"{indent}[dim]⏱  Paced by its record rate limit ({rates.record_rate_limit:g}/min): "
        f"{pacer.tokens} records in {send_seconds:.2f}s, waited {pacer.wait_seconds:.2f}s[/dim]"
    )
    log_paced(logger, rates.record_rate_limit, pacer, send_seconds)


def _send_job(
    destination: Any,
    records: List[Any],
    job_params: Dict[str, Any],
    opts: TestOptions,
    report: BatchReport,
    indent: str,
    rates: RunRates,
    pipeline: "AbstractPipeline[Any]",
) -> None:
    """Send one job's records to its own resolved destination.

    Mirrors the worker (``reflowfy/worker/executor.py``): each job's
    destination — already resolved against that job's transformed records —
    health-checks and sends independently. Raises on failure, which fails the
    job and stops the batch.
    """
    console.print(f"{indent}[bold]📤 Destination:[/bold] {summarize(destination, opts.verbose)}")
    pacer = rates.record_pacer(destination, records)
    paced: Dict[str, float] = {}  # the job's rate wait, when its send started

    async def _send() -> None:
        # Closed in the same loop that sent: a Kafka producer belongs to its loop,
        # and an unclosed one leaks a connection per job. So the connection pool
        # is this job's too, closed when the scope ends.
        async with loop_pool_scope():
            try:
                with health_reasons() as reasons:
                    healthy = await destination.health_check()
                if not healthy:
                    raise PipelineError(unhealthy_message(reasons))
                paced["job_wait"] = await rates.wait_for_job()
                paced["started"] = time.monotonic()
                progress = pacer.progress(records, 0, len(records)) if pacer else None
                with delivering(str(uuid.uuid4())):
                    async with delivery_scope(pacer, progress, pipeline=pipeline):
                        await destination.send_with_retry(records, job_params)
            finally:
                # A duck-typed destination may have no close().
                close = getattr(destination, "close", None)
                if close is not None:
                    closed = close()
                    if inspect.isawaitable(closed):
                        await closed

    def settle() -> None:
        if "started" in paced:  # not when it failed before (its health check)
            send_seconds = time.monotonic() - paced["started"]
            _report_rates(rates, pacer, paced["job_wait"], send_seconds, report, indent)

    try:
        run_coroutine_sync(_send())
    except BaseException:
        settle()  # a send that failed part way still says what it waited, as on a worker
        raise
    settle()
    report.sent = True
    report.sent_count += 1
    report.records_sent += len(records)
    console.print(f"{indent}[green]✓ Sent {len(records)} records[/green]")
    _report_failed_optional(destination, report, indent, "their records were not written there")


def _report_failed_optional(
    destination: Any, report: BatchReport, indent: str, meaning: str
) -> None:
    """Count and print the optional destinations that failed one job, sent or dry.

    The job completes, as on a worker, but a run that wrote nothing to one of its
    destinations used to end "sent successfully" with only a log line.
    """
    failed = list(destination.failed_optional) if isinstance(destination, RecordDestination) else []
    if failed:
        report.failed_optional.extend(failed)
        console.print(
            f"{indent}[yellow]⚠️  {len(failed)} optional destination(s) failed "
            f"({escape(', '.join(failed))}): {meaning}[/yellow]"
        )


def run_batch(
    pipeline: "AbstractPipeline[Any]",
    source: Any,
    flat_params: Dict[str, Any],
    opts: TestOptions,
    label: Optional[str] = None,
    indent: str = "",
    depth: int = 0,
) -> BatchReport:
    """Fetch + transform + send each job, through the same loop ``reflowfy.testing`` uses.

    That loop (``reflowfy.testing.runner.execute``) drives the worker's per-job
    core, so what this command shows is what a test asserts and what production
    does. Only presentation lives here: how a job is sent (printed and
    health-checked) and which logger the skip lines go to.

    Sends per job — matching production, where each job resolves and sends
    its own destination — rather than merging every job's records into one
    request. A pipeline with ``docs_per_job=1`` splitting into 30 jobs makes
    30 destination sends here, the same as it would over Kafka.

    Never raises: the failure is captured on the report so the caller decides
    whether to stop or carry on to the next batch.
    """
    from reflowfy.testing.cassette import Session, session_in_use
    from reflowfy.testing.runner import execute, private_copy

    report = BatchReport(label=label)
    rates = _run_rates.get() or RunRates(opts.record_rate_limit)
    # A dry run checks the limits too (planning would refuse a bad one); it sends nothing,
    # so it waits for nothing.
    try:
        if rates.resolve(pipeline, flat_params):
            _say_rates(rates, indent)
    except Exception as bad_limit:  # a bad limit fails the run, as planning does
        report.error = bad_limit
        return report
    report.rate_limit = rates.rate_limit
    report.record_rate_limit = rates.record_rate_limit

    def send(destination: Any, records: List[Any], job_params: Dict[str, Any]) -> None:
        _send_job(destination, records, job_params, opts, report, indent, rates, job_pipeline)

    def checked(destination: Any) -> None:
        if rates.record_rate_limit and isinstance(destination, BaseDestination):
            destination.check_record_rate()
        _report_failed_optional(destination, report, indent, "a send would fail there")

    # Use the same instance for routing and observing the write.
    job_pipeline = private_copy(pipeline)

    def go(session: Session) -> None:
        result = execute(
            job_pipeline,
            flat_params,
            lambda: source,
            session,
            send=not opts.dry_run,
            limit=opts.limit,
            sender=send,
            checked=checked,
            job_logger=logger,
            depth=depth,
        )
        report.fetched = result.fetched
        report.jobs = len(result.jobs)
        report.transformed = result.records
        report.applied = result.steps
        report.job_steps = [job.steps for job in result.jobs]
        report.jobs_dropped = result.jobs_dropped
        report.started_pipelines = result.started_pipelines
        report.error = result.error
        report.jobs_not_run = result.jobs_not_run
        for job in result.jobs:
            report.start_notes.extend(start_notes(job))

    # Nothing is mocked here: a preview talks to the real systems.
    token = _batch.set((report, indent))  # where a pipeline started at a call reports
    try:
        with session_in_use("passthrough") as session:
            go(session)
    finally:
        _batch.reset(token)

    exc = report.error
    if isinstance(exc, TransformationError) and report.fetched == 0:
        # A source that is not a BaseSource cannot be watched; the failing step
        # still knows how many records it was given.
        if report.applied:
            report.fetched = report.applied[0].records_in
        elif exc.records_in:
            report.fetched = exc.records_in
    return report


def _say_rates(rates: RunRates, indent: str) -> None:
    """Say, once per run, which rate limits its sends wait for."""
    limits: List[str] = []
    if rates.record_rate_limit:
        limits.append(f"{rates.record_rate_limit:g} records/min")
    if rates.rate_limit:
        limits.append(f"{rates.rate_limit:g} jobs/min")
    if limits:
        console.print(
            f"{indent}[bold]⏱  Rate limit:[/bold] {', '.join(limits)} "
            "(sends wait for it, as on the workers)"
        )


# Whether this command has said how a followed start is timed (a set: no `global`).
_follow_noted: Set[bool] = set()
#: The batch running in this context, and its indent: a pipeline started at a call
#: reports under it.
_batch: ContextVar[Optional[Tuple[BatchReport, str]]] = ContextVar(
    "reflowfy_test_batch", default=None
)
#: One child run at a time per calling depth: the records of a per-record step call
#: at once, and their runs would print over each other. Per depth, because a child's
#: own steps (on another thread) start grandchildren while the caller still waits.
# ponytail: process-wide like start_buffer._clocks: one `reflowfy test` run per process.
_follow_locks: Dict[int, threading.Lock] = {}
_follow_locks_guard = threading.Lock()


def _follow_lock(depth: int) -> threading.Lock:
    with _follow_locks_guard:
        return _follow_locks.setdefault(depth, threading.Lock())


def follow_start(request: StartRequest, depth: int, opts: TestOptions) -> None:
    """Run a started pipeline right where ``start_pipeline`` (or a
    ``pipeline_destination``) asked for it, as a preview of its own.

    Production starts it once the job succeeds, with every request of the job to the
    same target and params merged into one run; ``start_notes`` says where the two
    differ. Its failure fails the command, not the job that asked (as in production).
    """
    from reflowfy.testing.cassette import current_session

    with _follow_lock(depth - 1):
        parent = _batch.get()
        indent = (parent[1] if parent is not None else "") + "    "
        child = ChildRun(request=request, depth=depth)
        if depth == 1 and not _follow_noted:
            # Said once per command, and only to a run that starts a pipeline.
            _follow_noted.add(True)
            console.print(
                f"\n{indent}[dim]Pipelines it starts run at the call; their time does not "
                "count toward a step's timeout (--no-follow-starts to only list "
                "them).[/dim]"
            )
        how = "pipeline_destination" if request.origin == ORIGIN_DESTINATION else "start_pipeline"
        what = f"{request.record_count} records" if request.records is not None else "no records"
        console.print(
            f"\n{indent}[bold magenta]↳ {how} → {escape(request.pipeline)} "
            f"(depth {depth}, {what})[/bold magenta]"
        )
        logger.info(
            "Running %s at the call (depth %d, %d records)",
            request.pipeline,
            depth,
            request.record_count,
            extra={
                "event": "pipeline_start_followed",
                "target_pipeline": request.pipeline,
                "pipeline_depth": depth,
                "records_count": request.record_count,
            },
        )
        session = current_session()
        assert session is not None  # a job is running, inside run_batch's session
        with session.nested():
            try:
                child.reports = run_pipeline_test(
                    _started(request), _child_params(request), opts, depth=depth, indent=indent
                )
            except Exception as exc:  # the child's failure, reported on its run
                child.reports = [BatchReport(error=exc)]
                render_failure(exc, opts, indent)
        if not child.ok:
            logger.warning(
                "%s, started at the call (depth %d), failed",
                request.pipeline,
                depth,
                extra={
                    "event": "pipeline_start_follow_failed",
                    "target_pipeline": request.pipeline,
                    "pipeline_depth": depth,
                },
            )
        if parent is not None:
            parent[0].children.append(child)


def _started(request: StartRequest) -> "AbstractPipeline[Any]":
    from reflowfy.core.registry import pipeline_registry

    # check_target found it (discovering the project if it had to), so this is rare.
    target = pipeline_registry.get(request.pipeline)
    if target is None:
        raise LookupError(f"no pipeline named {request.pipeline!r} is registered")
    return target


def _child_params(request: StartRequest) -> Dict[str, Any]:
    """The child run's params, as the manager's start poller builds them."""

    target = _started(request)
    params: Dict[str, Any] = dict(target.apply_defaults(dict(request.params)))
    if request.records is not None:
        params[RECORDS_PARAM] = list(request.records)
    return params


def start_notes(job: Any) -> List[str]:
    """Where the runs one job made at its calls differ from what production starts.

    Production starts nothing for a job that failed or was dropped, nothing for a
    step attempt that failed (and was retried), and one run per target and params
    with the records of every request merged.
    """
    started = {r.group_key(): r for r in job.started_pipelines}
    ran: Dict[str, List[StartRequest]] = {}
    for request in job.followed:
        ran.setdefault(request.group_key(), []).append(request)
    notes: List[str] = []
    for key, requests in ran.items():
        name = requests[0].pipeline
        runs = f"{len(requests)} run(s) with {sum(r.record_count for r in requests)} records"
        production = started.get(key)
        if production is None:
            why = (
                "the job failed"
                if job.error is not None
                else "the job was dropped" if job.skip_reason else "the attempt that asked failed"
            )
            notes.append(f"{name}: ran {runs} at the call; production starts none ({why})")
        elif len(requests) > 1 or production.record_count != requests[0].record_count:
            notes.append(
                f"{name}: ran {runs} at the calls; production starts 1 run with "
                f"{production.record_count} records (it merges requests with the same "
                "params, and drops those of a failed attempt)"
            )
    for note in notes:
        logger.info("%s", note, extra={"event": "pipeline_start_divergent"})
    return notes


def register(app: typer.Typer) -> None:
    """Register the test command."""

    @app.command()
    def test(
        ctx: typer.Context,
        pipeline: Optional[str] = typer.Argument(
            None,
            show_default=False,
            help="Pipeline name (e.g. my_pipeline) or file path "
            "(src/pipelines/my_pipeline.py). Left out: lists the project's pipelines.",
        ),
        limit: int = typer.Option(
            100,
            "--limit",
            "-l",
            min=1,
            help="Maximum number of records to process (1 or more)",
        ),
        dry_run: bool = typer.Option(
            False, "--dry-run", help="Print records instead of sending to destination"
        ),
        verbose: int = typer.Option(
            0,
            "--verbose",
            "-v",
            count=True,
            help="Show more: -v adds each job's steps, timings, params and full tracebacks; "
            "-vv adds all records",
        ),
        param: List[str] = typer.Option(
            [], "--param", "-p", help="Set a parameter: -p key=value (repeatable)"
        ),
        no_input: bool = typer.Option(
            False, "--no-input", help="Never prompt; fail if a required parameter is missing"
        ),
        fail_fast: bool = typer.Option(
            False,
            "--fail-fast",
            help="For a run of several jobs (a PushPipeline), stop at the first failed job "
            "and exit non-zero (without it, some failed jobs are reported, exit 0)",
        ),
        as_json: bool = typer.Option(
            False, "--json", help="Emit a machine-readable report on stdout"
        ),
        save_fixture: Optional[str] = typer.Option(
            None,
            "--save-fixture",
            metavar="NAME",
            help="Record this run (input, what the steps' calls answered, expected output) "
            "to a JSON file your tests replay offline. A name (eu) is kept as "
            "tests/fixtures/<the pipeline's folder>/<pipeline>/eu.json; a path is used as it "
            "is. Never sends to the destination.",
        ),
        fixture: Optional[str] = typer.Option(
            None,
            "--fixture",
            metavar="NAME",
            help="Replay a recorded fixture, by its name or path, offline and compare with "
            "its expected output",
        ),
        update_fixture: bool = typer.Option(
            False,
            "--update-fixture",
            help="With --fixture: rewrite the expected output from the saved input",
        ),
        redact: List[str] = typer.Option(
            [],
            "--redact",
            help="With --save-fixture: mask these fields in the file (key or dotted path, "
            "comma-separated or repeated)",
        ),
        ignore: List[str] = typer.Option(
            [],
            "--ignore",
            help="With --save-fixture: fields left out of the comparison, e.g. a timestamp",
        ),
        freeze_step: List[str] = typer.Option(
            [],
            "--freeze-step",
            help="With --save-fixture: save this step's output and replay it instead of "
            "running the step (for calls that cannot be recorded)",
        ),
        max_body_kb: int = typer.Option(
            256, "--max-body-kb", help="With --save-fixture: largest HTTP response stored"
        ),
        record_rate_limit: Optional[float] = typer.Option(
            None,
            "--record-rate-limit",
            min=0,
            help="Records per minute to send at, as /run's record_rate_limit "
            "(0: no limit). Default: the pipeline's. The jobs/min rate_limit is always the "
            "pipeline's.",
        ),
        follow: bool = typer.Option(
            True,
            "--follow-starts/--no-follow-starts",
            help="Run the pipelines start_pipeline / pipeline_destination start, at the "
            "call (default). --no-follow-starts only lists them.",
        ),
    ) -> None:
        """
        Run one pipeline here, without Docker, and show what each step did.

        Resolves the pipeline by name (or file path), fetches a capped sample
        through the same execution core the worker uses, applies the
        transformations, and reports what each step did.

        Exits non-zero when the run fails, so it can gate CI. One exception: when only
        some of a PushPipeline's jobs fail, they are reported (`"ok": false` in --json)
        and the exit code is 0. In CI pass --fail-fast, which fails on any.
        """
        from rich.panel import Panel

        opts = TestOptions(
            limit=limit,
            dry_run=dry_run,
            verbose=verbose,
            fail_fast=fail_fast,
            as_json=as_json,
            follow_starts=follow,
            record_rate_limit=record_rate_limit,
        )

        # Wire up logging BEFORE importing the pipeline file, so the user sees both
        # their own get_logger() output and any pipeline that fails to register.
        # Plain text, not JSON — JSON lines are unreadable in a terminal preview. Only a
        # LOG_JSON from the user's shell counts: the project's .env sets it for the services.
        if not _shell_set("LOG_JSON"):
            os.environ["LOG_JSON"] = "false"
        if opts.verbose >= 1:
            os.environ["LOG_LEVEL"] = "DEBUG"
        setup_logging(service_name="cli")
        if opts.verbose == 0:
            quiet_loading(ctx)  # -v shows the log, tracebacks included

        # --json is a data channel; rich output would corrupt it, and so would log
        # lines on stdout (skips are logged), so those move to stderr.
        # So does anything the pipeline prints (console_destination, a print() in a
        # step): until the report, stdout is stderr. The console follows sys.stdout, so
        # its progress and its errors land on stderr too. It used to be muted, and a
        # failure before the report (a required parameter missing with --no-input, an
        # unknown pipeline) exited 2 with nothing on either stream.
        report_out = sys.stdout
        if opts.as_json:
            for handler in logging.getLogger("reflowfy").handlers:
                if getattr(handler, "stream", None) is sys.stdout:
                    cast("logging.StreamHandler[Any]", handler).setStream(sys.stderr)
            sys.stdout = sys.stderr
            # typer's own context: typer 0.29+ vendors click, so `click.get_current_context()`
            # (the separate click package) has none and raised under `--json`.
            ctx.call_on_close(lambda: setattr(sys, "stdout", report_out))

        cwd = os.getcwd()
        if cwd not in sys.path:
            sys.path.insert(0, cwd)

        if pipeline is None:
            refuse_no_name()
        resolved = resolve_pipeline(pipeline, no_input=no_input)
        refuse_misspelled(resolved)
        # The ids mean nothing after a preview, and the tested pipeline's name is on the
        # panel above; a pipeline it starts still shows its name.
        for handler in logging.getLogger("reflowfy").handlers:
            if isinstance(handler.formatter, TextFormatter):
                handler.formatter.leave_out = {"execution_id": None, "pipeline_name": resolved.name}
        console.print(Panel(f"🧪 Testing [bold]{resolved.name}[/bold]", style="cyan"))

        if update_fixture and fixture is None:
            console.print("[red]❌ --update-fixture needs --fixture <name>[/red]")
            raise typer.Exit(2)
        fixture_path = None if fixture is None else fixture_file(fixture, resolved)
        save_path = None if save_fixture is None else fixture_file(save_fixture, resolved)
        if opts.follow_starts and (fixture_path is not None or save_path is not None):
            console.print("[dim]Fixtures do not run the pipelines a job starts.[/dim]")
            logger.info(
                "Fixtures do not run the pipelines a job starts",
                extra={"event": "pipeline_start_follow_skipped"},
            )
        if fixture_path is not None:
            replay_fixture_file(resolved, fixture_path, opts, update=update_fixture)
            return

        try:
            resolved.get_all_parameters()
        except Exception as exc:  # the author's define_parameters
            render_failure(exc, opts)
            raise typer.Exit(1)
        params = collect_params(resolved, parse_param_flags(param), no_input=no_input)
        # What every other way to run it asks: /run answers these with a 422.
        try:
            # One that returns nothing refuses nothing, as in a run.
            refused = resolved.validate_parameters(resolved.apply_defaults(dict(params))) or []
        except Exception as exc:  # the author's validate_parameters
            render_failure(exc, opts)
            raise typer.Exit(1)
        for problem in refused:
            console.print(f"[red]❌ {escape(error_text(problem))}[/red]")
        if refused:
            raise typer.Exit(2)
        if save_fixture is not None and save_path is not None:
            record_fixture_file(
                resolved,
                params,
                save_path,
                save_fixture,
                opts,
                redact=split_fields(redact),
                ignore=split_fields(ignore),
                freeze_steps=split_fields(freeze_step),
                max_body_kb=max_body_kb,
            )
            return
        console.print(f"\n[bold]⚙️  Params:[/bold] {escape(str(masked(params)))}")
        console.print(f"[bold]📊 Record limit:[/bold] {opts.limit}")

        reports = run_pipeline_test(resolved, params, opts)

        failed = [r for r in reports if not r.tree_ok]
        total_records = sum(len(r.transformed) for r in reports)
        total_skipped = sum(r.skipped for r in reports)
        records_failed = sum(len(r.failed_records) for r in reports)
        # Nothing came from the source: say so, as the manager does (execution_no_data),
        # rather than reporting "0 records sent" like an ordinary run. A job the pipeline
        # dropped (SkipJob) is its decision, not an empty source, there as here.
        no_data = (
            not failed
            and sum(r.fetched for r in reports) == 0
            and not any(r.jobs_dropped for r in reports)
        )
        if no_data:
            logger.info(
                "Source returned no data: 0 records fetched, nothing to run",
                extra={"event": "preview_no_data", "jobs_total": sum(r.jobs for r in reports)},
            )
        # A run of one job has nothing to be partial about, so any failure fails it.
        # Some failed jobs of several are tolerated unless --fail-fast.
        # Not when every job failed: a run that processed nothing is no partial success.
        strict = (
            opts.fail_fast
            or not runs_push_batches(resolved)
            or len(reports) <= 1
            or len(failed) == len(reports)
        )

        if opts.as_json:
            payload = {
                "pipeline": resolved.name,
                "params": masked(params),
                "limit": opts.limit,
                "dry_run": opts.dry_run,
                "batches": [r.to_dict() for r in reports],
                "records_out": total_records,
                "records_skipped": total_skipped,
                "records_failed": records_failed,
                "no_data": no_data,
                "ok": not failed,
            }
            typer.echo(json.dumps(payload, default=str, indent=2), file=report_out)
            raise typer.Exit(1 if failed and strict else 0)

        if opts.dry_run:
            console.print("\n[yellow]🏜️  Dry run — skipped destination send[/yellow]")

        sent = any(r.sent for r in reports)
        failed_optional = sum(len(r.failed_optional) for r in reports)
        if failed_optional:
            done = "sent" if sent else "processed"
            outcome = f"records {done}, but {failed_optional} optional destination(s) failed"
        else:
            outcome = "records sent successfully" if sent else "records processed"
        if total_skipped:
            # Name the steps that skipped: a record_type check or a destination's route
            # skips too, so "by SkipRecord" was wrong for them.
            by_step: Dict[str, int] = {}
            for report in reports:
                for step in report.applied:
                    if step.records_skipped:
                        by_step[step.name] = by_step.get(step.name, 0) + step.records_skipped
            outcome += (
                f", {total_skipped} skipped ("
                + ", ".join(f"{escape(name)}: {n}" for name, n in by_step.items())
                + ")"
            )
        if records_failed:
            outcome += f", {records_failed} failed and set aside"
        # A dropped job was only in its own batch's line; "N skipped" beside it counts
        # records, which read as if it counted the drops.
        dropped = sum(len(r.jobs_dropped) for r in reports)
        if dropped:
            outcome += f", {dropped} job(s) dropped by SkipJob"

        if failed:
            console.print(
                f"\n[bold red]❌ Test failed: {len(failed)} of {len(reports)} "
                f"batch(es) errored[/bold red]"
            )
            # A PushPipeline previews many independent jobs, and one bad record
            # should not condemn the rest — a partial failure is reported but
            # does not fail the run. --fail-fast opts into the strict reading.
            if strict:
                raise typer.Exit(1)
            console.print(
                f"[yellow]⚠️  Finished with failures: {total_records} {outcome} "
                f"from {len(reports) - len(failed)} of {len(reports)} batch(es). "
                f"Use --fail-fast to exit non-zero.[/yellow]"
            )
            return

        if no_data:
            console.print(
                "\n[bold yellow]⚠️  Source returned no data: 0 records fetched, "
                "nothing was sent[/bold yellow]"
            )
            return
        colour = "yellow" if failed_optional or records_failed else "green"
        console.print(
            f"\n[bold {colour}]✅ Test complete: {total_records} {outcome}[/bold {colour}]"
        )


def record_fixture_file(
    pipeline: "AbstractPipeline[Any]",
    params: Dict[str, Any],
    path: Path,
    typed: str,
    opts: TestOptions,
    *,
    redact: List[str],
    ignore: List[str],
    freeze_steps: List[str],
    max_body_kb: int,
) -> None:
    """``--save-fixture``: run against the real source and write the run to ``path``,
    which the user gave as ``typed``."""
    from reflowfy.testing.cassette import FixtureError
    from reflowfy.testing.fixtures import record_fixture

    console.print(f"\n[cyan]Recording (limit={opts.limit}); nothing is sent...[/cyan]")
    try:
        recorded = record_fixture(
            pipeline,
            params,
            limit=opts.limit,
            redact_fields=redact,
            ignore=ignore,
            freeze_steps=freeze_steps,
            max_body_kb=max_body_kb,
        )
    except (FixtureError, ValueError) as exc:
        console.print(f"[red]❌ {escape(error_text(exc))}[/red]")
        raise typer.Exit(1)
    except Exception as exc:  # the author's validate_parameters: a hook's is a FixtureError
        render_failure(exc, opts)
        raise typer.Exit(1)
    recorded.save(path)

    expected = recorded.expected
    fetched = sum(len(records) for records in recorded.jobs)
    would_send = sum(len(records) for records in expected["sent"])
    console.print(f"[green]✓ Fetched {fetched} records in {len(recorded.jobs)} job(s)[/green]")
    if recorded.http:
        console.print(f"[green]✓ Recorded {len(recorded.http)} HTTP call(s)[/green]")
    if recorded.source_calls:
        console.print(f"[green]✓ Recorded {len(recorded.source_calls)} source call(s)[/green]")
    if recorded.frozen_steps:
        console.print(
            f"[green]✓ Frozen step(s): {escape(', '.join(recorded.frozen_steps))}[/green]"
        )
    skipped = expected["records_skipped"]
    outcome = f"{would_send} would be sent"
    if skipped:
        outcome += f", {skipped} skipped ({escape(top_skip_reasons(expected['skip_reasons']))})"
    console.print(f"[green]✓ {outcome}[/green]")
    console.print(f"[bold green]✅ Fixture written: {path}[/bold green]")
    for note in recorded.notes:
        console.print(f"[yellow]⚠️  {escape(note)}[/yellow]")
    console.print(
        "[yellow]⚠️  It contains real data. Review it before committing "
        "(--redact masks fields).[/yellow]"
    )
    console.print(
        f"Replay it offline: pytest, or reflowfy test {pipeline.name} --fixture {typed}",
        style="dim",
        markup=False,
        soft_wrap=True,
    )


def replay_fixture_file(
    pipeline: "AbstractPipeline[Any]", path: Path, opts: TestOptions, update: bool
) -> None:
    """``--fixture``: replay offline and compare; ``--update-fixture`` rewrites the expectation."""
    from reflowfy.testing.cassette import FixtureError, UnmockedCallError
    from reflowfy.testing.diff import summarize
    from reflowfy.testing.fixtures import diff_fixture, load_fixture, replay
    from reflowfy.testing.fixtures import update_fixture as rewrite_expected

    try:
        loaded = load_fixture(path)
        if loaded.pipeline != pipeline.name:
            raise FixtureError(
                f"{path} was recorded for pipeline '{loaded.pipeline}', not '{pipeline.name}'"
            )
        if update:
            _, changes = rewrite_expected(loaded)
        else:
            changes = diff_fixture(replay(loaded), loaded)
    except (FixtureError, UnmockedCallError) as exc:
        console.print(f"[red]❌ {escape(error_text(exc))}[/red]")
        raise typer.Exit(1)
    except Exception as exc:  # define_parameters or validate_parameters: a hook's is in the replay
        render_failure(exc, opts)
        raise typer.Exit(1)

    if update:
        if changes:
            console.print(f"[bold]Expected output updated ({len(changes)} change(s)):[/bold]")
            console.print(summarize(changes), markup=False)
            console.print(f"[bold green]✅ Fixture updated: {path}[/bold green]")
        else:
            console.print("[green]✅ Nothing changed: the fixture already matches[/green]")
        return
    if changes:
        console.print(f"[bold red]❌ {len(changes)} difference(s) from {path}:[/bold red]")
        console.print(summarize(changes), markup=False)
        console.print(
            "[dim]If the change is intended, add --update-fixture and review the file's diff.[/dim]"
        )
        raise typer.Exit(1)
    console.print(f"[bold green]✅ Matches {path}[/bold green]")


def run_pipeline_test(
    pipeline: "AbstractPipeline[Any]",
    params: Dict[str, Any],
    opts: TestOptions,
    depth: int = 0,
    indent: str = "",
) -> List[BatchReport]:
    """Run the pipeline, as one batch or one per job of pushed records, and report each.

    With ``opts.follow_starts`` a pipeline it starts runs at the call, nested here.
    """
    if opts.follow_starts and not following():
        _follow_noted.clear()
        with follow_starts(lambda request, at: follow_start(request, at, opts)):
            return run_pipeline_test(pipeline, params, opts, depth, indent)
    token = _run_rates.set(RunRates(opts.record_rate_limit if depth == 0 else None))
    try:
        if runs_push_batches(pipeline):
            return run_push_batches(pipeline, params, opts, depth, indent)
        return [run_single(pipeline, params, opts, depth, indent)]
    finally:
        _run_rates.reset(token)


def runs_push_batches(pipeline: "AbstractPipeline[Any]") -> TypeGuard["PushPipeline[Any]"]:
    """True if this pipeline is previewed one job of pushed records at a time.

    A pipeline that overrides ``define_jobs`` owns its own splitting, so it
    takes the standard path even when it is a PushPipeline.
    """
    from reflowfy.core.push_pipeline import PushPipeline

    return isinstance(pipeline, PushPipeline) and pipeline.plans_pushed_records()


def run_single(
    pipeline: "AbstractPipeline[Any]",
    params: Dict[str, Any],
    opts: TestOptions,
    depth: int = 0,
    indent: str = "",
) -> BatchReport:
    """The standard path: one source (or job plan), one report."""
    flat = build_flat_params(pipeline, dict(params))

    try:
        source = refuse_unplannable(pipeline.define_jobs, pipeline.define_jobs(flat))
    except Exception as exc:  # noqa: BLE001 — reported, not swallowed
        report = BatchReport(error=exc)
        render_failure(exc, opts, indent)
        return report

    console.print(f"\n{indent}[bold]🔌 Source:[/bold] {summarize(source, opts.verbose)}")
    render_params(flat, opts, indent=indent)
    console.print(f"\n{indent}[cyan]Fetching records (limit={opts.limit})...[/cyan]")

    report = run_batch(pipeline, source, flat, opts, indent=indent, depth=depth)
    report_batch(report, opts, indent)
    render_start_notes(report, indent)
    return report


def run_push_batches(
    pipeline: "PushPipeline[Any]",
    params: Dict[str, Any],
    opts: TestOptions,
    depth: int = 0,
    indent: str = "",
) -> List[BatchReport]:
    """The PushPipeline path: one report per job of pushed records."""
    pushed: List[Any] = list(params.get(RECORDS_PARAM) or [])
    if not pushed:
        console.print(
            f"{indent}[red]❌ No records provided. The 'records' parameter is required.[/red]"
        )
        raise typer.Exit(2)  # a usage error, as when the parameter is not given at all

    if len(pushed) > opts.limit:
        # --limit caps the records of the whole run, as it does for a source; each job
        # used to get the limit of its own.
        console.print(
            # Yellow, not dim: a preview of 100 of 250 records passing is easy to read as
            # all of them passing (production runs every pushed record).
            f"{indent}[yellow]⚠️  --limit {opts.limit}: previewing the first {opts.limit} of "
            f"{len(pushed)} pushed records; production runs all {len(pushed)} "
            f"(raise -l to preview them all)[/yellow]"
        )
        pushed = pushed[: opts.limit]
    per_job: int = pipeline.records_per_job
    batches = chunk(pushed, per_job)
    console.print(
        f"\n{indent}[bold]📥 PushPipeline: {len(pushed)} record(s) in {len(batches)} job(s) "
        f"(records_per_job={per_job})[/bold]"
    )

    flat_base = build_flat_params(pipeline, dict(params))
    reports: List[BatchReport] = []
    inner = indent + "  "

    for number, batch in enumerate(batches, 1):
        label = f"Job {number}/{len(batches)}: {len(batch)} record(s)"
        console.print(f"\n{indent}[bold cyan]━━━ {label} ━━━[/bold cyan]")

        try:
            # The manager's own batch planner, so the preview cannot drift from it.
            planned = pipeline.plan_batch(flat_base, batch)
        except Exception as exc:  # noqa: BLE001 — reported, not swallowed
            report = BatchReport(label=label, error=exc)
            reports.append(report)
            render_failure(exc, opts, indent=inner)
            if opts.fail_fast:
                break
            continue

        source = planned.source
        if isinstance(source, list):
            source = StaticSource(cast(List[Any], source))
        flat = {**flat_base, **planned.params}
        console.print(f"{inner}[bold]🔌 Source:[/bold] {summarize(source, opts.verbose)}")
        # What the job runs with: the manager's merge (no whole `records` list), not the
        # execution's params, which printed every pushed record once per job.
        merge = ResolvedPlan(params=flat, jobs=None, execution_only=pipeline.execution_only_params)
        render_params(merge.job_params(planned), opts, indent=inner)

        report = run_batch(pipeline, source, flat, opts, label=label, indent=inner, depth=depth)
        reports.append(report)
        report_batch(report, opts, indent=inner)
        render_start_notes(report, inner)

        if not report.tree_ok and opts.fail_fast:
            console.print(f"{inner}[dim]stopping — --fail-fast is set[/dim]")
            break

    return reports
