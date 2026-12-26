"""Execution management for ReflowManager."""

import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Callable, Dict, Any, List, Mapping, NamedTuple, Optional, Sequence, Tuple, cast
from reflowfy.store.db_clock import utc_now
from sqlalchemy import and_, exists, func, null, or_, select, update
from sqlalchemy.orm import Session
from reflowfy.reflow_manager.job_manager import JobManager
from reflowfy.store.models import Execution, Job, PipelineStart
from reflowfy.store.states import ExecutionState, JobState, jobs_dispatched

logger = logging.getLogger(__name__)


class ExecutionNotFound(Exception):
    """No execution has this id (a 404: ``route_errors``)."""

    def __init__(self, execution_id: str) -> None:
        super().__init__(f"Execution '{execution_id}' not found")


class ExecutionFinished(Exception):
    """The execution has ended, so it can no longer change (a 409: ``route_errors``)."""

    def __init__(self, execution_id: str) -> None:
        super().__init__(f"Execution '{execution_id}' has already finished")


# Called as fn(bind, execution_id, state) right after an execution was moved to a terminal
# state by update_execution_state — the one place every terminal transition goes through
# (drive loop, /cancel, PATCH state, planning-crash recovery, a run that raised). The
# manager service registers the lifecycle hooks here at startup (lifecycle.install());
# nothing is registered elsewhere (unit tests, the CLI).
TerminalListener = Callable[[Any, str, str], None]
_terminal_listeners: List[TerminalListener] = []


def add_terminal_listener(listener: TerminalListener) -> None:
    """Call ``listener(bind, execution_id, state)`` whenever an execution ends (idempotent)."""
    if listener not in _terminal_listeners:
        _terminal_listeners.append(listener)


def remove_terminal_listener(listener: TerminalListener) -> None:
    """Undo :func:`add_terminal_listener` (no-op if it was not added)."""
    if listener in _terminal_listeners:
        _terminal_listeners.remove(listener)


def split_pushed_records(
    pipeline_name: str, runtime_params: Dict[str, Any]
) -> Tuple[Dict[str, Any], Optional[int], Optional[List[Any]]]:
    """What an execution row stores of a run's params: ``(params, records_count, records)``.

    A PushPipeline's pushed ``records`` are left out of the params: its jobs carry them,
    and the planner gets them in memory from whoever started the run. Kept (as
    ``records``) only for a pipeline with an end-of-run hook, whose params include them.
    Any other pipeline's params are stored as they are.
    """
    from reflowfy.core.push_pipeline import RECORDS_PARAM
    from reflowfy.core.registry import pipeline_registry
    from reflowfy.reflow_manager.lifecycle import defines_end_hook

    pipeline = pipeline_registry.get(pipeline_name)
    records: Any = runtime_params.get(RECORDS_PARAM)
    if (
        pipeline is None
        or RECORDS_PARAM not in getattr(pipeline, "execution_only_params", ())
        or not isinstance(records, list)
    ):
        return runtime_params, None, None
    pushed = cast(List[Any], records)
    params = {k: v for k, v in runtime_params.items() if k != RECORDS_PARAM}
    return params, len(pushed), pushed if defines_end_hook(pipeline) else None


def count_columns(counts: Mapping[str, int]) -> Dict[str, int]:
    """The execution row's job counters from a count per job state (deduplicated jobs
    count as completed)."""
    deduplicated = counts.get(JobState.DEDUPLICATED, 0)
    return {
        "jobs_dispatched": jobs_dispatched(counts),
        "jobs_completed": counts.get(JobState.COMPLETED, 0) + deduplicated,
        "jobs_failed": counts.get(JobState.FAILED, 0),
        "deduplicated_jobs": deduplicated,
    }


def with_live_counts(row: Dict[str, Any], counts: Mapping[str, int]) -> Dict[str, Any]:
    """``row`` (an execution's dict) with its job counters read from the jobs table.

    The row's own counters are written only at checkpoints of the drive loop (a pause,
    the end), so a running execution listed 0 jobs completed while its jobs finished.
    """
    return {**row, **count_columns(counts)}


def live_job_counts(db: Session, execution_ids: List[str]) -> Dict[str, Dict[str, int]]:
    """:func:`count_columns` of each execution, read from the jobs table now."""
    counts = JobManager(db).counts_by_execution(execution_ids)
    return {key: count_columns(counts.get(key, {})) for key in execution_ids}


def live_rows(db: Session, rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """These executions' dicts, each :func:`with_live_counts`: one query for them all."""
    live = live_job_counts(db, [row["execution_id"] for row in rows])
    return [{**row, **live[row["execution_id"]]} for row in rows]


@dataclass(frozen=True)
class ExecutionPage:
    """What ``GET /executions`` asks for: filters (all optional) and a keyset cursor."""

    pipeline: Optional[str] = None
    states: List[str] = field(default_factory=lambda: [])
    #: What started them (``ExecutionTrigger`` values; empty: any).
    triggers: List[str] = field(default_factory=lambda: [])
    since: Optional[datetime] = None  # naive UTC, as created_at is stored
    until: Optional[datetime] = None
    #: Still open, or ended at or after: with ``until``, the runs of a time range.
    active_since: Optional[datetime] = None
    #: The last execution id of the previous page: rows listed after it.
    before: Optional[str] = None
    #: Only the newest run of each pipeline.
    latest: bool = False


class DriverSnapshot(NamedTuple):
    """Execution controls observed at the same instant as the lease renewal."""

    state: str
    changed: bool
    job_rate: Optional[float]
    record_rate: Optional[float]

    def dispatch_rate(self, planned: Optional[float]) -> Optional[float]:
        return (self.job_rate if self.changed else planned) or None


class ExecutionManager:
    """Manages pipeline execution records."""

    def __init__(self, db_session: Session):
        self.db = db_session

    def create_execution(
        self,
        execution_id: str,
        pipeline_name: str,
        runtime_params: Optional[Dict[str, Any]] = None,
        rate_limit: Optional[float] = None,
        parent_execution_id: Optional[str] = None,
        commit: bool = True,
        depth: int = 0,
        record_rate_limit: Optional[float] = None,
        triggered_by: Optional[str] = None,
        reason: Optional[str] = None,
    ) -> Execution:
        """
        Create new execution record.

        With ``commit=False`` the row is only flushed into the caller's transaction, so
        it is saved together with whatever else that transaction writes (see
        ``start.stage_execution``).

        Args:
            execution_id: Unique execution identifier
            pipeline_name: Name of the pipeline
            runtime_params: Runtime parameters for the pipeline
            rate_limit: The request's rate_limit override, if any (jobs/min)
            parent_execution_id: The execution whose hook started this one, if any
            commit: Commit now (default) or leave it to the caller
            depth: How many pipelines deep a ``start_pipeline`` chain this run is
            record_rate_limit: The request's record_rate_limit override (records/min)
            triggered_by: What started it, one of ``ExecutionTrigger`` (None: not said)
            reason: Why, in the words of whoever started it (kept, never logged)

        Returns:
            Created Execution object
        """
        params, records_count, pushed_records = split_pushed_records(
            pipeline_name, runtime_params or {}
        )
        execution = Execution(
            execution_id=execution_id,
            pipeline_name=pipeline_name,
            state=ExecutionState.PENDING,
            runtime_params=params,
            records_count=records_count,
            pushed_records=pushed_records,
            rate_limit=rate_limit,
            record_rate_limit=record_rate_limit,
            plan_complete=False,
            parent_execution_id=parent_execution_id,
            depth=depth,
            triggered_by=triggered_by,
            reason=reason,
        )

        self.db.add(execution)
        if not commit:
            self.db.flush()
        else:
            self.db.commit()
            self.db.refresh(execution)
        # "Why did this run start?": the answer, once, with the execution's id. Uncommitted
        # (a scheduler's stage_execution) it is "staged": the caller's commit may still fail.
        logger.info(
            "Execution %s of %s %s (triggered by %s)",
            execution_id,
            pipeline_name,
            "created" if commit else "staged",
            triggered_by or "unknown",
            extra={
                "event": "execution_created",
                "execution_id": execution_id,
                "pipeline_name": pipeline_name,
                "triggered_by": triggered_by,
                "parent_execution_id": parent_execution_id,
                "rate_limit": rate_limit,
                "record_rate_limit": record_rate_limit,
                "has_reason": reason is not None,
                "committed": commit,
            },
        )
        return execution

    def set_total_jobs(self, execution_id: str, total: int) -> None:
        self.db.query(Execution).filter(Execution.execution_id == execution_id).update(
            {"total_jobs": total}, synchronize_session=False
        )
        self.db.commit()

    def set_mode(self, execution_id: str, mode: str) -> None:
        """Record how the execution is dispatched: ``local`` or ``distributed``."""
        self.db.query(Execution).filter(Execution.execution_id == execution_id).update(
            {"mode": mode}, synchronize_session=False
        )
        self.db.commit()

    def store_job_counts(
        self, execution_id: str, counts: Mapping[str, int]
    ) -> Tuple[int, int, int]:
        """Write a count per job state onto the execution row; returns (dispatched,
        finished, failed), deduplicated jobs counting as finished."""
        columns = count_columns(counts)
        # One UPDATE, no read: the drive loop calls this every pass.
        self.db.query(Execution).filter(Execution.execution_id == execution_id).update(
            {getattr(Execution, name): value for name, value in columns.items()},
            synchronize_session=False,
        )
        self.db.commit()
        return columns["jobs_dispatched"], columns["jobs_completed"], columns["jobs_failed"]

    def get_state(self, execution_id: str) -> Optional[str]:
        """The execution's state, read fresh from the database (None if it does not exist).

        A one-column query: the planner and the drive loop ask about once a second, and
        loading the row for it is what they used to do.
        """
        state: Optional[str] = (
            self.db.query(Execution.state).filter(Execution.execution_id == execution_id).scalar()
        )
        return state

    def get_execution(self, execution_id: str, for_update: bool = False) -> Optional[Execution]:
        """
        Get execution by ID.

        Args:
            execution_id: Execution identifier
            for_update: If True, lock the row for update (prevents concurrent modifications)

        Returns:
            Execution object or None if not found
        """
        query = self.db.query(Execution).filter(Execution.execution_id == execution_id)
        if for_update:
            query = query.with_for_update()
        return query.first()

    def list_executions(
        self, page: "ExecutionPage", limit: Optional[int] = 50, offset: int = 0
    ) -> List[Execution]:
        """Executions, newest first, filtered by ``page`` (``limit`` None: all).

        Raises ``LookupError`` when ``page.before`` names no execution.
        """
        query = self.db.query(Execution)
        if page.pipeline is not None:
            query = query.filter(Execution.pipeline_name == page.pipeline)
        if page.states:
            query = query.filter(Execution.state.in_(page.states))
        if page.triggers:
            query = query.filter(Execution.triggered_by.in_(page.triggers))
        if page.since is not None:
            query = query.filter(Execution.created_at >= page.since)
        if page.until is not None:
            query = query.filter(Execution.created_at < page.until)
        if page.latest:
            newest = (
                self.db.query(Execution.pipeline_name, func.max(Execution.created_at).label("at"))
                .group_by(Execution.pipeline_name)
                .subquery()
            )
            query = query.join(
                newest,
                and_(
                    Execution.pipeline_name == newest.c.pipeline_name,
                    Execution.created_at == newest.c.at,
                ),
            )
        if page.active_since is not None:
            query = query.filter(
                or_(Execution.completed_at.is_(None), Execution.completed_at >= page.active_since)
            )
        if page.before is not None:
            cursor = (
                self.db.query(Execution.created_at)
                .filter(Execution.execution_id == page.before)
                .scalar()
            )
            if cursor is None:
                raise LookupError("before names no execution")
            query = query.filter(
                or_(
                    Execution.created_at < cursor,
                    and_(Execution.created_at == cursor, Execution.execution_id < page.before),
                )
            )
        return (
            # Ties by id, descending: the order of idx_executions_created_at, so no sort.
            query.order_by(Execution.created_at.desc(), Execution.execution_id.desc())
            .offset(offset)
            .limit(limit)
            .all()
        )

    def update_execution_state(
        self,
        execution_id: str,
        state: str,
        error_message: Optional[str] = None,
        notify: bool = True,
        unless_jobs_unfinished: bool = False,
        from_states: Optional[Tuple[str, ...]] = None,
        no_data: bool = False,
    ) -> Optional[Execution]:
        """Move an execution to ``state`` if it may get there from where it is now.

        One compare-and-set — ``UPDATE … WHERE state IN ExecutionState.FROM[state]`` — so
        of two concurrent transitions only a legal one lands. It used to read, then write
        unconditionally: a ``/cancel`` that landed before the planner's ``running`` was
        overwritten (the cancelled run went ahead in full), a pause racing the end of a run
        turned ``completed`` back into ``paused``, and the drive loop's final state could
        overwrite a cancel.

        Args:
            execution_id: Execution identifier
            state: New state (one of ``ExecutionState.ALL``)
            error_message: Optional error message if failed
            notify: Tell the terminal listeners (lifecycle hooks) when the state is
                terminal. False when the caller finishes the transition first (cancel
                also cancels the jobs) and calls :meth:`notify_terminal` itself.
            unless_jobs_unfinished: Refuse while any job is pending, dispatched or
                running — the drive loop's end, so jobs requeued by ``/retry-failed``
                after it counted them keep the execution open.
            from_states: Narrow the states it may come from (within
                ``ExecutionState.FROM[state]``): the planner moves ``pending -> running``
                only, so a pause that landed first is not taken for a /resume.
            no_data: Whether the execution had nothing to move (``no_data``), written
                with any terminal state in the same write, so the end hooks see it.

        Returns:
            The updated Execution, or None if it does not exist or the transition was
            refused (the execution is in a state ``state`` cannot be entered from).
        """
        allowed = ExecutionState.FROM.get(state)
        if allowed is None:
            raise ValueError(f"Unknown execution state {state!r}")
        if from_states is not None:
            allowed = tuple(s for s in allowed if s in from_states)
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        values: Dict[Any, Any] = {"state": state, "updated_at": now}
        if error_message:
            values["error_message"] = error_message
        if state == ExecutionState.RUNNING:
            # The first time only: a resume or a reopen keeps when the run began.
            values["started_at"] = func.coalesce(Execution.started_at, utc_now())
        if state in self.TERMINAL_STATES:
            values["completed_at"] = utc_now()  # one clock for every manager
            # Written on every end, so the flag always describes the latest one (a run
            # reopened by /retry-failed that then fetches records is no longer no_data).
            values["no_data"] = no_data

        query = self.db.query(Execution).filter(
            Execution.execution_id == execution_id, Execution.state.in_(allowed)
        )
        if unless_jobs_unfinished:
            # Locked first, so the UPDATE's own view of the jobs is from after a
            # /retry-failed that held the row.
            JobManager(self.db).lock_execution(execution_id)
            query = query.filter(
                ~exists().where(
                    Job.execution_id == execution_id,
                    Job.state.in_(JobState.UNFINISHED),
                )
            )
        won = query.update(values, synchronize_session=False)
        self.db.commit()

        # The commit expired every loaded object, so this reads the row fresh.
        execution = self.get_execution(execution_id)
        if execution is None:
            return None
        if not won:
            logger.info(
                "Execution is %s; not moving it to %s",
                execution.state,
                state,
                extra={
                    "event": "execution_transition_refused",
                    "execution_id": execution_id,
                    "state": execution.state,
                    "requested_state": state,
                },
            )
            return None

        if notify and state in self.TERMINAL_STATES:
            if state != ExecutionState.COMPLETED:
                # Nothing will send the jobs no worker has started: left pending, neither
                # /retry-failed nor /cancel reached them. Before the hooks, which count them.
                JobManager(self.db).cancel_unstarted_jobs(execution_id, only_if_ended=True)
            self.notify_terminal(execution_id, state)

        return execution

    def notify_terminal(self, execution_id: str, state: str) -> None:
        """Tell the terminal listeners (lifecycle hooks); never raises into the caller."""
        for listener in list(_terminal_listeners):
            try:
                listener(self.db.get_bind(), execution_id, state)
            except Exception:
                logger.warning(
                    "Terminal-state listener failed",
                    exc_info=True,
                    extra={"event": "terminal_listener_error", "execution_id": execution_id},
                )

    def set_rate_limit(self, execution_id: str, rate_limit: Optional[float]) -> None:
        """Persist the rate limit the execution runs at, so a resume reuses it.

        Not over a rate changed mid-run (``PATCH …/rate-limit`` landing while it planned).
        """
        self._set_planned_rate(execution_id, "rate_limit", rate_limit)

    def set_record_rate_limit(self, execution_id: str, rate: Optional[float]) -> None:
        """Persist the record rate limit (records/min) the run's workers send at."""
        self._set_planned_rate(execution_id, "record_rate_limit", rate)

    def _set_planned_rate(self, execution_id: str, column: str, rate: Optional[float]) -> None:
        # Planning writes a rate unless a PATCH changed that one. A changed rate is never
        # NULL (a lifted one is saved as 0), so a NULL column after a change is one the
        # PATCH left out: planning still fills it.
        current = getattr(Execution, column)
        self.db.query(Execution).filter(
            Execution.execution_id == execution_id,
            or_(Execution.rate_limit_changed_at.is_(None), current.is_(None)),
        ).update({column: rate}, synchronize_session=False)
        self.db.commit()

    def lock(self, execution_id: str) -> None:
        """Lock the execution's row until the transaction ends."""
        self.db.query(Execution.execution_id).filter(
            Execution.execution_id == execution_id
        ).with_for_update().first()

    def changed_rate_limit(self, execution_id: str) -> Tuple[bool, Optional[float]]:
        """Whether the job rate was changed mid-run, and the rate (jobs/min; None: none)."""
        row = (
            self.db.query(Execution.rate_limit_changed_at, Execution.rate_limit)
            .filter(Execution.execution_id == execution_id)
            .first()
        )
        if row is None or row[0] is None:
            return False, None
        rate: Optional[float] = row[1]
        return True, rate or None

    def get_rate_limit(self, execution_id: str) -> Optional[float]:
        """The job rate saved on the execution (jobs/min; 0: unlimited, None: not said)."""
        rate: Optional[float] = (
            self.db.query(Execution.rate_limit)
            .filter(Execution.execution_id == execution_id)
            .scalar()
        )
        return rate

    def get_record_rate_limit(self, execution_id: str) -> Optional[float]:
        """The record rate limit the execution was planned with (None: none)."""
        rate: Optional[float] = (
            self.db.query(Execution.record_rate_limit)
            .filter(Execution.execution_id == execution_id)
            .scalar()
        )
        return rate

    def claim_hooks(self, execution_id: str) -> bool:
        """Claim the right to fire this execution's lifecycle hooks. True exactly once.

        ``UPDATE ... SET hooks_fired_at = now WHERE hooks_fired_at IS NULL``: of any
        number of callers (two manager pods, a cancel racing the drive loop's end) one
        gets the row.
        """
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        claimed = (
            self.db.query(Execution)
            .filter(
                Execution.execution_id == execution_id,
                Execution.hooks_fired_at.is_(None),
                # Checked in the same statement: a /retry-failed reopening the execution
                # between the caller's check and this claim must not take the claim the
                # retried run's real end needs.
                Execution.state.in_(ExecutionState.TERMINAL),
            )
            .update({"hooks_fired_at": now}, synchronize_session=False)
        )
        self.db.commit()
        return claimed == 1

    def finish_hooks(self, execution_id: str, error: Optional[str]) -> None:
        """Record that the claimed hooks returned, with what failed in them, if
        anything (never touches ``state``)."""
        self.db.query(Execution).filter(Execution.execution_id == execution_id).update(
            {"hook_error": error, "hooks_finished_at": utc_now()}, synchronize_session=False
        )
        self.db.commit()

    def pause_execution(self, execution_id: str) -> Optional[Execution]:
        """Pause a pending or running execution. None if missing or in any other state."""
        return self.update_execution_state(execution_id, ExecutionState.PAUSED)

    def resume_execution(self, execution_id: str) -> Optional[Execution]:
        """Resume a paused execution. None if missing or not paused."""
        if (execution := self.get_execution(execution_id)) is None:
            return None
        if execution.state != ExecutionState.PAUSED:
            return None
        return self.update_execution_state(execution_id, ExecutionState.RUNNING)

    # States an execution can be in, and the ones it never leaves on its own.
    STATES = ExecutionState.ALL
    TERMINAL_STATES = ExecutionState.TERMINAL

    def cancel_execution(self, execution_id: str, notify: bool = True) -> Optional[Execution]:
        """Mark a pending, running or paused execution ``cancelled``.

        Returns None if it does not exist or is already finished. Cancelling its jobs
        is the caller's job (see ``JobManager.cancel_unstarted_jobs``): this only moves the
        execution, which is what stops its dispatch loop and its planner. A caller that
        cancels the jobs passes ``notify=False`` and calls :meth:`notify_terminal` after,
        so the hooks' summary counts them.
        """
        return self.update_execution_state(
            execution_id, ExecutionState.CANCELLED, error_message="Cancelled", notify=notify
        )

    def mark_plan_complete(self, execution_id: str, *, distributed: Optional[bool] = None) -> None:
        """Record that every job of the execution is saved (planning finished).

        A run another pipeline's job started drops its copy of the pushed records with it
        (``pipeline_starts.records``): the saved jobs carry them now.
        """
        self.db.query(Execution).filter(Execution.execution_id == execution_id).update(
            {"plan_complete": True, "distributed_plan": distributed}, synchronize_session=False
        )
        self.db.query(PipelineStart).filter(
            PipelineStart.execution_id == execution_id, PipelineStart.records_count.isnot(None)
        ).update({"records": null()}, synchronize_session=False)
        self.db.commit()

    def reopen_execution(self, execution_id: str) -> Optional[Execution]:
        """Move a settled (terminal) execution back to running so a dispatch loop can
        resume it. None if it does not exist or is not terminal — a pending or running
        execution already has a planner or a loop that will pick its requeued jobs up.

        Compare-and-set, so a ``/retry-failed`` racing the drive loop's end either finds
        the execution still open (its loop sees the requeued jobs) or reopens it after
        the loop settled it (the caller then starts a loop) — never ``running`` with
        no loop. The caller has requeued the jobs in this transaction, under
        :meth:`JobManager.lock_execution`: committed on their own, a run just ended
        cancelled them.
        """
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        reopened = (
            self.db.query(Execution)
            .filter(
                Execution.execution_id == execution_id,
                Execution.state.in_(ExecutionState.TERMINAL),
            )
            .update(
                {
                    "state": ExecutionState.RUNNING,
                    # Kept: the retry is the same run. Filled only on a row from before
                    # the column, like update_execution_state's move to running.
                    "started_at": func.coalesce(Execution.started_at, utc_now()),
                    "completed_at": None,
                    "error_message": None,
                    # Its next end fires the hooks again (they reported the run before
                    # the retry).
                    "hooks_fired_at": None,
                    "hooks_finished_at": None,
                    "hook_error": None,
                    # Its next end decides again whether it had any data.
                    "no_data": False,
                    "updated_at": now,
                },
                synchronize_session=False,
            )
        )
        self.db.commit()
        if not reopened:
            return None
        return self.get_execution(execution_id)  # fresh: the commit expired it

    def claim_driver(
        self,
        execution_id: str,
        driver_id: str,
        lease_seconds: float,
        in_states: Optional[Sequence[str]] = None,
    ) -> bool:
        """Take ownership of dispatching this execution. True if this driver owns it.

        Succeeds when nobody owns it, this driver already does, or the owner's
        heartbeat is older than ``lease_seconds`` (its loop died). With ``in_states``,
        only while the execution is in one of them: the drive loop claims only a running
        run, so a loop standing by does not take a cancelled run's lease once it goes
        stale (it checked the state only between tries). A row lease rather
        than a Postgres advisory lock: a session lock held by a force-killed pod stays
        on its zombie connection until TCP keepalive notices (hours), blocking every
        resume in between.
        """
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        stale = now - timedelta(seconds=lease_seconds)
        query = self.db.query(Execution).filter(
            Execution.execution_id == execution_id,
            or_(
                Execution.driver_id.is_(None),
                Execution.driver_id == driver_id,
                Execution.driver_heartbeat_at < stale,
            ),
        )
        if in_states is not None:
            query = query.filter(Execution.state.in_(list(in_states)))
        claimed = query.update(
            {"driver_id": driver_id, "driver_heartbeat_at": now},
            synchronize_session=False,
        )
        self.db.commit()
        return claimed == 1

    def heartbeat_driver(self, execution_id: str, driver_id: str) -> bool:
        """Refresh this driver's lease. False if another loop has taken over."""
        return self.heartbeat_snapshot(execution_id, driver_id) is not None

    def heartbeat_snapshot(
        self, execution_id: str, driver_id: str, *, renew: bool = True
    ) -> Optional[DriverSnapshot]:
        """Read the current controls and ownership. Idle polls can skip the lease write."""
        owned = (Execution.execution_id == execution_id, Execution.driver_id == driver_id)
        columns = (
            Execution.state,
            Execution.rate_limit_changed_at,
            Execution.rate_limit,
            Execution.record_rate_limit,
        )
        if renew:
            row = self.db.execute(
                update(Execution)
                .where(*owned)
                .values(driver_heartbeat_at=datetime.now(timezone.utc).replace(tzinfo=None))
                .returning(*columns)
                .execution_options(synchronize_session=False)
            ).first()
        else:
            row = self.db.execute(select(*columns).where(*owned)).first()
        self.db.commit()  # Release the connection before sleeping, including after a SELECT.
        if row is None:
            return None
        return DriverSnapshot(row[0], row[1] is not None, row[2], row[3])

    def release_drivers_on_host(self, hostname: str) -> int:
        """Free every lease held on ``hostname``: a dispatch loop's (``<host>:<pid>:<rand>``),
        a planner's (``plan:<host>:…``) and a recovery's (``recover:<host>:…``).

        Called once at manager startup: such holders belonged to a previous process
        on this host and are dead. Two live managers sharing a hostname would only
        hand an execution over — the old loop's next heartbeat fails and it stops.
        A planner lease used to be left to expire, so an execution whose planning
        the restart cut short waited ``DRIVER_LEASE_SECONDS`` before recovery failed it.
        """
        released = (
            self.db.query(Execution)
            .filter(
                or_(
                    Execution.driver_id.like(f"{hostname}:%"),
                    Execution.driver_id.like(f"plan:{hostname}:%"),
                    Execution.driver_id.like(f"recover:{hostname}:%"),
                )
            )
            .update({"driver_id": None, "driver_heartbeat_at": None}, synchronize_session=False)
        )
        self.db.commit()
        return released

    def release_driver(self, execution_id: str, driver_id: str) -> None:
        """Give up ownership (only if still the owner), so a resume needn't wait out the lease."""
        self.db.query(Execution).filter(
            Execution.execution_id == execution_id, Execution.driver_id == driver_id
        ).update({"driver_id": None, "driver_heartbeat_at": None}, synchronize_session=False)
        self.db.commit()

    def get_interrupted_executions(self) -> List[Execution]:
        """
        Find executions that were running when the service crashed.

        These are executions in 'running' state that need to be resumed, plus
        'pending' ones whose planning never finished: the manager can die between
        creating the record and marking it running, which used to leave the execution
        pending forever.

        Returns:
            List of Execution objects to recover
        """
        return (
            self.db.query(Execution)
            .filter(
                or_(
                    Execution.state == ExecutionState.RUNNING,
                    and_(
                        Execution.state == ExecutionState.PENDING,
                        Execution.plan_complete.is_(False),
                    ),
                )
            )
            .all()
        )
