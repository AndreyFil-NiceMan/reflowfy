// The live deployment: what the API (and the manager routes it forwards) answers, mapped onto the
// console's types. The answers' types are generated from the API's OpenAPI document
// (`schema.ts`, from reflowfy/contracts), so reading a field the API does not declare fails the
// build. Fields the backend does not keep yet stay null or zero here, never invented;
// BACKEND_GAPS.md lists them.
import { ApiError, api, call, serverNow, type Query } from './client'
import { stringify, TypedNumber } from '../lib/exactJson'
import { noRoute, schedulesOf } from '../lib/pipelines'
import { isOpen, isOver } from '../lib/states'
import type * as A from './schema'
import { JOB_STATES } from './types'
import type {
  ArchivedDlqJob,
  ChildRun,
  DlqJob,
  ErrorGroup,
  Execution,
  ExecutionMode,
  HealthComponent,
  Job,
  JobState,
  LimitChange,
  ParamType,
  Pipeline,
  RunOptions,
  Schedule,
  StepStat,
  SystemHealth,
  WorkerProcess,
  IdlePeriod,
} from './types'

type Row = Record<string, unknown>

const str = (v: unknown, d = ''): string => (typeof v === 'string' ? v : d)
const obj = (v: unknown): Row => (v && typeof v === 'object' && !Array.isArray(v) ? (v as Row) : {})
/** The manager writes naive UTC timestamps; read them as UTC, not local time. */
export const iso = (v: unknown): string | null => {
  if (typeof v !== 'string') return null
  return /(?:[zZ]|[+-]\d\d:?\d\d)$/.test(v) ? v : `${v}Z`
}
/** None from a manager that does not record them, or from history. */
const idlePeriods = (all: A.IdlePeriod[] | undefined) =>
  (all ?? []).map((p) => ({
    ended_at: iso(p.ended_at)!,
    reopened_at: iso(p.reopened_at)!,
    state: (p.state ?? null) as IdlePeriod['state'],
    total_jobs: p.total_jobs ?? null,
    jobs_completed: p.jobs_completed ?? null,
    jobs_failed: p.jobs_failed ?? null,
    jobs_running: p.jobs_running ?? null,
    jobs_requeued: p.jobs_requeued ?? null,
    records_requeued: p.records_requeued ?? null,
    error_type: p.error_type ?? null,
  }))

// ---- Pipelines -----------------------------------------------------------------------------

/** The API names a parameter's type after JSON ("integer", "array"); the console after Python. */
const PARAM_TYPES: Record<string, ParamType> = {
  string: 'str',
  integer: 'int',
  number: 'float',
  boolean: 'bool',
  array: 'list',
  object: 'dict',
}

// `describe_steps` says sync / async / per_record; a whole-batch sync step reads as batch here.
const STEP_KINDS: Record<string, Pipeline['transformations'][number]['mode']> = { sync: 'batch', async: 'async', per_record: 'per_record' }

function describeSource(raw: A.SourceInfo | null | undefined): Pipeline['source'] {
  if (!raw) return { type: 'source', summary: 'Source · set when the run plans' }
  const type = raw.type || 'source'
  const database = /^(\w+)(?:\+\w+)?:/.exec(str(raw.config?.connection_url))?.[1]
  const bits = Object.entries(raw.config ?? {})
    .filter(([, v]) => v !== null && v !== '' && typeof v !== 'object')
    .slice(0, 3)
    .map(([k, v]) => `${k}=${String(v)}`)
  return { type, summary: [type, ...(bits.length ? [bits.join(' ')] : [])].join(' · '), ...(database ? { database } : {}) }
}

function describeDestination(raw: A.DestinationInfo | null | undefined): Pipeline['destination'] {
  const type = raw?.type || 'destination'
  return { type, summary: raw ? `${type} · define_destination` : 'Destination · chosen per job' }
}

export function toPipeline(r: A.ListedPipeline, schedules: Schedule[]): Pipeline {
  const name = r.name
  const push = r.kind === 'push'
  const retry = r.job_retry
  return {
    name,
    // Root pipelines are tagged `pipelines` in Swagger too.
    folder: r.folder || 'pipelines',
    kind: push ? 'push' : 'pull',
    description: r.description ?? '',
    // `source` / `destination` are null when they can't be told without a run.
    source: describeSource(r.source),
    destination: describeDestination(r.destination),
    transformations: (r.steps ?? (r.transformations ?? []).map((name) => ({ name, mode: 'sync' as const }))).map((t) => ({
      name: t.name,
      mode: STEP_KINDS[t.mode] ?? ('batch' as const),
    })),
    // A push pipeline declares `records` for /run; the run form has its own box for them.
    parameters: r.parameters
      .filter((p) => !(push && p.name === 'records'))
      .map((p) => ({
        name: p.name,
        // A day or a moment is text with a format; an older API sends none, and the field stays text.
        type: p.format === 'date' ? 'date' : p.format === 'date-time' ? 'datetime' : (PARAM_TYPES[p.type] ?? (p.type as ParamType)),
        required: p.required,
        description: p.description ?? '',
        default: p.default ?? undefined,
        choices: p.choices ?? undefined,
        timezone: p.timezone ?? undefined,
        text_format: p.text_format ?? undefined,
      })),
    rate_limit: r.rate_limit ?? null,
    record_rate_limit: r.record_rate_limit ?? null,
    computes_rate_limit: r.computes_rate_limit,
    computes_record_rate_limit: r.computes_record_rate_limit,
    enable_duplicate_records: r.enable_duplicate_records,
    dedup_key: r.dedup_key ?? null,
    job_retry: retry
      ? {
          max_retries: retry.max_retries,
          backoff_seconds: retry.backoff_seconds,
          multiplier: retry.multiplier,
          max_backoff_seconds: retry.max_backoff_seconds,
        }
      : null,
    records_per_job: r.records_per_job ?? null,
    end_hooks: r.end_hooks,
    schedules: schedulesOf(name, schedules),
    run_path: r.run_path,
  }
}

export function toSchedule(r: A.ScheduleRow, executions: Execution[]): Schedule {
  const last = r.last_execution_id ?? null
  const e = last ? executions.find((x) => x.execution_id === last) : undefined
  return {
    pipeline_name: r.pipeline_name,
    schedule_name: r.schedule_name,
    cron: r.cron_expression,
    // A manager before the field read every cron in UTC.
    timezone: r.timezone ?? 'UTC',
    description: '',
    enabled: r.enabled,
    paused: r.paused,
    paused_at: iso(r.paused_at),
    paused_reason: r.paused_reason ?? null,
    next_run_at: iso(r.next_run_at) ?? '',
    last_run_at: iso(r.last_triggered_at),
    last_execution_id: last,
    last_state: r.last_execution_state ?? e?.state ?? null,
    params: r.runtime_params ?? {},
    upcoming_runs: (r.upcoming_runs ?? []).map((t) => iso(t) ?? '').filter(Boolean),
  }
}

// ---- Executions ----------------------------------------------------------------------------

/** A row of `GET /analytics/executions` (a live run from Postgres or a finished one from
 * ClickHouse) as the list draws any run: it carries the counts of `GET /executions` under the
 * same names. */
export function fromHistory(r: A.HistoryExecution, prev: Execution | undefined, scheduled: Set<string>, dlq: Set<string>, watched = false): Execution {
  return toExecution(
    {
      ...r,
      total_jobs: r.total_jobs ?? 0,
      jobs_dispatched: 0,
      jobs_completed: r.jobs_completed ?? 0,
      jobs_failed: r.jobs_failed ?? 0,
      deduplicated_jobs: r.deduplicated_jobs ?? 0,
      updated_at: null,
      completed_at: r.completed_at ?? null,
      triggered_by: (r.triggered_by ?? null) as A.ExecutionSummary['triggered_by'],
    },
    prev,
    scheduled,
    dlq,
    watched,
  )
}

/** The jobs a cancelled or failed run left to finish: those /stats counted once it had ended, less
 * the ones that ended since. What it counted while the run was open says nothing of its end. */
function stillRunning(prev: Execution | undefined, rest: number): number {
  if (!prev || !isOver(prev.state)) return 0
  const { pending, dispatched, running, cancelled } = prev.jobs
  return Math.min(running, Math.max(0, rest - pending - dispatched - cancelled))
}

/** A row of `GET /executions`. The list carries finished-job counts only; the in-flight split
 * comes from `/stats` once the execution is open (`withStats`). `watched`: its `/stats` goes on being
 * read, so what that says of a run that ended does not go stale: a running job can end as cancelled,
 * which no row tells. */
export function toExecution(r: A.ExecutionSummary & { runtime_params?: A.ExecutionRow['runtime_params'] }, prev: Execution | undefined, scheduled: Set<string>, dlq: Set<string>, watched = false): Execution {
  const id = r.execution_id
  const state = r.state
  const planned = r.plan_complete ?? (r.total_jobs > 0 || state === 'completed')
  // The row counts its jobs once all are planned: until then keep what /stats counted.
  const total = r.total_jobs || (planned ? 0 : (prev?.total_jobs ?? 0))
  const failed = r.jobs_failed
  const deduplicated = r.deduplicated_jobs
  // The row counts a deduplicated job as completed too; `/stats` and the console keep them apart.
  const completed = Math.max(0, r.jobs_completed - deduplicated)
  const finished = completed + failed + deduplicated
  const rest = Math.max(0, total - finished)
  const open = isOpen(state)
  // What is in flight, and what was cancelled, is only in /stats: keep what it last said, as far as
  // jobs are left.
  const kept = open ? Math.min(prev?.jobs.cancelled ?? 0, rest) : 0
  const running = open ? Math.min(prev?.jobs.running ?? 0, rest - kept) : watched ? stillRunning(prev, rest) : 0
  const dispatched = open ? Math.min(prev?.jobs.dispatched ?? 0, rest - kept - running) : 0
  const jobs: Record<JobState, number> = {
    completed,
    failed,
    deduplicated,
    running,
    dispatched,
    pending: open ? rest - kept - running - dispatched : 0,
    // What is left of a run that ended was cancelled with it.
    cancelled: open ? kept : rest - running,
  }
  const parent = r.parent_execution_id ?? null
  const hooks =
    r.hooks_fired_at || r.hook_error
      ? { fired_at: iso(r.hooks_fired_at), finished_at: iso(r.hooks_finished_at), error: r.hook_error ?? null }
      : null
  return {
    execution_id: id,
    pipeline_name: r.pipeline_name,
    state,
    mode: r.mode === 'local' || r.mode === 'distributed' ? r.mode : null,
    // The row says (executions.triggered_by); rows from before the column: a guess.
    triggered_by: r.triggered_by
      ? r.triggered_by
      : parent
        ? 'pipeline_start'
        : scheduled.has(id)
          ? 'schedule'
          : dlq.has(id)
            ? 'dlq'
            : null,
    created_at: iso(r.created_at) ?? '',
    started_at: iso(r.started_at),
    completed_at: iso(r.completed_at),
    idle_periods: idlePeriods(r.idle_periods),
    // History rows do not say. A run only completes on a whole plan; one that failed or was
    // cancelled with no job counted ended while planning.
    plan_complete: planned,
    total_jobs: total,
    jobs,
    jobs_retry_scheduled: prev?.jobs_retry_scheduled ?? 0,
    // NULL on executions from before the rollup: their totals were never kept.
    records_known: typeof r.records_in === 'number',
    records_in: r.records_in ?? 0,
    records_out: r.records_out ?? 0,
    records_skipped: r.records_skipped ?? 0,
    records_deduplicated: r.records_deduplicated ?? 0,
    records_failed: r.records_failed ?? 0,
    rate_limit: r.rate_limit ?? null,
    record_rate_limit: r.record_rate_limit ?? null,
    reason: r.reason ?? null,
    in_flight: jobs.dispatched + jobs.running,
    max_in_flight: prev?.max_in_flight ?? 1000,
    checkpoints_total: prev?.checkpoints_total ?? 0,
    checkpoints_done: prev?.checkpoints_done ?? 0,
    depth: r.depth ?? 0,
    parent_execution_id: parent,
    children: prev?.children ?? [],
    child_counts: prev?.child_counts ?? {},
    hooks,
    error_message: r.error_message ?? null,
    // A list row has no runtime_params: keep what /stats gave rather than blank them each poll.
    runtime_params: r.runtime_params ?? prev?.runtime_params ?? {},
    rate_history: prev?.rate_history ?? [],
    record_rate: prev?.record_rate ?? null,
    stats_read: prev?.stats_read ?? false,
  }
}

/** `GET /executions/{id}/stats`: the per-state split, checkpoints and child runs. */
export function withStats(e: Execution, s: A.ExecutionStats): Execution {
  const jobs: Record<JobState, number> = {
    pending: s.jobs_pending,
    // jobs_dispatched counts every job a message went out for; dispatched-and-unclaimed is
    // what is left once the later states are taken out.
    dispatched: Math.max(0, s.jobs_dispatched - s.jobs_running - s.jobs_completed - s.jobs_failed - s.deduplicated_jobs - s.jobs_cancelled),
    running: s.jobs_running,
    completed: s.jobs_completed,
    failed: s.jobs_failed,
    deduplicated: s.deduplicated_jobs,
    cancelled: s.jobs_cancelled,
  }
  const children: ChildRun[] = s.child_pipelines.runs.map((c) => ({
    execution_id: c.execution_id,
    pipeline_name: c.pipeline_name,
    status: c.status,
    state: c.state ?? null,
    records: c.records ?? null,
    depth: c.depth,
    error: c.error ?? null,
  }))
  const hooks = s.hooks
  return {
    ...e,
    state: s.state,
    // With the state and plan it belongs to: the row this run was opened from may be older.
    started_at: s.started_at === undefined ? e.started_at : iso(s.started_at),
    completed_at: iso(s.completed_at),
    idle_periods: idlePeriods(s.idle_periods),
    // total_jobs is 0 until every job is planned, and stays 0 when planning fails.
    total_jobs: s.total_jobs || JOB_STATES.reduce((n, x) => n + jobs[x], 0),
    jobs,
    jobs_retry_scheduled: s.jobs_retry_scheduled,
    in_flight: jobs.dispatched + jobs.running,
    max_in_flight: s.max_in_flight,
    rate_history: s.jobs_per_minute,
    record_rate: s.record_rate ?? null,
    stats_read: true,
    checkpoints_total: s.checkpoints.length,
    checkpoints_done: s.checkpoints.filter((c) => c.state === 'completed').length,
    children,
    child_counts: s.child_pipelines.counts,
    hooks: hooks.fired_at || hooks.error ? { fired_at: iso(hooks.fired_at), finished_at: iso(hooks.finished_at), error: hooks.error } : null,
    error_message: s.error_message ?? null,
    mode: s.mode === 'local' || s.mode === 'distributed' ? s.mode : e.mode,
    plan_complete: s.plan_complete ?? e.plan_complete,
    records_known: typeof s.records_in === 'number',
    records_in: s.records_in ?? 0,
    records_out: s.records_out ?? 0,
    records_skipped: s.records_skipped ?? 0,
    records_deduplicated: s.records_deduplicated ?? 0,
    records_failed: s.records_failed ?? 0,
    // A running execution's limits can be changed (PATCH …/rate-limit).
    rate_limit: s.rate_limit ?? null,
    record_rate_limit: s.record_rate_limit ?? null,
    reason: s.reason ?? null,
    // List rows leave runtime_params out; /stats is the only route that carries them.
    runtime_params: s.runtime_params ?? e.runtime_params,
  }
}

// ---- Jobs and errors -----------------------------------------------------------------------

const ERROR_WORDS = /Error|Exception|Exit|Interrupt|Timeout/

/** "Type: message" (the type may carry its module path) is how a job's error reads; anything
 * else is grouped under its first line. */
export function splitError(text: string | null, fallbackType?: string | null): { type: string; message: string } {
  const first = (text ?? '').split('\n')[0].trim()
  const colon = first.indexOf(':')
  const parts = colon > 0 ? first.slice(0, colon).split('.') : []
  const type = parts.pop() ?? ''
  // Module segments, then a class name holding one of the words after its first letter.
  const modules = parts.every((m) => /^[a-z_]\w*$/.test(m))
  if (modules && /^[A-Z]\w*$/.test(type) && ERROR_WORDS.test(type.slice(1))) {
    return { type, message: first.slice(colon + 1).trim() }
  }
  return { type: fallbackType || 'Error', message: first || 'No message' }
}

function sliceOf(payload: Row): { type: string; slice: string } {
  const source = obj(payload.source)
  const config = obj(source.config)
  const bits = Object.entries(config)
    .filter(([, v]) => v === null || v instanceof TypedNumber || ['string', 'number', 'boolean'].includes(typeof v))
    .slice(0, 3)
    .map(([k, v]) => `${k}=${String(v)}`)
  return { type: str(source.type), slice: bits.join(' ') }
}


const STEP_MODES: StepStat['mode'][] = ['sync', 'async', 'per_record', 'skipped', 'route', 'validate']

function toStep(x: A.StepStats | A.HistoryStep): StepStat {
  return {
    name: x.name,
    // Stored by the worker that ran the job: one of another version reads as sync.
    mode: STEP_MODES.find((m) => m === x.mode) ?? 'sync',
    records_in: x.records_in,
    records_out: x.records_out,
    duration_ms: x.duration_ms,
    concurrency: x.concurrency ?? null,
    skip_reasons: x.skip_reasons ?? {},
  }
}

export function toJob(r: A.JobRow): Job {
  const s: A.JobStats = r.stats ?? {}
  const times = s.transformation_times ?? {}
  const started = iso(r.dispatched_at) ?? iso(r.created_at)
  const ended = iso(r.completed_at)
  return {
    job_id: r.job_id,
    execution_id: r.execution_id,
    state: r.state,
    batch_number: r.batch_number ?? 0,
    attempts: r.attempts,
    created_at: iso(r.created_at) ?? '',
    updated_at: iso(r.updated_at) ?? '',
    duration_ms:
      typeof s.duration_seconds === 'number'
        ? Math.round(s.duration_seconds * 1000)
        : // A job that never started waited until it was cancelled; it did not run that long.
          r.attempts > 0 && started && ended
          ? Date.parse(ended) - Date.parse(started)
          : null,
    // Without a type, the message of a cancelled job says why it stopped: it did not fail.
    error_type: s.error_type ?? (r.error_message && r.state !== 'cancelled' ? splitError(r.error_message).type : null),
    error_message: r.error_message ?? null,
    error_traceback: r.error_traceback ?? null,
    source: sliceOf(r.job_payload),
    payload: Object.keys(r.job_payload).length > 0 ? r.job_payload : null,
    payload_truncated: obj(r.job_payload._truncated) as Record<string, number>,
    stored: r.stats ?? null,
    stats: {
      records_fetched: s.records_input ?? 0,
      records_sent: s.records_output ?? 0,
      records_left: s.records_left ?? null,
      records_skipped: s.records_skipped ?? 0,
      records_deduplicated: s.records_deduplicated ?? 0,
      records_failed: s.records_failed ?? 0,
      record_skip_reasons: s.record_skip_reasons ?? {},
      // stats.steps (what each step did); jobs from before it kept only the times, not the records.
      steps: s.steps
        ? s.steps.map(toStep)
        : Object.entries(times).map(([name, secs]) => ({
            name,
            mode: 'batch' as const,
            records_in: null,
            records_out: null,
            duration_ms: Math.round(secs * 1000),
            concurrency: null,
            skip_reasons: {},
          })),
      timeline: (s.timeline ?? []).map((t) => ({
        step: t.step,
        start_ms: t.start_ms,
        duration_ms: t.duration_ms,
        mode: t.mode ?? null,
        records_in: t.records_in ?? null,
        records_out: t.records_out ?? null,
        failed: t.failed === true,
      })),
      step_retries: s.step_retries ?? {},
      retry_count: s.retry_count ?? 0,
      trace_id: s.trace_id ?? null,
      error_history: (s.error_history ?? []).map((h) => ({ type: h.type, message: h.message, at: iso(h.at) ?? '', trace_id: h.trace_id ?? null })),
      retry_scheduled: s.retry_scheduled === true,
      retry_in_seconds: s.retry_in_seconds ?? null,
      skip_reason: s.skip_reason ?? null,
      started_pipelines: s.started_pipelines ?? {},
      destinations: s.destinations ?? null,
      destinations_failed_optional: s.destinations_failed_optional ?? null,
      destination_type: s.destination_type ?? null,
      send_ms: s.destination_write_time ? Math.round(s.destination_write_time * 1000) : null,
    },
  }
}

/** One finished attempt of `GET /analytics/jobs/{id}`, as the job drawer draws a job. */
export function fromAttempt(a: A.HistoryJobAttempt): Job {
  return {
    job_id: a.job_id,
    execution_id: a.execution_id,
    // History names a job dropped by SkipJob `skipped`; its row in Postgres says completed.
    state: a.outcome === 'skipped' ? 'completed' : (a.outcome as Job['state']),
    batch_number: null,
    attempts: a.attempts,
    created_at: a.created_at,
    updated_at: a.completed_at,
    duration_ms: a.duration_ms,
    error_type: a.error_type,
    error_message: a.error_message,
    error_traceback: a.error_traceback,
    source: null,
    payload: null,
    payload_truncated: {},
    stored: a,
    stats: {
      records_fetched: a.records_input,
      records_sent: a.records_output,
      records_skipped: a.records_skipped,
      records_deduplicated: a.records_deduplicated,
      record_skip_reasons: sumReasons(a.steps),
      steps: a.steps.map(toStep),
      timeline: [],
      step_retries: a.step_retries,
      retry_count: a.retry_count,
      trace_id: a.trace_id,
      error_history: a.error_history.map((h) => ({ type: h.type, message: h.message, at: h.at ?? '', trace_id: h.trace_id })),
      retry_scheduled: false,
      retry_in_seconds: null,
      skip_reason: a.skip_reason,
      started_pipelines: Object.fromEntries(Object.entries(a.started_pipelines).map(([name, runs]) => [name, { runs, records: null }])),
      destinations: null,
      destination_type: a.destination_type,
      send_ms: null,
    },
  }
}

function sumReasons(steps: A.HistoryStep[]): Record<string, number> {
  const total: Record<string, number> = {}
  for (const s of steps) for (const [reason, n] of Object.entries(s.skip_reasons)) total[reason] = (total[reason] ?? 0) + n
  return total
}

/** The most rows the history gives at once. */
const HISTORY_PAGE = 200

/** The failed attempts (newest first) of a run with this many failed jobs, as `/errors` groups them.
 * None if they are of other jobs too: those a retry completed, and nothing says which they are. */
function groupAttempts(attempts: A.HistoryJob[], failed: number): A.ErrorGroup[] {
  const last = new Map<string, A.HistoryJob>()
  for (const j of attempts) if (!last.has(j.job_id)) last.set(j.job_id, j)
  if (last.size !== failed) return []
  const groups = new Map<string | null, A.ErrorGroup>()
  for (const j of last.values()) {
    const g = groups.get(j.error_type)
    if (g) {
      g.count += 1
      g.first_failed_at = j.completed_at
    } else {
      groups.set(j.error_type, {
        error_type: j.error_type,
        count: 1,
        executions: 1,
        pipelines: [j.pipeline_name],
        first_failed_at: j.completed_at,
        last_failed_at: j.completed_at,
        sample_job_id: j.job_id,
        sample_execution_id: j.execution_id,
        sample_error_message: j.error_message,
      })
    }
  }
  return [...groups.values()].sort((a, b) => b.count - a.count)
}

/** `GET /executions/{id}/errors?group=error_type` (and the groups of `/stats/errors`): one row
 * per error type. A type the worker did not store (older jobs) is read off the sample's message. */
export function toErrorGroups(rows: A.ErrorGroup[]): ErrorGroup[] {
  return rows.map((r) => {
    const { type, message } = splitError(r.sample_error_message)
    return {
      error_type: r.error_type ?? type,
      retry_type: r.error_type ?? '',
      message,
      count: r.count,
      first_seen: iso(r.first_failed_at) ?? '',
      last_seen: iso(r.last_failed_at) ?? '',
      sample_job_id: r.sample_job_id,
    }
  })
}

/** The newest are not asked for: those still waiting come first. */
export const FAILED_RECORDS_SHOWN = 200

/** What the manager says about the last 24 hours, of every pipeline or of one:
 * `/stats/errors?since=&pipeline=`, with each type's failures per hour. */
export interface Day {
  errors: A.ErrorGroup[]
}

// ---- DLQ -------------------------------------------------------------------------------------

/** What the run was queued with, and why a try of it did not start. */
const queuedWith = (r: A.DLQJobResponse | A.ArchivedRun) => ({
  rate_limit: r.rate_limit ?? null,
  record_rate_limit: r.record_rate_limit ?? null,
  reason: r.reason ?? null,
  error: r.error_message ?? null,
})

export function toDlq(r: A.DLQJobResponse): DlqJob {
  return {
    job_id: String(r.id),
    pipeline_name: r.pipeline_name,
    status: r.status,
    scheduled_for: iso(r.scheduled_at) ?? '',
    created_at: iso(r.created_at) ?? '',
    ...queuedWith(r),
    job_payload: r.job_payload,
    execution_id: r.execution_id ?? null,
  }
}

/** A scheduled run that ran (or was cancelled) as the archive view shows it: settled when it
 * was processed, else when its row last changed. */
export function toSettled(r: A.DLQJobResponse): ArchivedDlqJob {
  return {
    job_id: String(r.id),
    pipeline_name: r.pipeline_name,
    archived_at: iso(r.processed_at) ?? iso(r.updated_at) ?? iso(r.scheduled_at) ?? '',
    outcome: r.status === 'cancelled' ? 'cancelled' : 'completed',
    ...queuedWith(r),
    execution_id: r.execution_id ?? null,
    job_payload: r.job_payload,
  }
}

/** A run moved to the archive after its last failed try (no execution: none started). */
export function toArchived(r: A.ArchivedRun): ArchivedDlqJob {
  return {
    job_id: String(r.id),
    pipeline_name: r.pipeline_name,
    archived_at: iso(r.archived_at) ?? '',
    outcome: 'failed',
    ...queuedWith(r),
    execution_id: null,
    job_payload: r.job_payload,
  }
}

// ---- System health ---------------------------------------------------------------------------

export function toHealth(r: A.SystemHealth): SystemHealth {
  const components = r.components.map((c): HealthComponent => ({ name: c.name, status: c.status, detail: c.detail ?? '' }))
  const workerPart = r.components.find((c) => c.name === 'workers')
  const kafka = r.components.find((c) => c.name === 'kafka')
  const workers = r.workers.map(
    (w): WorkerProcess => ({
      worker_id: w.worker_id,
      hostname: w.hostname,
      version: w.version ?? '',
      status: w.status,
      started_at: iso(w.started_at),
      heartbeat_at: iso(w.heartbeat_at),
      partitions: w.partitions,
      current_job_id: w.current_job_id ?? null,
      job_outcomes: w.job_outcomes,
    }),
  )
  return {
    status: r.status,
    checked_at: iso(r.checked_at),
    // EXECUTION_MODE as the manager has it: anything but local dispatches over Kafka.
    mode: r.mode === 'local' ? 'local' : 'distributed',
    components,
    workers,
    online: workerPart?.online ?? null,
    busy: workerPart?.busy ?? null,
    partitions: kafka?.partitions?.length ?? null,
  }
}

// ---- Reads -----------------------------------------------------------------------------------

const none = {}

export const read = {
  searchableSources: () => call('GET /archaeologist/sources', none),
  /** The pipelines, and what of the project did not load. */
  pipelines: () => call('GET /pipelines', none),
  schedules: () => call('GET /schedules', none, { query: { upcoming: 20 } }).then((r) => r.schedules),
  /** Newest first; the list is a plain array (`before` = the last id pages on from it). */
  executions: (limit = 200) => call('GET /executions', none, { query: { limit } }),
  /** One page of `GET /executions`: the filters as the manager reads them. */
  executionPage: (query: Query) => call('GET /executions', none, { query }),
  /** The same runs in any order, with the cursor of the next page. */
  sortedExecutionPage: (query: Query) => call('GET /executions/page', none, { query }),
  /** How many runs the list has with these filters, and with each other choice of one. */
  runCounts: (query: Query) => call('GET /executions/counts', none, { query }),
  /** The newest run of each pipeline, however many runs are newer. */
  lastRuns: () => call('GET /executions', none, { query: { latest: 'true', limit: 500 } }),
  stats: (id: string) => call('GET /executions/{execution_id}/stats', { execution_id: id }),
  jobs: (id: string, query: Query) => call('GET /executions/{execution_id}/jobs', { execution_id: id }, { query }),
  jobCounts: (id: string, query: Query) => call('GET /executions/{execution_id}/jobs/counts', { execution_id: id }, { query }),
  /** One job, wherever it is in the list. */
  job: (id: string, jobId: string) =>
    call('GET /executions/{execution_id}/jobs/{job_id}', { execution_id: id, job_id: jobId }).then(toJob),
  /** Grouped by type (`group=error_type`), so the answer is the ErrorGroup half of the route's. */
  errors: (id: string) =>
    call('GET /executions/{execution_id}/errors', { execution_id: id }, { query: { group: 'error_type' } }) as Promise<A.ErrorGroup[]>,
  pastErrors: async (id: string, failed: number) => {
    const { jobs, next_cursor } = await call('GET /analytics/executions/{execution_id}/jobs', { execution_id: id }, { query: { outcome: 'failed', limit: HISTORY_PAGE } })
    return next_cursor === null ? groupAttempts(jobs, failed) : []
  },
  failedRecords: (id: string) => call('GET /executions/{execution_id}/failed-records', { execution_id: id }, { query: { limit: FAILED_RECORDS_SHOWN } }),
  /** The last 24 hours across every pipeline, or of the one named. */
  day: async (pipeline = ''): Promise<Day> => {
    const since = new Date(serverNow() - 24 * 3_600_000).toISOString()
    return { errors: (await call('GET /stats/errors', none, { query: { since, parts: 24, pipeline: pipeline || null } })).groups }
  },
  /** One status at a time: the route's newest rows of all of them can leave out a run that still waits. */
  dlq: (status: A.DLQJobResponse['status']) => call('GET /dlq/jobs', none, { query: { status_filter: status, limit: status === 'pending' ? 500 : 200, compact: 'true' } }),
  archive: () => call('GET /archive/jobs', none, { query: { limit: 200, compact: 'true' } }),
  /** One of either list, with its pushed records, which the lists only count. */
  queued: (j: ArchivedDlqJob): Promise<A.DLQJobResponse | A.ArchivedRun> =>
    j.outcome === 'failed' ? call('GET /archive/jobs/{job_id}', { job_id: j.job_id }) : call('GET /dlq/jobs/{job_id}', { job_id: j.job_id }),
  health: () => call('GET /system/health', none).then(toHealth),
  /** `GET /analytics/status`; null from a deployment with analytics off (the route is a 404). */
  historyStatus: async (): Promise<A.AnalyticsStatus | null> => {
    try {
      return await call('GET /analytics/status', none)
    } catch (err) {
      if (err instanceof ApiError && err.status === 404) return null
      throw err
    }
  },
  /** One page of `GET /analytics/executions`: live runs from Postgres and finished ones from
   * ClickHouse, newest first, under one cursor. */
  historyExecutionPage: (query: Query) => call('GET /analytics/executions', none, { query }),
  historyRunCounts: (query: Query) => call('GET /analytics/executions/counts', none, { query }),
}

// ---- Writes ----------------------------------------------------------------------------------

/** What a pipeline's run route takes: list/dict parameters in the body, everything else in the
 * query. `mode` null leaves it to the manager's EXECUTION_MODE. */
export function runRequest(p: Pipeline, params: Record<string, unknown>, mode: ExecutionMode | null, options: RunOptions) {
  const bodyNames = new Set(p.parameters.filter((x) => !x.choices && (x.type === 'list' || x.type === 'dict')).map((x) => x.name))
  // A push pipeline's records are not among its parameters (toPipeline), and always go in the body.
  if (p.kind === 'push') bodyNames.add('records')
  const query: Record<string, string | number | null> = {
    mode,
    rate_limit: options.rate_limit,
    record_rate_limit: options.record_rate_limit,
    // `run_reason`: a pipeline may have a parameter called `reason`.
    run_reason: options.reason,
  }
  const body: Record<string, unknown> = {}
  for (const [k, v] of Object.entries(params)) {
    if (bodyNames.has(k)) body[k] = v
    // Empty text is a value. Null has no text, so a query cannot say it.
    else if (v !== undefined && v !== null) query[k] = typeof v === 'object' ? stringify(v) : String(v)
  }
  return { query, body: bodyNames.size ? body : undefined }
}

/** `POST /dlq/schedule` takes a wait in whole minutes, not a time. Options not set are left out. */
export function scheduleBody(pipeline: string, params: Record<string, unknown>, at: Date, options: RunOptions) {
  return {
    pipeline_name: pipeline,
    job_payload: params,
    delay_minutes: Math.max(0, Math.ceil((at.getTime() - serverNow()) / 60_000)),
    ...(options.rate_limit === null ? {} : { rate_limit: options.rate_limit }),
    ...(options.record_rate_limit === null ? {} : { record_rate_limit: options.record_rate_limit }),
    ...(options.reason ? { reason: options.reason } : {}),
  }
}

/** What `POST /archaeologist/search` is asked. */
export interface RecordSearch {
  source: string
  index: string
  id_field: string
  query: Record<string, unknown>
  /** The search this one replaces, so its point in time is closed. */
  replaces: Pick<A.FoundRecords, 'source' | 'pit_id'> | null
}

/** `POST /archaeologist/run`: a run with the records of a search. */
export function foundBody(pipeline: string, found: A.FoundRecords, params: Record<string, unknown>, mode: ExecutionMode | null, options: RunOptions) {
  const { source, index, id_field, query, pit_id, records, digest } = found
  return { pipeline_name: pipeline, found: { source, index, id_field, query, pit_id, records, digest }, runtime_params: params, mode, ...options }
}

export const write = {
  searchRecords: (search: RecordSearch) => call('POST /archaeologist/search', none, { body: search, reads: true }),
  runFound: (body: ReturnType<typeof foundBody>) => call('POST /archaeologist/run', none, { body }),
  cancel: (id: string) => call('POST /executions/{execution_id}/cancel', { execution_id: id }),
  pause: (id: string) => call('POST /executions/{execution_id}/pause', { execution_id: id }),
  resume: (id: string) => call('POST /executions/{execution_id}/resume', { execution_id: id }),
  changeLimits: (id: string, change: LimitChange) => call('PATCH /executions/{execution_id}/rate-limit', { execution_id: id }, { body: change }),
  /** `errorType` null: every failed job; empty: those stored without a type. */
  retryFailed: (id: string, errorType: string | null, force = false) =>
    call('POST /executions/{execution_id}/retry-failed', { execution_id: id }, { query: { error_type: errorType, force: force ? 'true' : null } }),
  /** The manager takes so many at once; `left` says how many still wait. */
  retryFailedRecords: (id: string) => call('POST /executions/{execution_id}/retry-failed-records', { execution_id: id }),
  forceFail: (id: string, message: string) =>
    call('PATCH /executions/{execution_id}/state', { execution_id: id }, { body: { state: 'failed', error_message: message || null } }),
  run: (p: Pipeline, params: Record<string, unknown>, mode: ExecutionMode | null, options: RunOptions) => {
    // Each pipeline's own route (not in the generated document: added once pipelines load).
    if (p.run_path === null) throw new Error(noRoute(p.name))
    return api<A.PipelineRunResponse>(p.run_path, { method: 'POST', ...runRequest(p, params, mode, options) })
  },
  pauseSchedules: (pipeline: string, schedule: string | null, reason: string) => {
    const body = reason ? { reason } : {}
    return schedule
      ? call('POST /schedules/{pipeline_name}/{schedule_name}/pause', { pipeline_name: pipeline, schedule_name: schedule }, { body })
      : call('POST /schedules/{pipeline_name}/pause', { pipeline_name: pipeline }, { body })
  },
  resumeSchedules: (pipeline: string, schedule: string | null) =>
    schedule
      ? call('POST /schedules/{pipeline_name}/{schedule_name}/resume', { pipeline_name: pipeline, schedule_name: schedule })
      : call('POST /schedules/{pipeline_name}/resume', { pipeline_name: pipeline }),
  cancelDlq: (id: string) => call('DELETE /dlq/jobs/{job_id}', { job_id: id }),
  dispatchDlq: (id: string) => call('POST /dlq/jobs/{job_id}/dispatch', { job_id: id }),
  scheduleDlq: (pipeline: string, payload: Record<string, unknown>, at: string, options: RunOptions) =>
    call('POST /dlq/schedule', none, { body: scheduleBody(pipeline, payload, new Date(at), options) }),
}
