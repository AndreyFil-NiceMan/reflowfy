// The live deployment: what the API (and the manager routes it forwards) answers, mapped onto the
// console's types. Fields the backend does not keep yet stay null or zero here, never invented;
// BACKEND_GAPS.md lists them.
import { api, path } from './client'
import type {
  ArchivedDlqJob,
  ChildRun,
  DlqJob,
  ErrorGroup,
  Execution,
  ExecutionMode,
  ExecutionState,
  HealthComponent,
  Job,
  JobState,
  ParamType,
  Pipeline,
  Schedule,
  StepStat,
  SystemHealth,
  ThroughputBucket,
  Trigger,
  WorkerProcess,
} from './types'

type Row = Record<string, unknown>

const str = (v: unknown, d = ''): string => (typeof v === 'string' ? v : d)
const nstr = (v: unknown): string | null => (typeof v === 'string' ? v : null)
const int = (v: unknown): number => (typeof v === 'number' && Number.isFinite(v) ? v : 0)
const outcomes = (v: unknown): Record<string, number> =>
  v && typeof v === 'object' && !Array.isArray(v)
    ? Object.fromEntries(Object.entries(v as Record<string, unknown>).map(([k, n]) => [k, int(n)]))
    : {}
const obj = (v: unknown): Row => (v && typeof v === 'object' && !Array.isArray(v) ? (v as Row) : {})
/** The manager writes naive UTC timestamps; read them as UTC, not local time. */
const iso = (v: unknown): string | null => {
  if (typeof v !== 'string') return null
  return /(?:[zZ]|[+-]\d\d:?\d\d)$/.test(v) ? v : `${v}Z`
}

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

function describeSource(raw: unknown): Pipeline['source'] {
  if (!raw) return { type: 'source', summary: 'Source · set when the run plans' }
  const x = obj(raw)
  const type = str(x.type, 'source')
  const bits = Object.entries(obj(x.config))
    .filter(([, v]) => v !== null && v !== '' && typeof v !== 'object')
    .slice(0, 3)
    .map(([k, v]) => `${k}=${String(v)}`)
  return { type, summary: [type, ...(bits.length ? [bits.join(' ')] : [])].join(' · ') }
}

function describeDestination(raw: unknown): Pipeline['destination'] {
  const type = raw ? str(obj(raw).type, 'destination') : 'destination'
  return { type, summary: raw ? `${type} · define_destination` : 'Destination · chosen per job' }
}

export function toPipeline(r: Row, schedules: Schedule[]): Pipeline {
  const name = str(r.name)
  const push = r.kind === 'push'
  const retry = r.job_retry ? obj(r.job_retry) : null
  return {
    name,
    // Root pipelines are tagged `pipelines` in Swagger too.
    folder: str(r.folder) || 'pipelines',
    kind: push ? 'push' : 'pull',
    description: str(r.description),
    // `source` / `destination` are null when they can't be told without a run.
    source: describeSource(r.source),
    destination: describeDestination(r.destination),
    transformations: (Array.isArray(r.steps) ? r.steps : (Array.isArray(r.transformations) ? r.transformations : []).map((name) => ({ name }))).map(
      (t) => {
        const x = obj(t)
        return { name: str(x.name), mode: STEP_KINDS[str(x.mode)] ?? ('batch' as const) }
      },
    ),
    // A push pipeline declares `records` for /run; the run form has its own box for them.
    parameters: (Array.isArray(r.parameters) ? r.parameters : []).filter((p) => !(push && obj(p).name === 'records')).map((p) => {
      const q = obj(p)
      const type = str(q.type, 'string')
      return {
        name: str(q.name),
        type: PARAM_TYPES[type] ?? (type as ParamType),
        required: q.required === true,
        description: str(q.description),
        default: q.default as string | number | boolean | undefined,
        choices: Array.isArray(q.choices) ? q.choices.map(String) : undefined,
      }
    }),
    rate_limit: typeof r.rate_limit === 'number' ? r.rate_limit : null,
    enable_duplicate_records: r.enable_duplicate_records !== false,
    dedup_key: nstr(r.dedup_key),
    job_retry: retry
      ? {
          max_retries: int(retry.max_retries),
          backoff_seconds: int(retry.backoff_seconds),
          multiplier: int(retry.multiplier),
          max_backoff_seconds: int(retry.max_backoff_seconds),
        }
      : null,
    records_per_job: typeof r.records_per_job === 'number' ? r.records_per_job : null,
    has_end_hook: r.has_end_hook === true,
    schedules: schedules.filter((s) => s.pipeline_name === name),
    run_path: str(r.run_path, `/pipelines/${name}/run`),
  }
}

export function toSchedule(r: Row, executions: Execution[]): Schedule {
  const last = nstr(r.last_execution_id)
  const e = last ? executions.find((x) => x.execution_id === last) : undefined
  return {
    pipeline_name: str(r.pipeline_name),
    schedule_name: str(r.schedule_name),
    cron: str(r.cron_expression),
    description: '',
    enabled: r.enabled !== false,
    paused: r.paused === true,
    paused_at: iso(r.paused_at),
    paused_reason: nstr(r.paused_reason),
    next_run_at: iso(r.next_run_at) ?? '',
    last_run_at: iso(r.last_triggered_at),
    last_execution_id: last,
    last_state: (nstr(r.last_execution_state) as ExecutionState | null) ?? e?.state ?? null,
    params: obj(r.runtime_params),
    upcoming_runs: (Array.isArray(r.upcoming_runs) ? r.upcoming_runs : []).map((t) => iso(t) ?? '').filter(Boolean),
  }
}

// ---- Executions ----------------------------------------------------------------------------

const ZERO_JOBS: Record<JobState, number> = { pending: 0, dispatched: 0, running: 0, completed: 0, failed: 0, deduplicated: 0, cancelled: 0 }

/** A row of `GET /executions`. The list carries finished-job counts only; the in-flight split
 * comes from `/stats` once the execution is open (`withStats`). */
export function toExecution(r: Row, prev: Execution | undefined, scheduled: Set<string>, dlq: Set<string>): Execution {
  const id = str(r.execution_id)
  const state = str(r.state, 'pending') as ExecutionState
  const total = int(r.total_jobs)
  const completed = int(r.jobs_completed)
  const failed = int(r.jobs_failed)
  const deduplicated = int(r.deduplicated_jobs)
  const finished = completed + failed + deduplicated
  const rest = Math.max(0, total - finished)
  const open = state === 'running' || state === 'paused' || state === 'pending'
  // Keep the split /stats gave while the totals agree; otherwise show what the row says.
  const jobs: Record<JobState, number> =
    prev && prev.total_jobs === total && prev.jobs.completed === completed && prev.jobs.failed === failed
      ? prev.jobs
      : { ...ZERO_JOBS, completed, failed, deduplicated, pending: open ? rest : 0, cancelled: state === 'cancelled' ? rest : 0 }
  const parent = nstr(r.parent_execution_id)
  const hooks =
    r.hooks_fired_at || r.hook_error
      ? { fired_at: iso(r.hooks_fired_at), finished_at: iso(r.hooks_finished_at), error: nstr(r.hook_error) }
      : null
  // Jobs finished per poll, so the sparkline is what this tab watched, not a stored history.
  const delta = prev ? Math.max(0, finished - (prev.jobs.completed + prev.jobs.failed + prev.jobs.deduplicated)) : 0
  return {
    execution_id: id,
    pipeline_name: str(r.pipeline_name),
    state,
    mode: r.mode === 'local' || r.mode === 'distributed' ? r.mode : null,
    // The row says (executions.triggered_by); rows from before the column: a guess.
    triggered_by: TRIGGERS.includes(r.triggered_by as Trigger)
      ? (r.triggered_by as Trigger)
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
    plan_complete: typeof r.plan_complete === 'boolean' ? r.plan_complete : total > 0 || !open,
    total_jobs: total,
    jobs,
    jobs_retry_scheduled: prev?.jobs_retry_scheduled ?? 0,
    // NULL on executions from before the rollup: their totals were never kept.
    records_known: typeof r.records_in === 'number',
    records_in: int(r.records_in),
    records_out: int(r.records_out),
    records_skipped: int(r.records_skipped),
    records_deduplicated: int(r.records_deduplicated),
    rate_limit: typeof r.rate_limit === 'number' ? r.rate_limit : null,
    in_flight: jobs.dispatched + jobs.running,
    max_in_flight: prev?.max_in_flight ?? 1000,
    checkpoints_total: prev?.checkpoints_total ?? 0,
    checkpoints_done: prev?.checkpoints_done ?? 0,
    depth: int(r.depth),
    parent_execution_id: parent,
    children: prev?.children ?? [],
    hooks,
    error_message: nstr(r.error_message),
    // A list row has no runtime_params: keep what /stats gave rather than blank them each poll.
    runtime_params: r.runtime_params && typeof r.runtime_params === 'object' ? obj(r.runtime_params) : (prev?.runtime_params ?? {}),
    // Once /stats gave the manager's per-minute counts, a list poll leaves them alone.
    rate_history: prev?.rate_from_manager ? prev.rate_history : [...(prev?.rate_history ?? Array<number>(30).fill(0)).slice(1), delta],
    rate_from_manager: prev?.rate_from_manager ?? false,
  }
}

/** `GET /executions/{id}/stats`: the per-state split, checkpoints and child runs. */
export function withStats(e: Execution, s: Row): Execution {
  const jobs: Record<JobState, number> = {
    pending: int(s.jobs_pending),
    // jobs_dispatched counts every job a message went out for; dispatched-and-unclaimed is
    // what is left once the later states are taken out.
    dispatched: Math.max(
      0,
      int(s.jobs_dispatched) - int(s.jobs_running) - int(s.jobs_completed) - int(s.jobs_failed) - int(s.deduplicated_jobs) - int(s.jobs_cancelled),
    ),
    running: int(s.jobs_running),
    completed: int(s.jobs_completed),
    failed: int(s.jobs_failed),
    deduplicated: int(s.deduplicated_jobs),
    cancelled: int(s.jobs_cancelled),
  }
  const checkpoints = Array.isArray(s.checkpoints) ? s.checkpoints.map(obj) : []
  const child = obj(s.child_pipelines)
  const children: ChildRun[] = (Array.isArray(child.runs) ? child.runs : []).map((c) => {
    const x = obj(c)
    return {
      execution_id: str(x.execution_id),
      pipeline_name: str(x.pipeline_name),
      status: str(x.status, 'pending') as ChildRun['status'],
      state: nstr(x.state) as ExecutionState | null,
      records: int(x.records),
      depth: int(x.depth),
    }
  })
  const hooks = obj(s.hooks)
  return {
    ...e,
    state: str(s.state, e.state) as ExecutionState,
    jobs,
    jobs_retry_scheduled: int(s.jobs_retry_scheduled),
    in_flight: jobs.dispatched + jobs.running,
    max_in_flight: typeof s.max_in_flight === 'number' ? s.max_in_flight : e.max_in_flight,
    ...(Array.isArray(s.jobs_per_minute) ? { rate_history: s.jobs_per_minute.map(int), rate_from_manager: true } : {}),
    checkpoints_total: checkpoints.length,
    checkpoints_done: checkpoints.filter((c) => c.state === 'completed').length,
    children,
    hooks: hooks.fired_at || hooks.error ? { fired_at: iso(hooks.fired_at), finished_at: iso(hooks.finished_at), error: nstr(hooks.error) } : e.hooks,
    error_message: nstr(s.error_message),
    mode: s.mode === 'local' || s.mode === 'distributed' ? s.mode : e.mode,
    plan_complete: typeof s.plan_complete === 'boolean' ? s.plan_complete : e.plan_complete,
    records_known: typeof s.records_in === 'number',
    records_in: int(s.records_in),
    records_out: int(s.records_out),
    records_skipped: int(s.records_skipped),
    records_deduplicated: int(s.records_deduplicated),
    // List rows leave runtime_params out; /stats is the only route that carries them.
    runtime_params: s.runtime_params && typeof s.runtime_params === 'object' ? obj(s.runtime_params) : e.runtime_params,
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
    .filter(([, v]) => v === null || ['string', 'number', 'boolean'].includes(typeof v))
    .slice(0, 3)
    .map(([k, v]) => `${k}=${String(v)}`)
  return { type: str(source.type), slice: bits.join(' ') }
}

const TRIGGERS: Trigger[] = ['api', 'schedule', 'dlq', 'pipeline_start', 'run_pipeline']
const STEP_MODES: StepStat['mode'][] = ['sync', 'async', 'per_record', 'skipped', 'route', 'validate']

function toStep(raw: unknown): StepStat {
  const x = obj(raw)
  return {
    name: str(x.name),
    mode: STEP_MODES.includes(x.mode as StepStat['mode']) ? (x.mode as StepStat['mode']) : 'sync',
    records_in: int(x.records_in),
    records_out: int(x.records_out),
    duration_ms: typeof x.duration_ms === 'number' ? x.duration_ms : 0,
    concurrency: typeof x.concurrency === 'number' ? x.concurrency : null,
    skip_reasons: obj(x.skip_reasons) as Record<string, number>,
  }
}

export function toJob(r: Row): Job {
  const s = obj(r.stats)
  const times = obj(s.transformation_times)
  const started = iso(r.dispatched_at) ?? iso(r.created_at)
  const ended = iso(r.completed_at)
  return {
    job_id: str(r.job_id),
    execution_id: str(r.execution_id),
    state: str(r.state, 'pending') as JobState,
    batch_number: int(r.batch_number),
    attempts: int(r.attempts),
    created_at: iso(r.created_at) ?? '',
    updated_at: iso(r.updated_at) ?? '',
    duration_ms:
      typeof s.duration_seconds === 'number'
        ? Math.round(s.duration_seconds * 1000)
        : started && ended
          ? Date.parse(ended) - Date.parse(started)
          : null,
    error_type: nstr(s.error_type) ?? (r.error_message ? splitError(nstr(r.error_message)).type : null),
    error_message: nstr(r.error_message),
    source: sliceOf(obj(r.job_payload)),
    payload_truncated: obj(obj(r.job_payload)._truncated) as Record<string, number>,
    stats: {
      records_fetched: int(s.records_input),
      records_sent: int(s.records_output),
      records_skipped: int(s.records_skipped),
      records_deduplicated: int(s.records_deduplicated),
      record_skip_reasons: obj(s.record_skip_reasons) as Record<string, number>,
      // stats.steps (what each step did); jobs from before it kept only the times.
      steps: Array.isArray(s.steps)
        ? s.steps.map(toStep)
        : Object.entries(times).map(([name, secs]) => ({
            name,
            mode: 'batch' as const,
            records_in: 0,
            records_out: 0,
            duration_ms: Math.round(int(secs) * 1000),
            concurrency: null,
            skip_reasons: {},
          })),
      step_retries: obj(s.step_retries) as Record<string, number>,
      retry_count: int(s.retry_count),
      error_history: (Array.isArray(s.error_history) ? s.error_history : []).map((h) => {
        const x = obj(h)
        return { type: str(x.type), message: str(x.message), at: iso(x.at) ?? '' }
      }),
      retry_scheduled: s.retry_scheduled === true,
      retry_in_seconds: typeof s.retry_in_seconds === 'number' ? s.retry_in_seconds : null,
      skip_reason: nstr(s.skip_reason),
      started_pipelines: obj(s.started_pipelines) as Record<string, { runs: number; records: number }>,
      destinations: typeof s.destinations === 'number' ? s.destinations : null,
      destination_type: nstr(s.destination_type),
    },
  }
}

/** `GET /executions/{id}/errors?group=error_type` (and the groups of `/stats/errors`): one row
 * per error type. A type the worker did not store (older jobs) is read off the sample's message. */
export function toErrorGroups(rows: Row[]): ErrorGroup[] {
  return rows.map((r) => {
    const { type, message } = splitError(nstr(r.sample_error_message))
    return {
      error_type: nstr(r.error_type) ?? type,
      message,
      count: int(r.count),
      first_seen: iso(r.first_failed_at) ?? '',
      last_seen: iso(r.last_failed_at) ?? '',
      sample_job_id: str(r.sample_job_id),
    }
  })
}

/** `/stats/overview?since=` hourly buckets: the jobs finished in each hour, oldest first. */
export function toThroughput(rows: unknown): ThroughputBucket[] {
  return (Array.isArray(rows) ? rows : []).map((raw) => {
    const x = obj(raw)
    return { at: iso(x.hour) ?? '', completed: int(x.completed) + int(x.deduplicated), failed: int(x.failed) }
  })
}

/** What the manager says about the last 24 hours: `/stats/overview?since=` and `/stats/errors?since=`. */
export interface Day {
  hourly: Row[]
  errors: Row[]
}

// ---- DLQ -------------------------------------------------------------------------------------

export function toDlq(r: Row): DlqJob {
  return {
    job_id: String(r.id),
    pipeline_name: str(r.pipeline_name),
    status: str(r.status, 'pending') as DlqJob['status'],
    scheduled_for: iso(r.scheduled_at) ?? '',
    created_at: iso(r.created_at) ?? '',
    reason: str(r.error_message),
    job_payload: obj(r.job_payload),
    execution_id: nstr(r.execution_id),
  }
}

export function toArchived(r: Row, outcome: ArchivedDlqJob['outcome']): ArchivedDlqJob {
  return {
    job_id: String(r.id),
    pipeline_name: str(r.pipeline_name),
    archived_at: iso(r.archived_at) ?? iso(r.processed_at) ?? iso(r.updated_at) ?? '',
    outcome,
    reason: str(r.error_message),
    execution_id: nstr(r.execution_id),
    job_payload: obj(r.job_payload),
  }
}

// ---- Reads -----------------------------------------------------------------------------------

// ---- System health ---------------------------------------------------------------------------

const STATUS: Record<string, HealthComponent['status']> = { ok: 'ok', degraded: 'degraded', down: 'down' }
const WORKER_STATUS: Record<string, WorkerProcess['status']> = { online: 'online', stale: 'stale', stopped: 'stopped' }

export function toHealth(r: Row): SystemHealth {
  const raw = (Array.isArray(r.components) ? r.components : []).map(obj)
  const components = raw.map(
    (c): HealthComponent => ({ name: str(c.name), status: STATUS[str(c.status)] ?? 'down', detail: str(c.detail) }),
  )
  const workerPart = obj(raw.find((c) => c.name === 'workers'))
  const kafka = obj(raw.find((c) => c.name === 'kafka'))
  const workers = (Array.isArray(r.workers) ? r.workers : []).map(obj).map(
    (w): WorkerProcess => ({
      worker_id: str(w.worker_id),
      hostname: str(w.hostname),
      version: str(w.version),
      status: WORKER_STATUS[str(w.status)] ?? 'stale',
      started_at: iso(w.started_at),
      heartbeat_at: iso(w.heartbeat_at),
      partitions: Array.isArray(w.partitions) ? w.partitions.filter((p): p is number => typeof p === 'number') : [],
      current_job_id: nstr(w.current_job_id),
      current_execution_id: nstr(w.current_execution_id),
      job_outcomes: outcomes(w.job_outcomes),
    }),
  )
  return {
    status: STATUS[str(r.status)] ?? 'down',
    checked_at: iso(r.checked_at),
    mode: r.mode === 'local' ? 'local' : 'distributed',
    components,
    workers,
    online: int(workerPart.online),
    busy: int(workerPart.busy),
    partitions: Array.isArray(kafka.partitions) ? kafka.partitions.length : 0,
  }
}

export const read = {
  pipelines: () => api<{ pipelines: Row[] }>('/pipelines').then((r) => r.pipelines),
  schedules: () => api<{ schedules: Row[] }>('/schedules?upcoming=4').then((r) => r.schedules),
  /** Newest first; the list is a plain array (`before` = the last id pages on from it). */
  executions: (limit = 200) => api<Row[]>('/executions', { query: { limit } }),
  /** One page of `GET /executions`: the filters as the manager reads them. */
  executionPage: (query: Record<string, string | number | null>) => api<Row[]>('/executions', { query }),
  stats: (id: string) => api<Row>(path('/executions/{id}/stats', { id })),
  jobs: (id: string, state: JobState | 'all', offset: number, limit: number) =>
    api<Row[]>(path('/executions/{id}/jobs', { id }), { query: { state: state === 'all' ? null : state, offset, limit, compact: 'true' } }),
  errors: (id: string) => api<Row[]>(path('/executions/{id}/errors', { id }), { query: { group: 'error_type' } }),
  /** The last 24 hours across every pipeline; null from a manager without these routes. */
  day: async (): Promise<Day | null> => {
    const since = new Date(Date.now() - 24 * 3_600_000).toISOString()
    try {
      const [overview, errors] = await Promise.all([
        api<Row>('/stats/overview', { query: { since } }),
        api<{ groups: Row[] }>('/stats/errors', { query: { since } }),
      ])
      return { hourly: Array.isArray(overview.hourly) ? overview.hourly.map(obj) : [], errors: errors.groups.map(obj) }
    } catch {
      return null
    }
  },
  dlq: () => api<{ jobs: Row[] }>('/dlq/jobs', { query: { limit: 500 } }).then((r) => r.jobs),
  archive: () => api<{ jobs: Row[] }>('/archive/jobs', { query: { limit: 200 } }).then((r) => r.jobs),
  health: () => api<Row>('/system/health').then(toHealth),
}

// ---- Writes ----------------------------------------------------------------------------------

const exec = (route: string, id: string) => path(route, { id })

export const write = {
  cancel: (id: string) => api<Row>(exec('/executions/{id}/cancel', id), { method: 'POST' }),
  pause: (id: string) => api<Row>(exec('/executions/{id}/pause', id), { method: 'POST' }),
  resume: (id: string) => api<Row>(exec('/executions/{id}/resume', id), { method: 'POST' }),
  retryFailed: (id: string, errorContains?: string) =>
    api<{ requeued: number }>(exec('/executions/{id}/retry-failed', id), { method: 'POST', query: { error_contains: errorContains } }),
  forceFail: (id: string, message: string) =>
    api<Row>(exec('/executions/{id}/state', id), { method: 'PATCH', body: { state: 'failed', error_message: message || null } }),
  /** The typed run route: list/dict parameters in the body, everything else in the query. */
  run: (p: Pipeline, params: Record<string, unknown>, mode: ExecutionMode, rateLimit: number | null) => {
    const bodyNames = new Set(p.parameters.filter((x) => !x.choices && (x.type === 'list' || x.type === 'dict')).map((x) => x.name))
    // A push pipeline's records are not among its parameters (toPipeline), and always go in the body.
    if (p.kind === 'push') bodyNames.add('records')
    const query: Record<string, string | number | null> = { mode, rate_limit: rateLimit }
    const body: Record<string, unknown> = {}
    for (const [k, v] of Object.entries(params)) {
      if (bodyNames.has(k)) body[k] = v
      else if (v !== undefined && v !== null && v !== '') query[k] = typeof v === 'object' ? JSON.stringify(v) : String(v)
    }
    return api<{ execution_id: string }>(p.run_path, {
      method: 'POST',
      query,
      body: bodyNames.size ? body : undefined,
    })
  },
  pauseSchedules: (pipeline: string, schedule: string | null, reason: string) =>
    api<{ changed: string[] }>(
      schedule ? path('/schedules/{p}/{s}/pause', { p: pipeline, s: schedule }) : path('/schedules/{p}/pause', { p: pipeline }),
      { method: 'POST', body: reason ? { reason } : {} },
    ),
  resumeSchedules: (pipeline: string, schedule: string | null) =>
    api<{ changed: string[] }>(
      schedule ? path('/schedules/{p}/{s}/resume', { p: pipeline, s: schedule }) : path('/schedules/{p}/resume', { p: pipeline }),
      { method: 'POST' },
    ),
  cancelDlq: (id: string) => api<Row>(path('/dlq/jobs/{id}', { id }), { method: 'DELETE' }),
  dispatchDlq: (id: string) =>
    api<{ execution_id: string | null; execution_ids: string[] }>(path('/dlq/jobs/{id}/dispatch', { id }), { method: 'POST' }),
  scheduleDlq: (pipeline: string, payload: Record<string, unknown>, at: string) =>
    api<Row>('/dlq/schedule', {
      method: 'POST',
      body: {
        pipeline_name: pipeline,
        job_payload: payload,
        delay_minutes: Math.max(0, Math.ceil((Date.parse(at) - Date.now()) / 60_000)),
      },
    }),
}
