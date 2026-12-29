// The demo: an in-memory stand-in for the manager, for a page with no API behind it. The demo
// data, the actions the real routes take, and a ticker that moves runs forward.
import { scheduleStanding, schedulesOf } from '../lib/pipelines'
import { isIdOf } from '../lib/format'
import { isOver } from '../lib/states'
import { lengthOf } from '../lib/timeline'
import type { ExecutionFilters, JobFilter } from './executionQuery'
import { ARCHIVE, DLQ, EXECUTIONS, PIPELINES, SCHEDULES, SEARCHABLE, errorsFor, foundIn, jobAt, rng, upcoming, uuid } from './mockData'
import type { FailedRecord, JobCounts, RunCounts } from './schema'
import type { JobFilters } from './jobQuery'
import { ActionError, commit, state, type Actions } from './state'
import type { ArchivedDlqJob, DlqJob, Execution, ExecutionMode, HealthComponent, IdlePeriod, Job, LimitChange, RunOptions, Schedule } from './types'

function patchExecution(id: string, fn: (e: Execution) => Execution) {
  commit({ executions: state().executions.map((e) => (e.execution_id === id ? fn(e) : e)) })
}

function find(id: string): Execution {
  const e = state().executions.find((x) => x.execution_id === id)
  if (!e) throw new ActionError(`Execution '${id}' not found`)
  return e
}

// All of the demo is asked for here (standIn.ts).
export * from './mockAnalytics'
export { errorsFor } from './mockData'

const nowIso = () => new Date().toISOString()

// ---- Execution actions (POST /executions/{id}/…) -------------------------------------------

async function cancelExecution(id: string): Promise<{ jobs_cancelled: number }> {
  const e = find(id)
  if (isOver(e.state)) throw new ActionError(`Execution is already ${e.state} (409)`)
  const n = e.jobs.pending + e.jobs.dispatched
  patchExecution(id, (x) => ({
    ...x,
    state: 'cancelled',
    completed_at: nowIso(),
    in_flight: x.jobs.running,
    error_message: 'Cancelled by operator',
    jobs: { ...x.jobs, cancelled: x.jobs.cancelled + n, pending: 0, dispatched: 0 },
  }))
  return { jobs_cancelled: n }
}

async function pauseExecution(id: string) {
  const e = find(id)
  if (e.state !== 'running' && e.state !== 'pending') throw new ActionError(`Cannot pause a ${e.state} execution`)
  patchExecution(id, (x) => ({ ...x, state: 'paused' }))
}

async function resumeExecution(id: string) {
  const e = find(id)
  if (e.state !== 'paused') throw new ActionError(`Cannot resume a ${e.state} execution`)
  patchExecution(id, (x) => ({ ...x, state: 'running' }))
}

async function changeLimits(id: string, change: LimitChange) {
  const e = find(id)
  if (isOver(e.state)) throw new ActionError(`Execution is already ${e.state} (409)`)
  patchExecution(id, (x) => ({ ...x, ...change }))
}

/** The run's, once a retry requeued these: one more, or, while a retry still runs, more in that one. */
function lainEnded(e: Execution, jobs_requeued: number, records_requeued: number, error_type: string | null): IdlePeriod[] {
  const jobs_completed = e.jobs.completed + e.jobs.deduplicated
  if (e.completed_at) return [...e.idle_periods, { ended_at: e.completed_at, reopened_at: nowIso(), state: e.state, total_jobs: e.total_jobs, jobs_completed, jobs_failed: e.jobs.failed, jobs_running: e.jobs.running, jobs_requeued, records_requeued, error_type }]
  return e.idle_periods.map((p, i, all) =>
    i < all.length - 1 ? p : { ...p, jobs_requeued: p.jobs_requeued! + jobs_requeued, records_requeued: p.records_requeued! + records_requeued, error_type: jobs_requeued === 0 || p.error_type === error_type ? p.error_type : p.jobs_requeued === 0 ? error_type : null },
  )
}

async function retryFailed(id: string, errorType: string | null = null): Promise<{ requeued: number }> {
  const e = find(id)
  if (e.state === 'paused') throw new ActionError('Execution is paused: resume it first (409)')
  const groups = errorsFor(e)
  const matched = groups.filter((g) => errorType === null || g.retry_type === errorType)
  const n = Math.min(e.jobs.failed, matched.reduce((a, g) => a + g.count, 0))
  if (n === 0) throw new ActionError('No failed jobs match')
  patchExecution(id, (x) => ({
    ...x,
    state: 'running',
    completed_at: null,
    idle_periods: lainEnded(x, n, 0, errorType),
    error_message: null,
    hooks: null,
    jobs: { ...x.jobs, failed: x.jobs.failed - n, pending: x.jobs.pending + n },
  }))
  return { requeued: n }
}

async function retryFailedRecords(id: string): Promise<{ requeued: number; left: number }> {
  const e = find(id)
  if (e.state === 'paused') throw new ActionError('Execution is paused: resume it first (409)')
  if (e.records_failed === 0) throw new ActionError('No failed records are waiting')
  const jobs = new Set(failedRecordsOf(e).map((r) => r.job_id)).size
  patchExecution(id, (x) => ({
    ...x,
    state: 'running',
    completed_at: null,
    idle_periods: lainEnded(x, 0, x.records_failed, null),
    hooks: null,
    total_jobs: x.total_jobs + jobs,
    records_failed: 0,
    jobs: { ...x.jobs, pending: x.jobs.pending + jobs },
  }))
  return { requeued: e.records_failed, left: 0 }
}

async function forceFail(id: string, message: string) {
  const e = find(id)
  if (isOver(e.state)) throw new ActionError(`Execution is already ${e.state}`)
  patchExecution(id, (x) => ({ ...x, state: 'failed', completed_at: nowIso(), error_message: message || 'Force-failed by operator' }))
}

// ---- Runs (POST /pipelines/{folder}/{name}/run) --------------------------------------------

let runSeq = 0

function newRun(
  name: string,
  params: Record<string, unknown>,
  opts: RunOptions & { mode: ExecutionMode | null },
): string {
  const p = state().pipelines.find((x) => x.name === name)
  if (!p) throw new ActionError(`Pipeline '${name}' not found (404)`)
  // A counter beside the clock: two runs started in the same millisecond got the same id.
  const r = rng(Date.now() + ++runSeq * 7919)
  const id = uuid(r)
  const records = Array.isArray(params.records) ? params.records.length : null
  const total =
    p.kind === 'push' ? Math.ceil((records ?? 1) / (p.records_per_job ?? 100)) : 120 + Math.floor(r() * 400)
  const shownParams = records !== null ? { ...params, records: { count: records } } : params
  const e: Execution = {
    execution_id: id,
    pipeline_name: name,
    state: 'pending',
    mode: opts.mode ?? 'distributed',
    triggered_by: 'api',
    created_at: nowIso(),
    started_at: null,
    completed_at: null,
    idle_periods: [],
    plan_complete: false,
    total_jobs: total,
    jobs: { pending: 0, dispatched: 0, running: 0, completed: 0, failed: 0, deduplicated: 0, cancelled: 0 },
    jobs_retry_scheduled: 0,
    records_known: true,
    records_in: 0,
    records_out: 0,
    records_skipped: 0,
    records_deduplicated: 0,
    records_failed: 0,
    rate_limit: opts.rate_limit ?? p.rate_limit,
    record_rate_limit: opts.record_rate_limit ?? p.record_rate_limit,
    reason: opts.reason,
    in_flight: 0,
    max_in_flight: 1000,
    checkpoints_total: Math.max(1, Math.ceil(total / 500)),
    checkpoints_done: 0,
    depth: 0,
    parent_execution_id: null,
    children: [],
    child_counts: {},
    hooks: null,
    error_message: null,
    runtime_params: shownParams,
    rate_history: Array(30).fill(0),
    record_rate: null,
    stats_read: true,
  }
  commit({ executions: [e, ...state().executions] })
  return id
}

// ---- Schedules ---------------------------------------------------------------------------------

async function pauseSchedules(pipeline: string, schedule: string | null, reason: string): Promise<number> {
  let changed = 0
  commit({
    schedules: state().schedules.map((s) => {
      if (s.pipeline_name !== pipeline || (schedule && s.schedule_name !== schedule) || s.paused) return s
      changed++
      return { ...s, paused: true, paused_at: nowIso(), paused_reason: reason || null }
    }),
  })
  syncPipelineSchedules()
  return changed
}

/** As it stands once it has fired, or is resumed: its next times are counted from now. */
function countedFromNow(s: Schedule): Schedule {
  const times = upcoming(s.cron, Date.now())
  return { ...s, next_run_at: times[0], upcoming_runs: times }
}

async function resumeSchedules(pipeline: string, schedule: string | null): Promise<number> {
  let changed = 0
  commit({
    schedules: state().schedules.map((s) => {
      if (s.pipeline_name !== pipeline || (schedule && s.schedule_name !== schedule) || !s.paused) return s
      changed++
      return countedFromNow({ ...s, paused: false, paused_at: null, paused_reason: null })
    }),
  })
  syncPipelineSchedules()
  return changed
}

async function changeSchedules(picked: Schedule[], reason: string | null) {
  for (const s of picked) await (reason === null ? resumeSchedules(s.pipeline_name, s.schedule_name) : pauseSchedules(s.pipeline_name, s.schedule_name, reason))
  return []
}

function syncPipelineSchedules() {
  commit({
    pipelines: state().pipelines.map((p) => ({
      ...p,
      schedules: schedulesOf(p.name, state().schedules),
    })),
  })
}

// ---- DLQ -------------------------------------------------------------------------------------

const settled = (j: DlqJob, outcome: ArchivedDlqJob['outcome'], execution_id: string | null): ArchivedDlqJob => ({
  job_id: j.job_id,
  pipeline_name: j.pipeline_name,
  archived_at: nowIso(),
  outcome,
  rate_limit: j.rate_limit,
  record_rate_limit: j.record_rate_limit,
  reason: j.reason,
  error: j.error,
  execution_id,
  job_payload: j.job_payload,
})

async function cancelDlq(jobId: string) {
  const j = state().dlq.find((x) => x.job_id === jobId)
  if (!j || j.status !== 'pending') throw new ActionError('Only a pending DLQ job can be cancelled (400)')
  commit({
    dlq: state().dlq.filter((x) => x.job_id !== jobId),
    archive: [
      settled(j, 'cancelled', null),
      ...state().archive,
    ],
  })
}

async function dispatchDlq(jobId: string): Promise<string> {
  const j = state().dlq.find((x) => x.job_id === jobId)
  if (!j || j.status !== 'pending') throw new ActionError('Only a pending DLQ job can be dispatched')
  const id = newRun(j.pipeline_name, j.job_payload, {
    mode: 'distributed',
    rate_limit: j.rate_limit,
    record_rate_limit: j.record_rate_limit,
    reason: j.reason,
  })
  patchExecution(id, (x) => ({ ...x, triggered_by: 'dlq' }))
  commit({
    dlq: state().dlq.filter((x) => x.job_id !== jobId),
    archive: [
      settled(j, 'completed', id),
      ...state().archive,
    ],
  })
  return id
}

async function scheduleDlq(pipeline: string, payload: Record<string, unknown>, at: string, options: RunOptions): Promise<string[]> {
  if (!state().pipelines.some((p) => p.name === pipeline)) throw new ActionError(`Pipeline '${pipeline}' not found (404)`)
  const r = rng(Date.now())
  commit({
    dlq: [
      ...state().dlq,
      {
        job_id: `dlq-${Math.floor(r() * 1e9).toString(16)}`,
        pipeline_name: pipeline,
        status: 'pending',
        scheduled_for: at,
        created_at: nowIso(),
        ...options,
        error: null,
        job_payload: payload,
        execution_id: null,
      },
    ],
  })
  return []
}

export const demoActions: Actions = {
  cancelExecution,
  pauseExecution,
  resumeExecution,
  changeLimits,
  retryFailed,
  retryFailedRecords,
  forceFail,
  runPipeline: async (name, params, opts) => newRun(name, params, opts),
  searchableSources: async () => SEARCHABLE,
  searchRecords: async (search) => foundIn(search),
  runFound: async (name, found, params, opts) => newRun(name, { ...params, records: Array(found.records).fill({}) }, opts),
  pauseSchedules,
  resumeSchedules,
  changeSchedules,
  cancelDlq,
  dispatchDlq,
  scheduleDlq,
}

/** More jobs than any run of the demo has. */
const MOCK_JOBS = 20_000

// ---- Reads -------------------------------------------------------------------------------------

/** One page of the run's jobs and the counts beside it, as the manager answers them. */
export function mockJobs(e: Execution, f: JobFilters, offset: number, limit: number): { jobs: Job[]; counts: JobCounts } {
  const every = Array.from({ length: Math.min(e.total_jobs, MOCK_JOBS) }, (_, i) => jobAt(e, i))
  const text = f.job.toLowerCase()
  const found = every.filter((j) => !text || j.job_id.startsWith(text) || String(j.batch_number) === text)
  const inState = (j: Job) => f.states.length === 0 || f.states.includes(j.state)
  const withError = (j: Job) => f.errors.length === 0 || (j.error_type !== null && f.errors.includes(j.error_type))
  const count = (jobs: Job[], of: (j: Job) => string | null) => {
    const counts: Record<string, number> = {}
    for (const j of jobs) {
      const value = of(j)
      if (value !== null) counts[value] = (counts[value] ?? 0) + 1
    }
    return counts
  }
  const jobs = found.filter((j) => inState(j) && withError(j))
  const counts = { total: jobs.length, states: count(found.filter(withError), (j) => j.state), error_types: count(found.filter(inState), (j) => j.error_type) }
  // Made oldest first. Jobs with nothing to sort by come last both ways.
  if (f.sort === 'created_at') return { jobs: (f.order === 'asc' ? jobs : jobs.reverse()).slice(offset, offset + limit), counts }
  const value = (j: Job) => (f.sort === 'records' ? j.stats.records_fetched : j.duration_ms) || null
  const way = f.order === 'asc' ? 1 : -1
  const sorted = jobs.sort((a, b) => {
    const [x, y] = [value(a), value(b)]
    return x === null || y === null ? Number(x === null) - Number(y === null) : way * (x - y)
  })
  return { jobs: sorted.slice(offset, offset + limit), counts }
}

export function mockFindJob(e: Execution, jobId: string): Job | null {
  for (let i = 0; i < Math.min(e.total_jobs, MOCK_JOBS); i++) {
    const j = jobAt(e, i)
    if (j.job_id === jobId) return j
  }
  return null
}

/** The records its jobs set aside, as `/failed-records` lists them. */
export function failedRecordsOf(e: Execution): FailedRecord[] {
  return Array.from({ length: e.records_failed }, (_, i) => ({
    job_id: jobAt(e, Math.floor(i / 2) * 41 + 7).job_id,
    position: 118 + i * 233,
    record_key: `customer_id ${48_213 + i * 977}`,
    transformation: 'lookup_segment',
    error_type: 'TimeoutError',
    error_message: `Transformation 'lookup_segment' failed: record ${119 + i * 233} (customer_id ${48_213 + i * 977}): TimeoutError: timed out after 10s`,
    created_at: e.completed_at,
    retry_job_id: null,
  }))
}

export const MOCK_SERVICES: HealthComponent[] = [
  { name: 'API', status: 'ok', detail: '2 replicas · p95 41 ms' },
  { name: 'Manager', status: 'ok', detail: 'leader pod 0 · 6 drive loops' },
  { name: 'Workers', status: 'ok', detail: '6 online · 4 busy' },
  { name: 'Kafka', status: 'degraded', detail: 'reflow.jobs lag 2,184' },
  { name: 'Postgres', status: 'ok', detail: '31 of 200 conns' },
]

const byJobs = (e: Execution): JobFilter[] => [...(e.jobs.failed > 0 ? ['failed' as const] : []), e.state === 'completed' && e.total_jobs === 0 ? 'none' : 'some']

/** The runs that pass every filter but the one named. */
function mockPassing(all: Execution[], f: ExecutionFilters, now: number, but?: 'pipelines' | 'states' | 'triggers' | 'jobs'): Execution[] {
  const one = (name: typeof but, chosen: string[], has: string[]) => name === but || chosen.length === 0 || has.some((x) => chosen.includes(x))
  return all.filter(
    (e) =>
      one('pipelines', f.pipelines, [e.pipeline_name]) &&
      one('states', f.states, [e.state]) &&
      one('triggers', f.triggers, [e.triggered_by ?? '']) &&
      one('jobs', f.jobs, byJobs(e)) &&
      (!f.id || isIdOf(e.execution_id, f.id.toLowerCase())) &&
      (f.hours === null || Date.parse(e.created_at) >= now - f.hours * 3600_000) &&
      (!f.between || (Date.parse(e.created_at) >= f.between[0] && Date.parse(e.created_at) < f.between[1])),
  )
}

/** The mock answering as the manager does: the same filters and order (ties by id, in the same
 * direction), then the rows after `before`. */
export function mockExecutionPage(all: Execution[], f: ExecutionFilters, limit: number, now: number): Execution[] {
  const value = (e: Execution) => ({ created_at: Date.parse(e.created_at), pipeline: e.pipeline_name, jobs: e.total_jobs, records_out: e.records_out, duration: lengthOf(e, now) })[f.sort]
  const compare = (a: string | number, b: string | number) => (a < b ? -1 : a > b ? 1 : 0)
  const way = f.order === 'desc' ? -1 : 1
  const inOrder = (a: Execution, b: Execution) => way * (compare(value(a), value(b)) || compare(a.execution_id, b.execution_id))
  // It goes on after that run also when the run no longer passes the filters.
  const last = f.before ? all.find((e) => e.execution_id === f.before) : undefined
  return mockPassing(all, f, now)
    .sort(inOrder)
    .filter((e) => !last || inOrder(e, last) > 0)
    .slice(0, limit)
}

/** What `GET /executions/counts` answers: each filter's counts leave out that filter itself. */
export function mockRunCounts(all: Execution[], f: ExecutionFilters, now: number): RunCounts {
  const count = (but: 'pipelines' | 'states' | 'triggers' | 'jobs', of: (e: Execution) => (string | null)[]) => {
    const found: Record<string, number> = {}
    for (const e of mockPassing(all, f, now, but)) for (const value of of(e)) if (value) found[value] = (found[value] ?? 0) + 1
    return found
  }
  return {
    total: mockPassing(all, f, now).length,
    pipelines: count('pipelines', (e) => [e.pipeline_name]),
    states: count('states', (e) => [e.state]),
    triggers: count('triggers', (e) => [e.triggered_by]),
    jobs: { failed: 0, none: 0, some: 0, ...count('jobs', byJobs) },
  }
}

// ---- The ticker -------------------------------------------------------------------------------

function advance(e: Execution, r: () => number): Execution {
  if (e.state === 'pending') {
    if (r() < 0.5) return e
    const total = e.total_jobs || 210
    return {
      ...e,
      state: 'running',
      started_at: nowIso(),
      plan_complete: true,
      total_jobs: total,
      checkpoints_total: Math.max(1, Math.ceil(total / 500)),
      jobs: { ...e.jobs, pending: total },
    }
  }
  if (e.state !== 'running') return e
  const j = { ...e.jobs }
  const step = Math.max(1, Math.round(e.total_jobs * (0.004 + r() * 0.01)))
  const finish = Math.min(j.running, step)
  const failRate = e.pipeline_name === 'customer_sync' ? 0.09 : e.pipeline_name === 'returns_backfill' ? 0.001 : 0
  const failedNow = Math.round(finish * failRate)
  j.running -= finish
  j.completed += finish - failedNow
  j.failed += failedNow
  const promote = Math.min(j.dispatched, step)
  j.dispatched -= promote
  j.running += promote
  const send = Math.min(j.pending, step)
  j.pending -= send
  j.dispatched += send
  const perJob = e.records_in / Math.max(1, e.jobs.completed + e.jobs.failed + e.jobs.deduplicated) || 1500
  const recIn = Math.round(finish * perJob)
  const left = j.pending + j.dispatched + j.running
  const done = left === 0
  return {
    ...e,
    jobs: j,
    state: done ? (j.failed > 0 ? 'failed' : 'completed') : 'running',
    completed_at: done ? nowIso() : null,
    error_message: done && j.failed > 0 ? `${j.failed} ${j.failed === 1 ? 'job' : 'jobs'} failed` : e.error_message,
    in_flight: j.running + j.dispatched,
    records_in: e.records_in + recIn,
    records_out: e.records_out + Math.round(recIn * 0.97),
    records_skipped: e.records_skipped + Math.round(recIn * 0.006),
    checkpoints_done: Math.min(e.checkpoints_total, Math.floor(((e.total_jobs - left) / Math.max(1, e.total_jobs)) * e.checkpoints_total)),
    rate_history: [...e.rate_history.slice(1), finish * 30],
  }
}

let ticker: number | undefined
function startTicker() {
  if (ticker !== undefined) return
  const r = rng(7)
  ticker = window.setInterval(() => {
    if (document.hidden) return
    const synced = Date.now() - state().synced_at >= 10_000 ? { synced_at: Date.now() } : {}
    commit({ executions: state().executions.map((e) => advance(e, r)), ...synced })
    const due = (s: Schedule) => scheduleStanding(s) === 'active' && Date.parse(s.next_run_at) <= Date.now()
    if (state().schedules.some(due)) {
      commit({ schedules: state().schedules.map((s) => (due(s) ? countedFromNow(s) : s)) })
      syncPipelineSchedules()
    }
  }, 2000)
}

export function stopTicker() {
  window.clearInterval(ticker)
  ticker = undefined
}

/** The mock data and its ticker, for a page with no API behind it. */
export function showDemo() {
  commit({
    source: 'mock',
    executions: EXECUTIONS,
    pipelines: PIPELINES,
    schedules: SCHEDULES,
    dlq: DLQ,
    archive: ARCHIVE,
    level: 'telemetry',
    synced_at: Date.now(),
    poll_error: null,
    loaded: true,
  })
  startTicker()
}
