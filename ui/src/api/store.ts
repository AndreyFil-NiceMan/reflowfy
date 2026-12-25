// The console's one store. Against a deployment (`GET /config` answers) it follows the API's
// live updates (GET /events), polls it for the rest and whenever they are not to be had, and
// every action calls the real route; without one it is an in-memory stand-in for the manager:
// the mock data, the actions the real routes take, and a ticker that moves runs forward.
import { useEffect, useMemo, useState, useSyncExternalStore } from 'react'
import { ApiError, TOKEN_KEY, UNKNOWN_OUTCOME, api, dropToken, isConfig, isSignedOut, serverNow, type ApiConfig } from './client'
import { followEvents, type LiveEvent } from './events'
import { since } from './history'
import * as live from './live'
import type * as A from './schema'
import {
  ARCHIVE,
  DLQ,
  EXECUTIONS,
  PIPELINES,
  SCHEDULES,
  SEARCHABLE,
  errorsFor as mockErrorsFor,
  foundIn,
  jobAt,
  rng,
  upcoming,
} from './mockData'
import { scheduleStanding, schedulesOf } from '../lib/pipelines'
import type {
  ArchivedDlqJob,
  DlqJob,
  ErrorGroup,
  Execution,
  ExecutionMode,
  ExecutionState,
  Job,
  JobState,
  Pipeline,
  RunOptions,
  Schedule,
  ServiceHealth,
  SystemHealth,
} from './types'

export interface State {
  executions: Execution[]
  pipelines: Pipeline[]
  schedules: Schedule[]
  dlq: DlqJob[]
  archive: ArchivedDlqJob[]
  /** How many more there are of each than were read. */
  dlq_unread: number
  archive_unread: number
  /** What the deployment has on: Postgres only, + ClickHouse history, + collector telemetry. */
  level: DataLevel
  /** Last history sync (ClickHouse), for "synced Ns ago". */
  synced_at: number
  /** 'probing' until GET /config answers (or does not): then the API, or the mock. */
  source: 'probing' | 'live' | 'mock'
  config: ApiConfig | null
  /** The last read that failed (`/config` while probing), shown until it succeeds. */
  poll_error: string | null
  /** The lists have been read once. Until then an empty one says nothing about the deployment. */
  loaded: boolean
  /** The executions are being pushed (GET /events); false: they are polled. */
  pushed: boolean
  /** The manager's last 24 hours (/stats/overview?since=, /stats/errors?since=); null in the
   * mock, before the first poll, or from a manager without those routes. */
  day: live.Day | null
  /** The pipeline `day` is about (empty: every one); null: not read yet. */
  day_of: string | null
  /** Why the last read of `day` failed; it then keeps what it said before. */
  day_error: string | null
  /** What of the project did not load (`GET /pipelines` problems), one line each. */
  problems: string[]
  /** Runs of the last 6 hours that failed, also those older than the newest 200. */
  failed_recently: { id: string; at: string }[]
  /** GET /system/health; null in the mock, before it answers, or from a manager without it. */
  health: SystemHealth | null
  /** GET /analytics/status; null in the mock and from a deployment with analytics off. */
  history: A.AnalyticsStatus | null
  /** Whether `/analytics/status` has been asked yet: until then nobody knows which store lists the runs. */
  history_asked: boolean
  /** ClickHouse did not answer: the runs are listed from Postgres until it does. */
  history_down: boolean
  version: number
}

export type DataLevel = 'live' | 'history' | 'telemetry'

let state: State = {
  executions: [],
  pipelines: [],
  schedules: [],
  dlq: [],
  archive: [],
  dlq_unread: 0,
  archive_unread: 0,
  level: 'live',
  synced_at: Date.now(),
  source: 'probing',
  config: null,
  poll_error: null,
  loaded: false,
  pushed: false,
  day: null,
  day_of: null,
  day_error: null,
  problems: [],
  failed_recently: [],
  health: null,
  history: null,
  history_asked: false,
  history_down: false,
  version: 0,
}

const listeners = new Set<() => void>()

function commit(next: Partial<State>) {
  state = { ...state, ...next, version: state.version + 1 }
  listeners.forEach((l) => l())
}

function subscribe(l: () => void) {
  listeners.add(l)
  return () => listeners.delete(l)
}

/** Subscribes to the whole state object (a stable snapshot) and derives in render, so a selector
 * that builds a new array cannot loop, and one that closes over props is never stale. */
export function useStore<T>(select: (s: State) => T): T {
  return select(useSyncExternalStore(subscribe, () => state))
}

export class ActionError extends Error {
  /** What the API answered; 0 when it was not the API that refused. */
  readonly status: number
  constructor(message: string, status = 0) {
    super(message)
    this.status = status
  }
}

/** A retry refused because the history does not hold the failures yet: the one refusal that offers
 * `force=true` (`_check_history_synced` in the manager). */
export function historyBehind(err: unknown): boolean {
  return err instanceof ActionError && err.status === 409 && /\bforce=true\b/.test(err.message)
}

/** What a toast says when an action failed. */
export function failure(err: unknown): string {
  return err instanceof ActionError ? err.message : UNKNOWN_OUTCOME
}

function patchExecution(id: string, fn: (e: Execution) => Execution) {
  commit({ executions: state.executions.map((e) => (e.execution_id === id ? fn(e) : e)) })
}

function find(id: string): Execution {
  const e = state.executions.find((x) => x.execution_id === id)
  if (!e) throw new ActionError(`Execution '${id}' not found`)
  return e
}

const TERMINAL = new Set(['completed', 'failed', 'cancelled'])
const nowIso = () => new Date().toISOString()

// ---- Execution actions (POST /executions/{id}/…) -------------------------------------------

function mock_cancelExecution(id: string): { jobs_cancelled: number } {
  const e = find(id)
  if (TERMINAL.has(e.state)) throw new ActionError(`Execution is already ${e.state} (409)`)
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

function mock_pauseExecution(id: string) {
  const e = find(id)
  if (e.state !== 'running' && e.state !== 'pending') throw new ActionError(`Cannot pause a ${e.state} execution`)
  patchExecution(id, (x) => ({ ...x, state: 'paused' }))
}

function mock_resumeExecution(id: string) {
  const e = find(id)
  if (e.state !== 'paused') throw new ActionError(`Cannot resume a ${e.state} execution`)
  patchExecution(id, (x) => ({ ...x, state: 'running' }))
}

function mock_retryFailed(id: string, errorType: string | null): { requeued: number } {
  const e = find(id)
  if (e.state === 'paused') throw new ActionError('Execution is paused: resume it first (409)')
  const groups = mockErrorsFor(e)
  const matched = groups.filter((g) => errorType === null || g.retry_type === errorType)
  const n = Math.min(e.jobs.failed, matched.reduce((a, g) => a + g.count, 0))
  if (n === 0) throw new ActionError('No failed jobs match')
  patchExecution(id, (x) => ({
    ...x,
    state: 'running',
    completed_at: null,
    error_message: null,
    hooks: null,
    jobs: { ...x.jobs, failed: x.jobs.failed - n, pending: x.jobs.pending + n },
  }))
  return { requeued: n }
}

function mock_forceFail(id: string, message: string) {
  const e = find(id)
  if (TERMINAL.has(e.state)) throw new ActionError(`Execution is already ${e.state}`)
  patchExecution(id, (x) => ({ ...x, state: 'failed', completed_at: nowIso(), error_message: message || 'Force-failed by operator' }))
}

// ---- Runs (POST /pipelines/{folder}/{name}/run) --------------------------------------------

let runSeq = 0

function mock_runPipeline(
  name: string,
  params: Record<string, unknown>,
  opts: RunOptions & { mode: ExecutionMode | null },
): string {
  const p = state.pipelines.find((x) => x.name === name)
  if (!p) throw new ActionError(`Pipeline '${name}' not found (404)`)
  // A counter beside the clock: two runs started in the same millisecond got the same id.
  const r = rng(Date.now() + ++runSeq * 7919)
  const id = `${(r() * 1e8).toString(16).slice(0, 8)}-${(r() * 1e4).toString(16).slice(0, 4)}-4${(r() * 1e3).toString(16).slice(0, 3)}-a${(r() * 1e3).toString(16).slice(0, 3)}-${(r() * 1e15).toString(16).slice(0, 12)}`.replace(/\./g, '0')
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
    plan_complete: false,
    total_jobs: total,
    jobs: { pending: 0, dispatched: 0, running: 0, completed: 0, failed: 0, deduplicated: 0, cancelled: 0 },
    jobs_retry_scheduled: 0,
    records_known: true,
    records_in: 0,
    records_out: 0,
    records_skipped: 0,
    records_deduplicated: 0,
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
  commit({ executions: [e, ...state.executions] })
  return id
}

// ---- Schedules ---------------------------------------------------------------------------------

function mock_pauseSchedules(pipeline: string, schedule: string | null, reason: string): number {
  let changed = 0
  commit({
    schedules: state.schedules.map((s) => {
      if (s.pipeline_name !== pipeline || (schedule && s.schedule_name !== schedule) || s.paused) return s
      changed++
      return { ...s, paused: true, paused_at: nowIso(), paused_reason: reason || null }
    }),
  })
  syncPipelineSchedules()
  return changed
}

/** As it stands once it has fired, or is resumed: its next times are counted from now. */
function mock_countedFromNow(s: Schedule): Schedule {
  const times = upcoming(s.cron, Date.now())
  return { ...s, next_run_at: times[0], upcoming_runs: times }
}

function mock_resumeSchedules(pipeline: string, schedule: string | null): number {
  let changed = 0
  commit({
    schedules: state.schedules.map((s) => {
      if (s.pipeline_name !== pipeline || (schedule && s.schedule_name !== schedule) || !s.paused) return s
      changed++
      return mock_countedFromNow({ ...s, paused: false, paused_at: null, paused_reason: null })
    }),
  })
  syncPipelineSchedules()
  return changed
}

function syncPipelineSchedules() {
  commit({
    pipelines: state.pipelines.map((p) => ({
      ...p,
      schedules: schedulesOf(p.name, state.schedules),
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

function mock_cancelDlq(jobId: string) {
  const j = state.dlq.find((x) => x.job_id === jobId)
  if (!j || j.status !== 'pending') throw new ActionError('Only a pending DLQ job can be cancelled (400)')
  commit({
    dlq: state.dlq.filter((x) => x.job_id !== jobId),
    archive: [
      settled(j, 'cancelled', null),
      ...state.archive,
    ],
  })
}

function mock_dispatchDlq(jobId: string): string {
  const j = state.dlq.find((x) => x.job_id === jobId)
  if (!j || j.status !== 'pending') throw new ActionError('Only a pending DLQ job can be dispatched')
  const id = mock_runPipeline(j.pipeline_name, j.job_payload, {
    mode: 'distributed',
    rate_limit: j.rate_limit,
    record_rate_limit: j.record_rate_limit,
    reason: j.reason,
  })
  patchExecution(id, (x) => ({ ...x, triggered_by: 'dlq' }))
  commit({
    dlq: state.dlq.filter((x) => x.job_id !== jobId),
    archive: [
      settled(j, 'completed', id),
      ...state.archive,
    ],
  })
  return id
}

function mock_scheduleDlq(pipeline: string, payload: Record<string, unknown>, at: string, options: RunOptions): string[] {
  if (!state.pipelines.some((p) => p.name === pipeline)) throw new ActionError(`Pipeline '${pipeline}' not found (404)`)
  const r = rng(Date.now())
  commit({
    dlq: [
      ...state.dlq,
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

// ---- Reads -------------------------------------------------------------------------------------

function mockJobs(e: Execution, filter: JobState | 'all', offset: number, limit: number): { jobs: Job[]; total: number } {
  // The real route pages oldest first; here every position is derived on demand.
  const out: Job[] = []
  const total = filter === 'all' ? e.total_jobs : e.jobs[filter]
  if (e.total_jobs === 0) return { jobs: [], total: 0 }
  let seen = 0
  for (let i = 0; i < e.total_jobs && out.length < limit; i++) {
    const j = jobAt(e, i)
    if (filter !== 'all' && j.state !== filter) continue
    if (seen++ < offset) continue
    out.push(j)
  }
  return { jobs: out, total }
}

export function mockFindJob(e: Execution, jobId: string): Job | null {
  for (let i = 0; i < Math.min(e.total_jobs, 20000); i++) {
    const j = jobAt(e, i)
    if (j.job_id === jobId) return j
  }
  return null
}


const MOCK_SERVICES: ServiceHealth[] = [
  { name: 'API', status: 'ok', detail: '2 replicas · p95 41 ms' },
  { name: 'Manager', status: 'ok', detail: 'leader pod 0 · 6 drive loops' },
  { name: 'Workers', status: 'ok', detail: '6 online · 4 busy' },
  { name: 'Kafka', status: 'degraded', detail: 'reflow.jobs lag 2,184' },
  { name: 'Postgres', status: 'ok', detail: '31 of 200 conns' },
]

// ---- Live ticker -------------------------------------------------------------------------------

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
    const synced = Date.now() - state.synced_at >= 10_000 ? { synced_at: Date.now() } : {}
    commit({ executions: state.executions.map((e) => advance(e, r)), ...synced })
    const due = (s: Schedule) => scheduleStanding(s) === 'active' && Date.parse(s.next_run_at) <= Date.now()
    if (state.schedules.some(due)) {
      commit({ schedules: state.schedules.map((s) => (due(s) ? mock_countedFromNow(s) : s)) })
      syncPipelineSchedules()
    }
  }, 2000)
}

// ---- Deployment level (GET /analytics/status) ------------------------------------------------

export function setLevel(level: DataLevel) {
  commit({ level })
}

/** The history sync runs every 10 s on the manager; the mock stamps it on the same beat. */
export function markSynced() {
  commit({ synced_at: Date.now() })
}

// ---- Live: the API --------------------------------------------------------------------------

const isLive = () => state.source === 'live'
const message = (err: unknown) => (err instanceof Error ? err.message : 'The API did not answer.')

/** Run a route; a refusal (404/409/422…) becomes the ActionError the screens show. */
async function call<T>(fn: () => Promise<T>): Promise<T> {
  try {
    return await fn()
  } catch (err) {
    const status = err instanceof ApiError ? err.status : 0
    throw new ActionError(status ? `${message(err)} (${status})` : message(err), status)
  }
}

/** Execution ids a schedule or the DLQ started, so the list can say how a run began. */
let startedBy = { schedule: new Set<string>(), dlq: new Set<string>() }

/** Why each read last failed: the runs' next answer does not mean the catalog came too. */
const failed: { executions: string | null; catalog: string | null } = { executions: null, catalog: null }
const pollError = () => failed.executions ?? failed.catalog
/** Which of the lists have been read at all. */
const haveRead = { executions: false, catalog: false }

/** A request with no answer after this long is taken for lost (a laptop that slept). */
const LOST_MS = 30_000

/** A read that is asked again and again. `ask` resolves to what puts its answer on the screen. An
 * answer that comes after that of a later request is older than what is shown, and is dropped. A
 * `poll` waits for the request under way instead of adding another. */
function inOrder(ask: () => Promise<() => void>, failed: (err: unknown) => void = () => undefined) {
  let last = 0
  let answered = 0
  let at = 0
  return async (poll = false) => {
    if (poll && last > answered && Date.now() - at < LOST_MS) return
    const mine = ++last
    at = Date.now()
    const put = (show: () => void) => {
      if (mine < answered) return
      answered = mine
      show()
    }
    try {
      put(await ask())
    } catch (err) {
      put(() => failed(err))
    }
  }
}

const notRead = (name: keyof typeof failed) => (err: unknown) => void (failed[name] = message(err))

const pollExecutions = inOrder(async () => {
  const asked = pushes
  const rows = await live.read.executions()
  return () => putExecutions(rows, asked)
}, notRead('executions'))

function putExecutions(rows: A.ExecutionRow[], asked: number) {
  const prev = new Map(state.executions.map((e) => [e.execution_id, e]))
  const listed = rows.map((r) => {
    const known = prev.get(r.execution_id)
    return known && pushedSince(r.execution_id, asked) ? known : live.toExecution(r, known, startedBy.schedule, startedBy.dlq)
  })
  const ids = new Set(listed.map((e) => e.execution_id))
  // Not in the answer is not gone: it holds the newest ones, as they were when it was asked for.
  // What stays beside them is what something still keeps current, or it would never change again.
  const beside = state.executions.filter(
    (e) =>
      !ids.has(e.execution_id) &&
      (e.execution_id === onScreen || pushedSince(e.execution_id, asked) || (followed.has(e.execution_id) && live.isOpen(e.state))),
  )
  const fired = scheduleFired(rows)
  failed.executions = null
  haveRead.executions = true
  commit({ executions: beside.length ? [...listed, ...beside].sort(newestFirst) : listed, poll_error: pollError() })
  if (fired) void pollCatalog()
}

// ---- Live updates: GET /events -----------------------------------------------------------------

/** How many events have come, and for each execution the one that last changed it: an answer
 * asked for before an event is older than it, and must not undo it. */
let pushes = 0
const pushedAt = new Map<string, number>()
const pushedSince = (id: string, asked: number) => (pushedAt.get(id) ?? 0) > asked

/** The executions the open stream has told of. Its first event is every one it follows, so an open
 * run it never named has ended while there was no stream. */
const followed = new Set<string>()

export const newestFirst = (a: Execution, b: Execution) => Date.parse(b.created_at) - Date.parse(a.created_at) || b.execution_id.localeCompare(a.execution_id)

function onEvent(event: LiveEvent) {
  pushes += 1
  if (event.name === 'execution') {
    pushedAt.set(event.data.execution_id, pushes)
    return applyStats(event.data)
  }
  const fired = scheduleFired(event.data)
  const all = new Map(state.executions.map((e) => [e.execution_id, e]))
  for (const row of event.data) {
    pushedAt.set(row.execution_id, pushes)
    followed.add(row.execution_id)
    all.set(row.execution_id, live.toExecution(row, all.get(row.execution_id), startedBy.schedule, startedBy.dlq))
  }
  failed.executions = null
  commit({ executions: [...all.values()].sort(newestFirst), poll_error: pollError() })
  if (fired) void pollCatalog()
}

/** An execution's `/stats`, onto its row (or as a row of its own: a run older than the list). */
function applyStats(s: A.ExecutionStats) {
  const id = s.execution_id
  const current = state.executions.find((e) => e.execution_id === id)
  const next = live.withStats(current ?? live.toExecution(s, undefined, startedBy.schedule, startedBy.dlq), s)
  commit({ executions: current ? state.executions.map((e) => (e.execution_id === id ? next : e)) : [...state.executions, next] })
}

/** The execution on the screen, whose stats the stream sends too. */
let onScreen: string | null = null
let stream: AbortController | null = null
let reopen: number | undefined
let failures = 0
/** The API has no `/events` (a 404: an older one) or wants a sign-in: asked again only after one. */
let refused = false

/** Open the stream, in place of the one there is. One per tab, and none for a hidden tab: a
 * browser opens six connections to a server at most, and every request needs one. */
function openStream() {
  window.clearTimeout(reopen)
  stream?.abort()
  stream = null
  followed.clear()
  if (!isLive() || isSignedOut() || document.hidden || refused) return commit({ pushed: false })
  const mine = new AbortController()
  stream = mine
  // From the first event on, not from the opening: a manager that cannot read its database opens
  // the stream and then ends it.
  const told = (event: LiveEvent) => {
    if (stream !== mine) return
    failures = 0
    if (!state.pushed) commit({ pushed: true })
    onEvent(event)
  }
  const ended = (err?: unknown) => {
    if (stream !== mine) return
    stream = null
    followed.clear()
    commit({ pushed: false })
    refused = err instanceof ApiError && (err.status === 404 || err.status === 401)
    if (refused) return
    // Polling goes on meanwhile. Longer each time, so a manager that is down is not hammered.
    reopen = window.setTimeout(openStream, Math.min(30_000, 1000 * 2 ** failures))
    failures += 1
  }
  followEvents(onScreen, told, mine.signal).then(() => ended(), ended)
}

/** Have the stream send `id`'s stats. Leaving one run's page for another's is one reopening. */
function putOnScreen(id: string | null) {
  onScreen = id
  if (!isLive()) return
  window.clearTimeout(reopen)
  reopen = window.setTimeout(openStream, 0)
}

/** Whether these rows hold a run, not heard of before, that a schedule started: its last and next
 * run have changed, so the catalog is read at once. */
function scheduleFired(rows: A.ExecutionSummary[]): boolean {
  const known = new Set(state.executions.map((e) => e.execution_id))
  return state.loaded && rows.some((r) => r.triggered_by === 'schedule' && !known.has(r.execution_id))
}

const readCatalog = () =>
  Promise.all([
    live.read.pipelines(),
    live.read.schedules(),
    live.read.dlq('pending'),
    live.read.dlq('completed'),
    live.read.dlq('cancelled'),
    live.read.archive(),
  ])

const pollCatalog = inOrder(async () => {
  const answers = await readCatalog()
  return () => putCatalog(answers)
}, notRead('catalog'))

function putCatalog([{ pipelines, problems }, schedules, queued, ran, cancelled, archive]: Awaited<ReturnType<typeof readCatalog>>) {
  const sched = schedules.map((r) => live.toSchedule(r, state.executions))
  startedBy = {
    schedule: new Set(sched.map((s) => s.last_execution_id).filter((x): x is string => Boolean(x))),
    dlq: new Set(ran.jobs.map((d) => d.execution_id).filter((x): x is string => Boolean(x))),
  }
  commit({
    pipelines: pipelines.map((r) => live.toPipeline(r, sched)),
    schedules: sched,
    dlq: queued.jobs.map(live.toDlq),
    dlq_unread: queued.total - queued.jobs.length,
    archive: [
      ...[...ran.jobs, ...cancelled.jobs].map(live.toSettled),
      ...archive.jobs.map(live.toArchived),
    ].sort((a, b) => b.archived_at.localeCompare(a.archived_at)),
    archive_unread: [ran, cancelled, archive].reduce((n, r) => n + r.total - r.jobs.length, 0),
    problems,
  })
  failed.catalog = null
  haveRead.catalog = true
}

/** Whose last 24 hours the Errors page asks for: every pipeline's, or one's. */
let dayOf = ''

/** Apart from the catalog, which a slow count over a day's jobs must not hold back. */
const pollDay = inOrder(async () => {
  const pipeline = dayOf
  const put = (change: Partial<State>) => () => {
    if (pipeline === dayOf) commit(change)
  }
  try {
    return put({ day: await live.read.day(pipeline), day_of: pipeline, day_error: null })
  } catch (err) {
    return put({ day_error: message(err) })
  }
})

export const RECENT_HOURS = 6
const pollFailed = inOrder(async () => {
  const rows = await live.read.failedSince(new Date(serverNow() - RECENT_HOURS * 3600_000).toISOString())
  return () => commit({ failed_recently: rows.map((r) => ({ id: r.execution_id, at: live.iso(r.created_at) ?? '' })) })
})

/** How many runs of the last hours failed: those read for this, and what the list says since. */
export function failedRecently(s: State): number {
  const from = serverNow() - RECENT_HOURS * 3600_000
  const ids = new Set(s.failed_recently.filter((r) => Date.parse(r.at) > from).map((r) => r.id))
  for (const e of s.executions) {
    if (e.state === 'failed' && Date.parse(e.created_at) > from) ids.add(e.execution_id)
    else ids.delete(e.execution_id)
  }
  return ids.size
}

/** Load the manager's last 24 hours now: the pages that show it call this when they open, so
 * they never show what the catalog poll last read (up to 15 s old) after a run just ended. */
export function useDayOnOpen(pipeline = '') {
  useEffect(() => {
    // The last failure was about another pipeline's day.
    if (pipeline !== dayOf) commit({ day_error: null })
    dayOf = pipeline
    if (!isLive()) return
    void pollDay()
  }, [pipeline])
}

/** Apart from the catalog: a manager without the route (or a probe that fails) must not stop
 * the rest of the console from loading. */
const pollHealth = inOrder(
  async () => {
    const health = await live.read.health()
    return () => commit({ health })
  },
  () => commit({ health: null }),
)

/** The deployment's level, from `GET /analytics/status`: off (a 404) is live only. Apart from
 * the catalog, like the health probe: history failing must not blank the live screens, and a
 * status that could not be read leaves the level as it was. */
let historyOff = false
const pollHistory = inOrder(
  async () => {
    // Off (a 404) is a setting of the deployment, so it is asked once per page: the browser logs
    // every 404, and a console polling for it would fill the log of a deployment without history.
    if (historyOff) return () => undefined
    const status = await live.read.historyStatus()
    if (!status) {
      historyOff = true
      return () => commit({ history: null, history_asked: true, level: 'live' })
    }
    const behind = Math.max(0, ...status.streams.map((s) => s.lag_seconds))
    return () => commit({ history: status, history_asked: true, level: status.telemetry ? 'telemetry' : 'history', synced_at: serverNow() - behind * 1000 })
  },
  // not answered this time: the next poll asks again
  () => commit({ history_asked: true }),
)

/** How many days back a history read may go (30 in the mock). */
export function useMaxRangeDays(): number {
  return useStore((s) => s.history?.max_range_days ?? 30)
}

async function refresh(what: 'executions' | 'all' = 'executions', poll = false) {
  if (isSignedOut()) return
  if (what === 'all') {
    // Beside the lists, which wait for none of them: a slow one must not keep the console blank.
    void pollDay(poll)
    void pollFailed(poll)
    void pollHealth(poll)
    void pollHistory(poll)
    // The catalog first: a run is told apart by what a schedule or the DLQ started.
    await pollCatalog(poll)
  }
  await pollExecutions(poll)
  commit({ poll_error: pollError(), loaded: state.loaded || (haveRead.executions && haveRead.catalog) })
}

/** The mock data and its ticker, for a page with no API behind it. */
function showDemo() {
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

let started = false
/** Find out whether an API is behind this page, then poll it (or run the mock ticker). */
export function start(): () => void {
  if (started) return () => undefined
  started = true
  let fast: number | undefined
  let slow: number | undefined
  const seen = () => {
    if (!isLive()) return
    openStream()
    if (!document.hidden) void refresh()
  }
  const goLive = (config: ApiConfig | null) => {
    commit({ source: 'live', config, poll_error: null })
    void refresh('all')
    openStream()
    document.addEventListener('visibilitychange', seen)
    fast = window.setInterval(() => !document.hidden && !state.pushed && void refresh('executions', true), 3000)
    // Until the lists have been read once there is nothing to show, so they are asked for sooner.
    let waited = 0
    slow = window.setInterval(() => {
      waited += 1
      if (document.hidden || (state.loaded && waited < 5)) return
      waited = 0
      void refresh('all', true)
    }, 3000)
  }
  let again: number | undefined
  let stopped = false
  const connect = () =>
    api<unknown>('/config').then(
      (cfg) => {
        if (!stopped) (isConfig(cfg) ? goLive : showDemo)(cfg as ApiConfig)
      },
      (err: unknown) => {
        if (stopped) return
        const status = err instanceof ApiError ? err.status : 0
        // 401 is the API with a token missing or revoked: live, after sign-in.
        if (status === 401) return goLive(null)
        // Something answered that has no such route: the page is served without an API.
        if (status === 404) return showDemo()
        // No answer, or one that failed, says nothing about what is there: never invented data.
        commit({ poll_error: message(err) })
        again = window.setTimeout(connect, 3000)
      },
    )
  void connect()
  return () => {
    stopped = true
    started = false // React's strict mode leaves a page and opens it again
    window.clearInterval(ticker)
    ticker = undefined
    window.clearTimeout(again)
    window.clearInterval(fast)
    window.clearInterval(slow)
    document.removeEventListener('visibilitychange', seen)
    window.clearTimeout(reopen)
    stream?.abort()
    stream = null
  }
}

/** Ask the API who it is with this token (null: the one this tab holds, if any). Throws what it
 * answered instead. */
export async function checkApi(token: string | null): Promise<ApiConfig> {
  // A header holds Latin-1 only; fetch throws on the rest, which read as an API that is down.
  if (token && [...token].some((c) => c.codePointAt(0)! > 255)) throw new ApiError(401, 'Not a token')
  const cfg = await api<unknown>('/config', { token: token ?? sessionStorage.getItem(TOKEN_KEY) ?? '' })
  if (!isConfig(cfg)) throw new ApiError(0, 'Something else answered. Is this the Reflowfy API?')
  return cfg
}

/** Keep `token` for this tab once the API takes it, and read everything again with it. */
export async function signIn(token: string): Promise<ApiConfig> {
  const cfg = await checkApi(token)
  sessionStorage.setItem(TOKEN_KEY, token)
  reloadLive()
  return cfg
}

/** Forget the token, and stop reading with it until the next sign-in. */
export function signOut() {
  dropToken()
  window.clearTimeout(reopen)
  stream?.abort()
  stream = null
}

/** Why `checkApi` failed, for the person who typed the token. */
export function refusal(err: unknown): string {
  if (err instanceof ApiError && err.status === 401) return 'The API refused this token. Check REFLOWFY_API_TOKEN on the api.'
  return message(err)
}

/** So the first screen after signing in does not wait a poll. */
export function reloadLive() {
  if (isLive()) {
    void api<unknown>('/config').then((cfg) => isConfig(cfg) && commit({ config: cfg }), () => undefined)
    void refresh('all')
    refused = false
    openStream()
  }
}

// ---- Actions: the real route when live, the stand-in otherwise -------------------------------

export async function cancelExecution(id: string): Promise<{ jobs_cancelled: number }> {
  if (!isLive()) return mock_cancelExecution(id)
  const r = await call(() => live.write.cancel(id))
  await refresh()
  return { jobs_cancelled: typeof r.cancelled_jobs === 'number' ? r.cancelled_jobs : 0 }
}

export async function pauseExecution(id: string) {
  if (!isLive()) return mock_pauseExecution(id)
  await call(() => live.write.pause(id))
  await refresh()
}

export async function resumeExecution(id: string) {
  if (!isLive()) return mock_resumeExecution(id)
  await call(() => live.write.resume(id))
  await refresh()
}

/** `force`: also the failures the history does not hold yet, which it then never will. */
export async function retryFailed(id: string, errorType: string | null = null, force = false): Promise<{ requeued: number }> {
  if (!isLive()) return mock_retryFailed(id, errorType)
  const r = await call(() => live.write.retryFailed(id, errorType, force))
  if (r.requeued === 0) throw new ActionError('No failed jobs match')
  await refresh()
  return r
}

export async function forceFail(id: string, msg: string) {
  if (!isLive()) return mock_forceFail(id, msg)
  await call(() => live.write.forceFail(id, msg))
  await refresh()
}

export async function runPipeline(
  name: string,
  params: Record<string, unknown>,
  opts: RunOptions & { mode: ExecutionMode | null },
): Promise<string> {
  if (!isLive()) return mock_runPipeline(name, params, opts)
  const p = state.pipelines.find((x) => x.name === name)
  if (!p) throw new ActionError(`Pipeline '${name}' not found (404)`)
  const r = await call(() => live.write.run(p, params, opts.mode, opts))
  await refresh()
  return r.execution_id
}

/** The Elasticsearch sources Archaeologist can search; null when this deployment does not have it
 * (turned off, or a manager from before it). Throws when they could not be read. */
export async function searchableSources(): Promise<A.SearchableSource[] | null> {
  if (!isLive()) return SEARCHABLE
  try {
    const r = await call(live.read.searchableSources)
    return r.enabled ? r.sources : null
  } catch (err) {
    if (err instanceof ActionError && err.status === 404) return null
    throw err
  }
}

export function searchRecords(search: live.RecordSearch): Promise<A.FoundRecords> {
  return isLive() ? call(() => live.write.searchRecords(search)) : Promise.resolve(foundIn(search))
}

export async function runFound(
  name: string,
  found: A.FoundRecords,
  params: Record<string, unknown>,
  opts: RunOptions & { mode: ExecutionMode | null },
): Promise<string> {
  const { mode, ...options } = opts
  if (!isLive()) return mock_runPipeline(name, { ...params, records: Array(found.records).fill({}) }, opts)
  const r = await call(() => live.write.runFound(live.foundBody(name, found, params, mode, options)))
  await refresh()
  return r.execution_id
}

export async function pauseSchedules(pipeline: string, schedule: string | null, reason: string): Promise<number> {
  if (!isLive()) return mock_pauseSchedules(pipeline, schedule, reason)
  const r = await call(() => live.write.pauseSchedules(pipeline, schedule, reason))
  await refresh('all')
  return r.changed.length
}

export async function resumeSchedules(pipeline: string, schedule: string | null): Promise<number> {
  if (!isLive()) return mock_resumeSchedules(pipeline, schedule)
  const r = await call(() => live.write.resumeSchedules(pipeline, schedule))
  await refresh('all')
  return r.changed.length
}

export async function cancelDlq(jobId: string) {
  if (!isLive()) return mock_cancelDlq(jobId)
  await call(() => live.write.cancelDlq(jobId)).finally(() => refresh('all'))
}

export async function dispatchDlq(jobId: string): Promise<string> {
  if (!isLive()) return mock_dispatchDlq(jobId)
  // Refused, too: it may have been started or cancelled elsewhere, or moved to a later time.
  const r = await call(() => live.write.dispatchDlq(jobId)).finally(() => refresh('all'))
  const id = r.execution_id ?? r.execution_ids[0]
  if (!id) throw new ActionError('The DLQ job started no run')
  return id
}

/** Queue a run; what the manager noticed about it (a parameter it will ignore). */
export async function scheduleDlq(pipeline: string, payload: Record<string, unknown>, at: string, options: RunOptions): Promise<string[]> {
  if (!isLive()) return mock_scheduleDlq(pipeline, payload, at, options)
  const r = await call(() => live.write.scheduleDlq(pipeline, payload, at, options))
  await refresh('all')
  return r.warnings ?? []
}

// ---- Reads that are routes of their own when live ----------------------------------------------

const errorCache = new Map<string, ErrorGroup[]>()

/** The error groups of an execution: `/errors` once fetched (useErrors), else its error message. */
export function errorsFor(e: Execution): ErrorGroup[] {
  if (!isLive()) return mockErrorsFor(e)
  const cached = errorCache.get(e.execution_id)
  if (cached) return cached
  if (e.jobs.failed === 0 && !e.error_message) return []
  const { type, message: msg } = live.splitError(e.error_message)
  const at = e.completed_at ?? e.created_at
  return [{ error_type: type, retry_type: null, message: msg, count: e.jobs.failed, first_seen: at, last_seen: at, sample_job_id: '' }]
}

export function useErrors(e: Execution | undefined): ErrorGroup[] {
  useErrorGroups(e)
  return e ? errorsFor(e) : []
}

/** The error groups as `/errors` gives them: null until it has answered. */
export function useErrorGroups(e: Execution | undefined): { groups: ErrorGroup[] | null; failed: boolean; again: () => void } {
  const [, bump] = useState(0)
  const [unread, setUnread] = useState<string | null>(null)
  const [asked, setAsked] = useState(0)
  const again = () => {
    setUnread(null)
    setAsked((n) => n + 1)
  }
  const id = e?.execution_id
  const failed = e?.jobs.failed ?? 0
  const liveMode = useStore((s) => s.source === 'live')
  useEffect(() => {
    if (!liveMode || !id || failed === 0) return
    let alive = true
    live.read.errors(id).then(
      (rows) => {
        errorCache.set(id, live.toErrorGroups(rows))
        if (alive) bump((n) => n + 1)
      },
      () => alive && setUnread(id),
    )
    return () => {
      alive = false
    }
  }, [liveMode, id, failed, asked])
  if (!e || failed === 0) return { groups: [], failed: false, again }
  const groups = liveMode ? (errorCache.get(e.execution_id) ?? null) : mockErrorsFor(e)
  return { groups, failed: groups === null && unread === id, again }
}

// ---- The Executions list: one page of GET /executions ------------------------------------

export type ExecutionStateFilter = 'all' | 'active' | ExecutionState

export interface ExecutionFilters {
  state: ExecutionStateFilter
  pipeline: string
  trigger: string
  /** Hours back from now, or null for any time. */
  hours: number | null
  /** The last execution id of the page before (the manager's `before=` cursor). */
  before: string | null
}

const ACTIVE_STATES: ExecutionState[] = ['pending', 'running', 'paused']

/** The filters as `GET /executions` query parameters; `since` is taken at the call. */
export function executionQuery(f: ExecutionFilters, limit: number, now: number): Record<string, string | number | null> {
  return {
    state: f.state === 'all' ? null : f.state === 'active' ? ACTIVE_STATES.join(',') : f.state,
    pipeline: f.pipeline || null,
    triggered_by: f.trigger || null,
    since: f.hours === null ? null : new Date(now - f.hours * 3600_000).toISOString(),
    before: f.before,
    limit,
  }
}

/** The same filters as `GET /analytics/executions` reads them: a range is `from` (never
 * further back than the history answers for, which is also what "any time" means), and
 * `before` is the opaque `next_cursor` of the page before. */
export function historyExecutionQuery(f: ExecutionFilters, limit: number, maxDays: number, now: number): Record<string, string | number | null> {
  return {
    state: f.state === 'all' ? null : f.state === 'active' ? ACTIVE_STATES.join(',') : f.state,
    pipeline: f.pipeline || null,
    triggered_by: f.trigger || null,
    from: since(f.hours, maxDays, now),
    cursor: f.before,
    limit,
  }
}

/** The mock answering as the manager does: the same filters, newest first (ties by id,
 * descending), then the rows after `before`. */
export function mockExecutionPage(all: Execution[], f: ExecutionFilters, limit: number, now: number): Execution[] {
  const q = executionQuery(f, limit, now)
  const states = q.state ? String(q.state).split(',') : null
  const since = q.since ? Date.parse(String(q.since)) : null
  const rows = all
    .filter(
      (e) =>
        (!states || states.includes(e.state)) &&
        (!f.pipeline || e.pipeline_name === f.pipeline) &&
        (!f.trigger || e.triggered_by === f.trigger) &&
        (since === null || Date.parse(e.created_at) >= since),
    )
    .sort((a, b) => Date.parse(b.created_at) - Date.parse(a.created_at) || b.execution_id.localeCompare(a.execution_id))
  const from = f.before ? rows.findIndex((e) => e.execution_id === f.before) + 1 : 0
  return rows.slice(from, from + limit)
}

/** Which list `useExecutionPage` reads: a cursor of one means nothing to another. */
export function useExecutionList(): 'mock' | 'postgres' | 'history' {
  return useStore((s) => (s.source !== 'live' ? 'mock' : s.history && !s.history_down ? 'history' : 'postgres'))
}

/** A page of executions: the manager's when live (read again every 3 s), the mock's
 * otherwise. `more` says whether an older page exists (one row past the page is asked for);
 * `note`, what the rows shown leave out. */
export function useExecutionPage(f: ExecutionFilters, size: number) {
  const liveMode = useStore((s) => s.source === 'live')
  // With history on, the list is the merged one: any range the history keeps, one cursor. A
  // cursor belongs to the store that made it, so nothing is read before the store is known.
  const maxDays = useStore((s) => (s.source === 'live' && s.history && !s.history_down ? s.history.max_range_days : null))
  const down = useStore((s) => s.source === 'live' && s.history !== null && s.history_down)
  const asked = useStore((s) => s.history_asked)
  const all = useStore((s) => s.executions)
  const key = JSON.stringify(f)
  const [fetched, setFetched] = useState<{ key: string; rows: Execution[] | null; next: string | null; error: string | null } | null>(null)
  const days = useStore((s) => s.history?.max_range_days ?? 0)
  // Asked with the list's own query: a lighter one may be answered while this one still is not, and
  // the page would go back and forth between the two stores.
  useEffect(() => {
    if (!down) return
    const filters = JSON.parse(key) as ExecutionFilters
    const probe = () =>
      !document.hidden &&
      void live.read.historyExecutionPage(historyExecutionQuery({ ...filters, before: null }, size, days, serverNow())).then(() => commit({ history_down: false }), () => undefined)
    probe()
    const t = window.setInterval(probe, 15_000)
    return () => window.clearInterval(t)
  }, [down, key, size, days])
  useEffect(() => {
    if (!liveMode || !asked) return
    const filters = JSON.parse(key) as ExecutionFilters
    let alive = true
    let shown = false
    let read = { pushes, at: 0 }
    const show = (rows: Execution[], next: string | null) => {
      if (!alive) return
      shown = true
      setFetched({ key, rows, next, error: null })
    }
    const failed = (err: unknown) => {
      if (!alive) return
      // Only ClickHouse is away, and nothing is shown yet: Postgres still has the newest runs. A
      // later page cannot go on there, for its cursor is the history's.
      if (maxDays !== null && !shown && filters.before === null && err instanceof ApiError && err.status === 503) return commit({ history_down: true })
      setFetched((last) => (last?.key === key ? { ...last, error: message(err) } : { key, rows: null, next: null, error: message(err) }))
    }
    const known = () => new Map(state.executions.map((e) => [e.execution_id, e]))
    const tick = inOrder(async () => {
      read = { pushes, at: Date.now() }
      if (maxDays === null) {
        const rows = await live.read.executionPage(executionQuery(filters, size + 1, serverNow()))
        return () => {
          const prev = known()
          const page = rows.map((r) => live.toExecution(r, prev.get(String(r.execution_id)), startedBy.schedule, startedBy.dlq))
          show(page.slice(0, size), page.length > size ? page[size - 1].execution_id : null)
        }
      }
      const answer = await live.read.historyExecutionPage(historyExecutionQuery(filters, size, maxDays, serverNow()))
      return () => {
        const prev = known()
        show(answer.executions.map((r) => live.fromHistory(r, prev.get(r.execution_id), startedBy.schedule, startedBy.dlq)), answer.next_cursor)
      }
    }, failed)
    void tick()
    const t = window.setInterval(() => {
      // Nothing changed since: only what no event tells (a purge, a page of older rows) is left.
      if (document.hidden || (state.pushed && read.pushes === pushes && Date.now() - read.at < 15_000)) return
      void tick(true)
    }, 3000)
    return () => {
      alive = false
      window.clearInterval(t)
    }
  }, [liveMode, asked, key, size, maxDays])
  const mock = useMemo(
    () => (liveMode ? null : mockExecutionPage(all, JSON.parse(key) as ExecutionFilters, size + 1, Date.now())),
    [liveMode, all, key, size],
  )
  const answered = fetched?.key === key ? fetched : null
  // A row on the page is shown as it is now; the page itself is read again within 3 s.
  const now = useMemo(() => new Map(all.map((e) => [e.execution_id, e])), [all])
  const rows = mock ? mock.slice(0, size) : (answered?.rows ?? []).map((e) => now.get(e.execution_id) ?? e)
  const error = mock ? null : (answered?.error ?? null)
  const next = mock ? (mock.length > size ? mock[size - 1].execution_id : null) : (answered?.next ?? null)
  return {
    rows,
    /** What `before` is for the page after this one; null on the last page. */
    next,
    more: next !== null,
    loading: !mock && !answered,
    /** Why there is nothing to show. */
    error: answered?.rows ? null : error,
    note: error
      ? `This is the last answer. The list could not be read again: ${error}`
      : down
        ? 'The run history (ClickHouse) does not answer. Only the runs Postgres still holds are listed: older ones are missing.'
        : null,
  }
}

/** How many jobs of a run the filter holds. */
export const jobTotal = (e: Execution, filter: JobState | 'all') => (filter === 'all' ? e.total_jobs : e.jobs[filter])

/** A page of an execution's jobs: derived in the mock, `GET …/jobs` when live. */
export function useJobs(e: Execution | undefined, filter: JobState | 'all', offset: number, limit: number) {
  const liveMode = useStore((s) => s.source === 'live')
  const total = e ? jobTotal(e, filter) : 0
  const mock = useMemo(() => (!liveMode && e ? mockJobs(e, filter, offset, limit) : null), [liveMode, e, filter, offset, limit])
  const [fetched, setFetched] = useState<{ key: string; jobs: Job[]; error: string | null } | null>(null)
  const id = e?.execution_id
  const [asked, setAsked] = useState(0)
  const again = () => {
    setFetched(null)
    setAsked((n) => n + 1)
  }
  // Refetch when the counts move, not on every poll.
  const signal = e ? JSON.stringify(e.jobs) : ''
  const key = `${id}|${filter}|${offset}|${limit}`
  useEffect(() => {
    if (!liveMode || !id) return
    let alive = true
    live.read.jobs(id, filter, offset, limit).then(
      (rows) => alive && setFetched({ key, jobs: rows.map(live.toJob), error: null }),
      (err: unknown) => alive && setFetched({ key, jobs: [], error: message(err) }),
    )
    return () => {
      alive = false
    }
  }, [liveMode, id, filter, offset, limit, key, signal, asked])
  if (mock) return { jobs: mock.jobs, total: mock.total, loading: false, error: null, again }
  const read = fetched?.key === key ? fetched : null
  return { jobs: read?.jobs ?? [], total, loading: !read, error: read?.error ?? null, again }
}

/** Keep an open execution current: its stats pushed, or `/stats` every 2 s while they are not.
 * 'missing' once it answers 404, 'unread' while it only fails. */
export function useWatchExecution(id: string): 'ready' | 'loading' | 'missing' | 'unread' {
  const liveMode = useStore((s) => s.source === 'live')
  const probing = useStore((s) => s.source === 'probing')
  const present = useStore((s) => s.executions.some((e) => e.execution_id === id))
  const read = useStore((s) => s.executions.some((e) => e.execution_id === id && e.stats_read))
  const [missing, setMissing] = useState<string | null>(null)
  const [unread, setUnread] = useState<string | null>(null)
  useEffect(() => {
    if (!liveMode || !id) return
    let alive = true
    putOnScreen(id)
    const tick = () =>
      readStats(id).catch((err: unknown) => {
        if (alive) (err instanceof ApiError && err.status === 404 ? setMissing : setUnread)(id)
      })
    void tick()
    const t = window.setInterval(() => !document.hidden && !state.pushed && void tick(), 2000)
    return () => {
      alive = false
      putOnScreen(null)
      window.clearInterval(t)
    }
  }, [liveMode, id])
  if (probing) return 'loading'
  if (!liveMode) return present ? 'ready' : 'missing'
  if (missing === id) return 'missing'
  if (unread === id && !read) return 'unread'
  return present ? 'ready' : 'loading'
}

const BOARD_RUNS = 8
/** Read `/stats` of the first open runs of a board, every 10 s: a row of the list does not say how
 * much of a run is in flight, nor how fast it goes. */
export function useStatsOf(rows: Execution[]) {
  const liveMode = useStore((s) => s.source === 'live')
  const ids = rows.filter((e) => live.isOpen(e.state)).slice(0, BOARD_RUNS).map((e) => e.execution_id).join(',')
  useEffect(() => {
    if (!liveMode || !ids) return
    const tick = () => {
      if (document.hidden) return
      for (const id of ids.split(',')) void readStats(id).catch(() => undefined)
    }
    tick()
    const t = window.setInterval(tick, 10_000)
    return () => window.clearInterval(t)
  }, [liveMode, ids])
}

/** `/stats` of one run onto its row, unless an event said something newer meanwhile. */
async function readStats(id: string) {
  const asked = pushes
  const s = await live.read.stats(id)
  if (!pushedSince(id, asked)) applyStats(s)
}

const SERVICE_NAMES: Record<string, string> = { manager: 'Manager', postgres: 'Postgres', kafka: 'Kafka', workers: 'Workers' }

/** Each service: the health probe's, or what the polls themselves say. */
export function services(health: SystemHealth | null): ServiceHealth[] {
  if (!isLive()) return MOCK_SERVICES
  const down = Boolean(state.poll_error)
  const api: ServiceHealth = {
    name: 'API',
    status: down ? 'degraded' : 'ok',
    detail: state.config ? `reflowfy-api ${state.config.version}` : 'answering',
  }
  return health && !down
    ? [api, ...health.components.map((c) => ({ ...c, name: SERVICE_NAMES[c.name] ?? c.name }))]
    : [api, { name: 'Manager', status: down ? 'down' : 'ok', detail: down ? (state.poll_error ?? '') : 'answering through the API' }]
}
