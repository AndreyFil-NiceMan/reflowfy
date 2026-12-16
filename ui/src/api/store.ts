// An in-memory stand-in for the manager: the mock data plus the actions the real routes take,
// and a ticker that moves running executions forward so the screens show live change.
import { useSyncExternalStore } from 'react'
import {
  ARCHIVE,
  DLQ,
  EXECUTIONS,
  NOW,
  PIPELINES,
  SCHEDULES,
  errorsFor,
  hash,
  jobAt,
  nextCron,
  rng,
} from './mockData'
import type {
  ArchivedDlqJob,
  DlqJob,
  Execution,
  ExecutionMode,
  Job,
  JobState,
  Overview,
  Pipeline,
  Schedule,
} from './types'

interface State {
  executions: Execution[]
  pipelines: Pipeline[]
  schedules: Schedule[]
  dlq: DlqJob[]
  archive: ArchivedDlqJob[]
  /** What the deployment has on: Postgres only, + ClickHouse history, + collector telemetry. */
  level: DataLevel
  /** Last history sync (ClickHouse), for "synced Ns ago". */
  synced_at: number
  version: number
}

export type DataLevel = 'live' | 'history' | 'telemetry'

let state: State = {
  executions: EXECUTIONS,
  pipelines: PIPELINES,
  schedules: SCHEDULES,
  dlq: DLQ,
  archive: ARCHIVE,
  level: 'telemetry',
  synced_at: Date.now(),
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

export class ActionError extends Error {}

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

export function cancelExecution(id: string): { jobs_cancelled: number } {
  const e = find(id)
  if (TERMINAL.has(e.state)) throw new ActionError(`Execution is already ${e.state} (409)`)
  const n = e.jobs.pending + e.jobs.dispatched
  patchExecution(id, (x) => ({
    ...x,
    state: x.jobs.running > 0 ? 'cancelled' : 'cancelled',
    completed_at: nowIso(),
    in_flight: x.jobs.running,
    error_message: 'Cancelled by operator',
    jobs: { ...x.jobs, cancelled: x.jobs.cancelled + n, pending: 0, dispatched: 0 },
  }))
  return { jobs_cancelled: n }
}

export function pauseExecution(id: string) {
  const e = find(id)
  if (e.state !== 'running' && e.state !== 'pending') throw new ActionError(`Cannot pause a ${e.state} execution`)
  patchExecution(id, (x) => ({ ...x, state: 'paused' }))
}

export function resumeExecution(id: string) {
  const e = find(id)
  if (e.state !== 'paused') throw new ActionError(`Cannot resume a ${e.state} execution`)
  patchExecution(id, (x) => ({ ...x, state: 'running' }))
}

export function retryFailed(id: string, errorContains?: string): { requeued: number } {
  const e = find(id)
  if (e.state === 'paused') throw new ActionError('Execution is paused: resume it first (409)')
  const groups = errorsFor(e)
  const matched = errorContains
    ? groups.filter((g) => `${g.error_type}: ${g.message}`.toLowerCase().includes(errorContains.toLowerCase()))
    : groups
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

export function forceFail(id: string, message: string) {
  const e = find(id)
  if (TERMINAL.has(e.state)) throw new ActionError(`Execution is already ${e.state}`)
  patchExecution(id, (x) => ({ ...x, state: 'failed', completed_at: nowIso(), error_message: message || 'Force-failed by operator' }))
}

// ---- Runs (POST /pipelines/{folder}/{name}/run) --------------------------------------------

export function runPipeline(
  name: string,
  params: Record<string, unknown>,
  opts: { mode: ExecutionMode; rate_limit: number | null },
): string {
  const p = state.pipelines.find((x) => x.name === name)
  if (!p) throw new ActionError(`Pipeline '${name}' not found (404)`)
  const r = rng(Date.now())
  const id = `${(r() * 1e8).toString(16).slice(0, 8)}-${(r() * 1e4).toString(16).slice(0, 4)}-4${(r() * 1e3).toString(16).slice(0, 3)}-a${(r() * 1e3).toString(16).slice(0, 3)}-${(r() * 1e15).toString(16).slice(0, 12)}`.replace(/\./g, '0')
  const records = Array.isArray(params.records) ? params.records.length : null
  const total =
    p.kind === 'push' ? Math.ceil((records ?? 1) / (p.records_per_job ?? 100)) : 120 + Math.floor(r() * 400)
  const shownParams = records !== null ? { ...params, records: { count: records } } : params
  const e: Execution = {
    execution_id: id,
    pipeline_name: name,
    state: 'pending',
    mode: opts.mode,
    triggered_by: 'api',
    created_at: nowIso(),
    started_at: null,
    completed_at: null,
    plan_complete: false,
    total_jobs: total,
    jobs: { pending: 0, dispatched: 0, running: 0, completed: 0, failed: 0, deduplicated: 0, cancelled: 0 },
    jobs_retry_scheduled: 0,
    records_in: 0,
    records_out: 0,
    records_skipped: 0,
    records_deduplicated: 0,
    rate_limit: opts.rate_limit ?? p.rate_limit,
    in_flight: 0,
    max_in_flight: 1000,
    checkpoints_total: Math.max(1, Math.ceil(total / 500)),
    checkpoints_done: 0,
    depth: 0,
    parent_execution_id: null,
    children: [],
    hooks: null,
    error_message: null,
    runtime_params: shownParams,
    rate_history: Array(30).fill(0),
  }
  commit({ executions: [e, ...state.executions] })
  return id
}

// ---- Schedules ---------------------------------------------------------------------------------

export function pauseSchedules(pipeline: string, schedule: string | null, reason: string): number {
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

export function resumeSchedules(pipeline: string, schedule: string | null): number {
  let changed = 0
  commit({
    schedules: state.schedules.map((s) => {
      if (s.pipeline_name !== pipeline || (schedule && s.schedule_name !== schedule) || !s.paused) return s
      changed++
      return {
        ...s,
        paused: false,
        paused_at: null,
        paused_reason: null,
        next_run_at: new Date(nextCron(s.cron, Date.now())).toISOString(),
      }
    }),
  })
  syncPipelineSchedules()
  return changed
}

function syncPipelineSchedules() {
  commit({
    pipelines: state.pipelines.map((p) => ({
      ...p,
      schedules: state.schedules.filter((s) => s.pipeline_name === p.name),
    })),
  })
}

// ---- DLQ -------------------------------------------------------------------------------------

export function cancelDlq(jobId: string) {
  const j = state.dlq.find((x) => x.job_id === jobId)
  if (!j || j.status !== 'pending') throw new ActionError('Only a pending DLQ job can be cancelled (400)')
  commit({
    dlq: state.dlq.filter((x) => x.job_id !== jobId),
    archive: [
      { job_id: j.job_id, pipeline_name: j.pipeline_name, archived_at: nowIso(), outcome: 'cancelled', reason: j.reason, execution_id: null, job_payload: j.job_payload },
      ...state.archive,
    ],
  })
}

export function dispatchDlq(jobId: string): string {
  const j = state.dlq.find((x) => x.job_id === jobId)
  if (!j || j.status !== 'pending') throw new ActionError('Only a pending DLQ job can be dispatched')
  const id = runPipeline(j.pipeline_name, j.job_payload, { mode: 'distributed', rate_limit: null })
  patchExecution(id, (x) => ({ ...x, triggered_by: 'dlq' }))
  commit({
    dlq: state.dlq.filter((x) => x.job_id !== jobId),
    archive: [
      { job_id: j.job_id, pipeline_name: j.pipeline_name, archived_at: nowIso(), outcome: 'completed', reason: j.reason, execution_id: id, job_payload: j.job_payload },
      ...state.archive,
    ],
  })
  return id
}

export function scheduleDlq(pipeline: string, payload: Record<string, unknown>, at: string, reason: string) {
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
        reason,
        job_payload: payload,
        execution_id: null,
      },
    ],
  })
}

// ---- Reads -------------------------------------------------------------------------------------

export function getJobs(e: Execution, filter: JobState | 'all', offset: number, limit: number): { jobs: Job[]; total: number } {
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

export function findJob(e: Execution, jobId: string): Job | null {
  for (let i = 0; i < Math.min(e.total_jobs, 20000); i++) {
    const j = jobAt(e, i)
    if (j.job_id === jobId) return j
  }
  return null
}

export { errorsFor }

export function overview(s: { executions: Execution[] }): Overview {
  const r = rng(hash('overview'))
  const BUCKET = 10 * 60_000
  const start = Math.floor(NOW / BUCKET) * BUCKET - 35 * BUCKET
  const incidentAt = start + 25 * BUCKET
  const throughput = Array.from({ length: 36 }, (_, i) => {
    const t = start + i * BUCKET
    const wave = 260 + 90 * Math.sin(i / 4) + r() * 70
    const incident = i >= 25
    return {
      at: new Date(t).toISOString(),
      completed: Math.round(incident ? wave * 0.72 : wave),
      failed: Math.round(incident ? 30 + r() * 28 : r() * 4),
    }
  })
  const failing = s.executions.filter((e) => e.jobs.failed > 0 && Date.parse(e.created_at) > NOW - 24 * 3600_000)
  const byType = new Map<string, { count: number; pipelines: Set<string> }>()
  for (const e of failing) {
    for (const g of errorsFor(e)) {
      const v = byType.get(g.error_type) ?? { count: 0, pipelines: new Set<string>() }
      v.count += g.count
      v.pipelines.add(e.pipeline_name)
      byType.set(g.error_type, v)
    }
  }
  const day = s.executions.filter((e) => Date.parse(e.created_at) > NOW - 24 * 3600_000)
  const sum = (f: (e: Execution) => number) => day.reduce((a, e) => a + f(e), 0)
  return {
    services: [
      { name: 'API', status: 'ok', detail: '2 replicas · p95 41 ms' },
      { name: 'Manager', status: 'ok', detail: 'leader pod 0 · 6 drive loops' },
      { name: 'Workers', status: 'ok', detail: '6 online · 4 busy' },
      { name: 'Kafka', status: 'degraded', detail: 'reflow.jobs lag 2,184' },
      { name: 'Postgres', status: 'ok', detail: '31 of 200 conns' },
    ],
    workers: { online: 6, busy: 4, partitions: 6 },
    jobs_last_24h: {
      completed: sum((e) => e.jobs.completed),
      failed: sum((e) => e.jobs.failed),
      deduplicated: sum((e) => e.jobs.deduplicated),
      retried: 61,
    },
    records_last_24h: {
      in: sum((e) => e.records_in),
      out: sum((e) => e.records_out),
      skipped: sum((e) => e.records_skipped),
      deduplicated: sum((e) => e.records_deduplicated),
    },
    throughput,
    incident: { at: new Date(incidentAt).toISOString(), label: 'customer_sync: CRM API 404s begin' },
    failures_by_type: [...byType.entries()]
      .map(([error_type, v]) => ({ error_type, count: v.count, pipelines: [...v.pipelines] }))
      .sort((a, b) => b.count - a.count),
  }
}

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
    error_message: done && j.failed > 0 ? `${j.failed} jobs failed` : e.error_message,
    in_flight: j.running + j.dispatched,
    records_in: e.records_in + recIn,
    records_out: e.records_out + Math.round(recIn * 0.97),
    records_skipped: e.records_skipped + Math.round(recIn * 0.006),
    checkpoints_done: Math.min(e.checkpoints_total, Math.floor(((e.total_jobs - left) / Math.max(1, e.total_jobs)) * e.checkpoints_total)),
    rate_history: [...e.rate_history.slice(1), finish * 30],
  }
}

let ticker: number | undefined
export function startTicker() {
  if (ticker !== undefined) return
  const r = rng(7)
  ticker = window.setInterval(() => {
    if (document.hidden) return
    const synced = Date.now() - state.synced_at >= 10_000 ? { synced_at: Date.now() } : {}
    commit({ executions: state.executions.map((e) => advance(e, r)), ...synced })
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
