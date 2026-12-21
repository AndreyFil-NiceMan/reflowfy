// Mock answers for the planned /analytics/* routes (ClickHouse history and telemetry).
// Each function names the route it stands in for; see ui/PLAN.md §3.
import { NOW, hash, rng } from './mockData'
import * as live from './live'
import type * as A from './schema'
import { errorsFor } from './store'
import type { Execution, Job, Pipeline } from './types'

const DAY = 24 * 3_600_000

export type RangeKey = '24h' | '7d' | '30d'
export const RANGE_HOURS: Record<RangeKey, number> = { '24h': 24, '7d': 168, '30d': 720 }

/** History is kept 30 days by default (`max_range_days` of `/analytics/status` says how far a
 * read may go back); Postgres keeps finished runs about a day. */
export function rangeAllowed(range: RangeKey, hasHistory: boolean, maxDays = 30): boolean {
  return range === '24h' || (hasHistory && RANGE_HOURS[range] <= maxDays * 24)
}

// ---- GET /analytics/pipelines/{name}/errors, across pipelines ----------------------------------

export interface ErrorRow {
  error_type: string
  message: string
  /** Every attempt that failed with it. */
  failures: number
  /** Jobs whose latest attempt failed with it. */
  failed_jobs: number
  pipelines: string[]
  affected_runs: number
  first_seen: string
  last_seen: string
  sample: { execution_id: string; job_id: string } | null
  /** Failures per day, oldest first, for the range. */
  series: number[]
  retried: boolean
}

export const NEVER_RETRIED = new Set(['PermanentDestinationError', 'RecordValidationError', 'StepOutputError', 'KeyError', 'TypeError', 'ValueError'])

export function errorsExplorer(executions: Execution[], range: RangeKey): ErrorRow[] {
  const days = RANGE_HOURS[range] / 24
  const scale = range === '24h' ? 1 : range === '7d' ? 4.6 : 17
  const byType = new Map<string, ErrorRow>()
  for (const e of executions) {
    for (const g of errorsFor(e)) {
      const row =
        byType.get(g.error_type) ??
        ({
          error_type: g.error_type,
          message: g.message,
          failures: 0,
          failed_jobs: 0,
          pipelines: [],
          affected_runs: 0,
          first_seen: g.first_seen,
          last_seen: g.last_seen,
          sample: { execution_id: e.execution_id, job_id: g.sample_job_id },
          series: [],
          retried: !NEVER_RETRIED.has(g.error_type),
        } satisfies ErrorRow)
      row.failed_jobs += g.count
      if (!row.pipelines.includes(e.pipeline_name)) row.pipelines.push(e.pipeline_name)
      row.affected_runs += 1
      if (g.last_seen > row.last_seen) row.last_seen = g.last_seen
      byType.set(g.error_type, row)
    }
  }
  return [...byType.values()]
    .map((row) => {
      const r = rng(hash(row.error_type + range))
      const failed_jobs = Math.round(row.failed_jobs * scale)
      const n = Math.max(7, Math.round(days))
      const series = Array.from({ length: n }, (_, i) => Math.round((failed_jobs / n) * (0.3 + r() * 1.4) * (i > n * 0.7 ? 1.8 : 1)))
      const firstSeenOffset = range === '24h' ? 6 : range === '7d' ? 4 * 24 : 19 * 24
      return {
        ...row,
        failed_jobs,
        failures: Math.round(failed_jobs * (row.retried ? 1.9 : 1)),
        affected_runs: Math.round(row.affected_runs * scale),
        first_seen: new Date(NOW - firstSeenOffset * 3_600_000 - r() * 3_600_000).toISOString(),
        series,
      }
    })
    .sort((a, b) => b.failed_jobs - a.failed_jobs)
}

/** The live level's answer: `/stats/errors?since=` (the last 24 hours, failed jobs in Postgres).
 * Postgres keeps each job's latest attempt only, so failures equal failed jobs and there is
 * no per-hour series. */
export function errorsFromManager(groups: A.ErrorGroup[]): ErrorRow[] {
  return groups.map((g) => {
    const [group] = live.toErrorGroups([g])
    const execution = g.sample_execution_id
    return {
      error_type: group.error_type,
      message: group.message,
      failures: group.count,
      failed_jobs: group.count,
      pipelines: g.pipelines,
      affected_runs: g.executions,
      first_seen: group.first_seen,
      last_seen: group.last_seen,
      sample: execution && group.sample_job_id ? { execution_id: execution, job_id: group.sample_job_id } : null,
      series: [],
      retried: !NEVER_RETRIED.has(group.error_type),
    }
  })
}

// ---- GET /analytics/pipelines/{name}/steps ------------------------------------------------------

export interface StepRow {
  step: string
  mode: string
  runs: number
  p50_ms: number
  p95_ms: number
  p99_ms: number
  records_in: number
  records_out: number
  skipped: number
}

export function slowestSteps(p: Pipeline, range: RangeKey): StepRow[] {
  const r = rng(hash(p.name + 'steps' + range))
  const runs = Math.round((range === '24h' ? 420 : range === '7d' ? 2_900 : 12_400) * (0.5 + r()))
  const rows: StepRow[] = [
    { step: `source.fetch · ${p.source.type}`, mode: 'fetch', base: 90 + r() * 400 },
    ...p.transformations.map((t) => ({ step: t.name, mode: t.mode, base: t.mode === 'per_record' ? 300 + r() * 1400 : 8 + r() * 120 })),
    { step: `destination.send · ${p.destination.type}`, mode: 'send', base: 60 + r() * 600 },
  ].map(({ step, mode, base }) => {
    const recordsIn = Math.round(runs * (400 + r() * 1600))
    const skipped = mode === 'per_record' ? Math.round(recordsIn * r() * 0.004) : 0
    return {
      step,
      mode,
      runs,
      p50_ms: Math.round(base),
      p95_ms: Math.round(base * (2.1 + r() * 1.6)),
      p99_ms: Math.round(base * (4 + r() * 4)),
      records_in: recordsIn,
      records_out: recordsIn - skipped,
      skipped,
    }
  })
  return rows.sort((a, b) => b.p95_ms - a.p95_ms)
}

/** GET /analytics/pipelines/{name}/timeseries?metric=jobs|failures&interval=1d */
export interface DailyRow {
  at: string
  jobs: number
  failed: number
}

export function dailyRuns(p: Pipeline, range: RangeKey): DailyRow[] {
  const r = rng(hash(p.name + 'daily' + range))
  const n = range === '24h' ? 24 : RANGE_HOURS[range] / 24
  const step = range === '24h' ? 3_600_000 : DAY
  return Array.from({ length: n }, (_, i) => {
    const jobs = Math.round((range === '24h' ? 60 : 1_300) * (0.6 + r() * 0.8))
    const failed = Math.round(jobs * (i > n - 3 ? 0.06 + r() * 0.05 : r() * 0.012))
    return { at: new Date(NOW - (n - 1 - i) * step).toISOString(), jobs, failed }
  })
}

// ---- GET /analytics/system and /analytics/status -------------------------------------------------

export interface PodRow {
  name: string
  service: 'api' | 'reflow-manager' | 'worker' | 'otel-collector'
  status: 'ok' | 'degraded'
  cpu: number
  cpu_limit: number
  mem_mb: number
  mem_limit_mb: number
  restarts: number
  detail: string
}

export function systemPods(busyWorkers: number): PodRow[] {
  const r = rng(hash('pods'))
  const pod = (name: string, service: PodRow['service'], cpu: number, mem: number, memLimit: number, detail: string, restarts = 0): PodRow => ({
    name,
    service,
    status: cpu / 1 > 0.9 ? 'degraded' : 'ok',
    cpu,
    cpu_limit: 1,
    mem_mb: Math.round(mem),
    mem_limit_mb: memLimit,
    restarts,
    detail,
  })
  return [
    pod('reflowfy-api-7c9f4-2xk8p', 'api', 0.08 + r() * 0.05, 180 + r() * 40, 512, 'p95 41 ms'),
    pod('reflowfy-api-7c9f4-9mq4d', 'api', 0.07 + r() * 0.05, 176 + r() * 40, 512, 'p95 39 ms'),
    pod('reflowfy-manager-0', 'reflow-manager', 0.41 + r() * 0.1, 610 + r() * 80, 1024, 'leader · 6 drive loops'),
    pod('reflowfy-manager-1', 'reflow-manager', 0.05 + r() * 0.03, 290 + r() * 30, 1024, 'standby'),
    ...Array.from({ length: 6 }, (_, i) =>
      pod(
        `reflowfy-worker-${i + 1}`,
        'worker',
        i < busyWorkers ? 0.55 + r() * (i === 2 ? 0.42 : 0.3) : 0.03 + r() * 0.03,
        420 + r() * (i === 2 ? 560 : 260),
        1024,
        i < busyWorkers ? `busy · partition p${i}` : 'idle',
        i === 2 ? 1 : 0,
      ),
    ),
    pod('reflowfy-otel-collector-5d8b6-tq2wz', 'otel-collector', 0.12 + r() * 0.05, 140 + r() * 30, 256, 'traces + metrics → ClickHouse'),
  ]
}

/** A stream of `GET /analytics/status`. */
export interface SyncStream {
  stream: string
  table: string
  lag_s: number
  pending_rows: number
  synced_until: string | null
}

export const STREAM_TABLES: Record<string, string> = {
  executions: 'executions',
  jobs: 'job_outcomes + job_steps',
  pipeline_starts: 'pipeline_starts',
}

export function syncStreams(syncedAt: number, now: number): SyncStream[] {
  const base = Math.max(1, Math.round((now - syncedAt) / 1000))
  const until = new Date(syncedAt).toISOString()
  return [
    { stream: 'executions', table: STREAM_TABLES.executions, lag_s: base, pending_rows: 0, synced_until: until },
    { stream: 'jobs', table: STREAM_TABLES.jobs, lag_s: base + 2, pending_rows: 14, synced_until: until },
    { stream: 'pipeline_starts', table: STREAM_TABLES.pipeline_starts, lag_s: base, pending_rows: 0, synced_until: until },
  ]
}

// ---- GET /analytics/jobs/{job_id}/trace ----------------------------------------------------------

export interface Span {
  id: string
  name: string
  depth: number
  start_ms: number
  duration_ms: number
  status: 'ok' | 'error' | 'skipped'
  attrs: string
  events: string[]
}

export interface JobTrace {
  trace_id: string
  kept: boolean
  /** Why it was kept: the sampling decision the worker made. */
  reason: 'failed' | 'slow' | 'sampled' | null
  spans: Span[]
}

export function traceIdOf(jobId: string): string {
  const r = rng(hash(jobId + 'trace'))
  return Array.from({ length: 32 }, () => '0123456789abcdef'[Math.floor(r() * 16)]).join('')
}

export function jobTrace(job: Job, p: Pipeline | undefined): JobTrace {
  const trace_id = traceIdOf(job.job_id)
  const slow = (job.duration_ms ?? 0) > 9_000
  const sampled = hash(job.job_id) % 10 === 0
  const failed = job.state === 'failed'
  const kept = failed || slow || sampled
  if (!kept) return { trace_id, kept, reason: null, spans: [] }
  const s = job.stats
  const spans: Span[] = []
  const total = job.duration_ms ?? 1_000
  let t = 0
  const add = (name: string, depth: number, dur: number, status: Span['status'], attrs: string, events: string[] = []) => {
    spans.push({ id: `${spans.length}`, name, depth, start_ms: t, duration_ms: dur, status, attrs, events })
    t += dur
  }
  const fetchMs = Math.round(total * 0.18)
  add(`source.fetch`, 1, fetchMs, 'ok', `${p?.source.type ?? job.source.type} · records_out=${s.records_fetched}`)
  for (const st of s.steps) {
    const skipped = Object.values(st.skip_reasons).reduce((a, b) => a + b, 0)
    add(
      `transform ${st.name}`,
      1,
      Math.round(st.duration_ms),
      st.mode === 'skipped' ? 'skipped' : 'ok',
      `mode=${st.mode}${st.concurrency ? ` concurrency=${st.concurrency}` : ''} in=${st.records_in} out=${st.records_out}${skipped ? ` skipped=${skipped}` : ''}`,
      Object.entries(s.step_retries)
        .filter(([k]) => k === st.name)
        .map(([, n]) => `retry ×${n} TimeoutError`),
    )
  }
  if (s.records_deduplicated > 0 || p?.enable_duplicate_records === false) {
    add('dedup', 1, Math.max(4, Math.round(total * 0.03)), 'ok', `claimed=${s.records_sent || s.records_fetched - s.records_deduplicated} dropped=${s.records_deduplicated}`)
  }
  const sendStart = t
  const sendMs = Math.max(20, total - t)
  spans.push({
    id: 'send',
    name: 'destination.send',
    depth: 1,
    start_ms: sendStart,
    duration_ms: sendMs,
    status: failed ? 'error' : 'ok',
    attrs: failed ? `exception.type=${job.error_type}` : `records=${s.records_sent}`,
    events: failed && job.error_type === 'PermanentDestinationError' ? ['record 14: HTTP 404 (not retried)'] : [],
  })
  spans.push({
    id: 'send-1',
    name: `send ${p?.destination.type === 'kafka' ? 'KafkaDestination' : p?.destination.type === 'api' ? 'ApiDestination' : 'ConsoleDestination'}`,
    depth: 2,
    start_ms: sendStart + 2,
    duration_ms: sendMs - 4,
    status: failed ? 'error' : 'ok',
    attrs: p?.destination.summary.split(' · ').slice(1, 2).join('') ?? '',
    events: [],
  })
  spans.unshift({
    id: 'root',
    name: 'process_job',
    depth: 0,
    start_ms: 0,
    duration_ms: Math.max(total, t),
    status: failed ? 'error' : 'ok',
    attrs: `outcome=${failed ? 'failed' : s.skip_reason ? 'skipped' : job.state} batch=${job.batch_number}`,
    events: [],
  })
  return { trace_id, kept, reason: failed ? 'failed' : slow ? 'slow' : 'sampled', spans }
}

// ---- Kibana (D14): a Discover link filtered by job, execution or trace ---------------------------

export const KIBANA_URL = 'https://kibana.prod-eu.internal'

export function kibanaLogsUrl(filter: { job_id?: string; execution_id?: string }): string {
  const q = filter.job_id ? `job_id:"${filter.job_id}"` : `execution_id:"${filter.execution_id}"`
  return `${KIBANA_URL}/app/discover#/?_a=(dataSource:(dataViewId:'reflowfy-logs-*'),query:(language:kuery,query:'${encodeURIComponent(q)}'))`
}
