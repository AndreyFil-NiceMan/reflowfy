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

// ---- GET /analytics/overview and /analytics/pipelines -------------------------------------------

/** Every pipeline's finished jobs over a range. `failures` counts attempts; `days` holds hours
 * for the last 24. */
export interface OverviewHistory {
  jobs: number
  failures: number
  success_rate: number | null
  records_out: number
  top_failing: A.PipelineFailures[]
  days: DailyRow[]
}

export function overviewHistory(pipelines: Pipeline[], range: RangeKey): OverviewHistory {
  const each = pipelines.map((p) => ({ pipeline: p.name, days: dailyRuns(p, range) }))
  const days = each[0].days.map((d, i) => ({
    at: d.at,
    jobs: each.reduce((a, p) => a + p.days[i].jobs, 0),
    failed: each.reduce((a, p) => a + p.days[i].failed, 0),
  }))
  const jobs = days.reduce((a, d) => a + d.jobs, 0)
  const failures = days.reduce((a, d) => a + d.failed, 0)
  return {
    jobs,
    failures,
    success_rate: 1 - failures / jobs,
    records_out: jobs * 840,
    top_failing: each
      .map((p) => ({ pipeline: p.pipeline, failures: p.days.reduce((a, d) => a + d.failed, 0) }))
      .sort((a, b) => b.failures - a.failures),
    days,
  }
}

export function pipelineSummaries(pipelines: Pipeline[], range: RangeKey): Map<string, A.PipelineHistory> {
  return new Map(
    pipelines.map((p) => {
      const days = dailyRuns(p, range)
      const r = rng(hash(p.name + 'summary' + range))
      const runs = 20 + Math.round(r() * 200)
      const failed = Math.round(runs * r() * 0.08)
      const p50 = 200 + r() * 2_000
      const summary: A.PipelineHistory = {
        pipeline: p.name,
        runs,
        runs_by_state: { completed: runs - failed, failed },
        success_rate: (runs - failed) / runs,
        records_in: runs * 5_000,
        records_out: runs * 4_950,
        jobs: days.reduce((a, d) => a + d.jobs, 0),
        job_p50_ms: p50,
        job_p95_ms: p50 * (2 + r() * 2),
        last_run_at: new Date(NOW).toISOString(),
        last_state: 'completed',
        daily_jobs: days.map((d) => ({ day: d.at, jobs: d.jobs })),
      }
      return [p.name, summary]
    }),
  )
}

// ---- GET /analytics/system and /analytics/status -------------------------------------------------

/** Points of the last hour, one a minute, wandering around `level`. */
function series(r: () => number, level: number, now: number): A.SystemPoint[] {
  return Array.from({ length: 60 }, (_, i) => ({ at: new Date(now - (59 - i) * 60_000).toISOString(), value: level * (0.85 + r() * 0.3) }))
}

export function systemUsage(busyWorkers: number, now: number): A.SystemUsage {
  const r = rng(hash('pods'))
  const process = (instance: string, service: string, cpu: number, mib: number): A.ProcessUsage => ({
    service,
    instance,
    last_seen_at: new Date(now - 5_000).toISOString(),
    logs_dropped: 0,
    cpu_cores: series(r, cpu, now),
    memory_bytes: series(r, mib * 1024 * 1024, now),
  })
  return {
    available: true,
    window: { start: new Date(now - 3_600_000).toISOString(), end: new Date(now).toISOString() },
    step_seconds: 60,
    processes: [
      process('reflowfy-api-7c9f4-2xk8p', 'api', 0.1, 200),
      process('reflowfy-api-7c9f4-9mq4d', 'api', 0.09, 190),
      process('reflowfy-manager-0', 'reflow-manager', 0.45, 640),
      process('reflowfy-manager-1', 'reflow-manager', 0.06, 300),
      ...Array.from({ length: 6 }, (_, i) => process(`reflowfy-worker-${i + 1}`, 'worker', i < busyWorkers ? 0.7 : 0.04, 480 + i * 30)),
    ],
    dlq_depth: series(r, 2, now),
  }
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

export function traceIdOf(jobId: string): string {
  const r = rng(hash(jobId + 'trace'))
  return Array.from({ length: 32 }, () => '0123456789abcdef'[Math.floor(r() * 16)]).join('')
}

export function jobTrace(job: Job, p: Pipeline | undefined): A.JobTrace {
  const trace_id = traceIdOf(job.job_id)
  const failed = job.state === 'failed'
  if (!failed && job.state !== 'completed' && job.state !== 'deduplicated') return { available: false, reason: 'the job has not finished', traces: [] }
  // Every failed or slow job, and one in ten of the others.
  if (!failed && (job.duration_ms ?? 0) <= 9_000 && hash(job.job_id) % 10 !== 0)
    return { available: false, reason: "this job's trace was not kept (sampling)", traces: [] }
  const s = job.stats
  const began = Date.parse(job.created_at)
  const spans: A.TraceSpan[] = []
  const total = job.duration_ms ?? 1_000
  const add = (name: string, parent: string | null, offset_ms: number, duration_ms: number, attributes: Record<string, unknown>, isFailed = false, events: A.SpanEvent[] = []) =>
    spans.push({
      span_id: `s${spans.length}`,
      parent_span_id: parent,
      name,
      service: 'worker',
      started_at: new Date(began + offset_ms).toISOString(),
      offset_ms,
      duration_ms,
      failed: isFailed,
      attributes: Object.fromEntries(Object.entries({ ...(isFailed ? { 'exception.type': job.error_type } : {}), ...attributes }).map(([k, v]) => [k, String(v)])),
      events,
    })
  add('process_job', null, 0, total, { outcome: s.skip_reason ? 'skipped' : job.state, batch: job.batch_number }, failed)
  let t = Math.round(total * 0.18)
  add('source.fetch', 's0', 0, t, { source: p?.source.type ?? job.source?.type, records_out: s.records_fetched })
  for (const st of s.steps) {
    const retries = s.step_retries[st.name] ?? 0
    const events = Array.from({ length: retries }, (_, i) => ({
      name: 'retry',
      offset_ms: t,
      attributes: { attempt: String(i + 1), max_attempts: String(retries + 1), error_type: 'TimeoutError', step: st.name },
    }))
    const skipped = Object.values(st.skip_reasons).reduce((a, b) => a + b, 0)
    add(
      `transform ${st.name}`,
      's0',
      t,
      st.duration_ms,
      { mode: st.mode, ...(st.concurrency ? { concurrency: st.concurrency } : {}), records_in: st.records_in, records_out: st.records_out, ...(skipped ? { records_skipped: skipped } : {}) },
      false,
      events,
    )
    t += st.duration_ms
  }
  if (s.records_deduplicated > 0 || p?.enable_duplicate_records === false) {
    const ms = Math.max(4, Math.round(total * 0.03))
    add('dedup', 's0', t, ms, { records_deduplicated: s.records_deduplicated })
    t += ms
  }
  const sendMs = Math.max(20, total - t)
  const send = `s${spans.length}`
  // A failed job sent none of them, but tried to.
  const records = failed ? s.records_fetched - s.records_skipped - s.records_deduplicated : s.records_sent
  const target = p?.destination.type === 'kafka' ? 'KafkaDestination' : p?.destination.type === 'api' ? 'ApiDestination' : 'ConsoleDestination'
  add('destination.send', 's0', t, sendMs, { destination: target, records }, failed)
  add(`send ${target}`, send, t + 2, sendMs - 4, { records }, failed)
  spans[0].duration_ms = Math.max(total, t + sendMs)
  return { available: true, trace_id, traces: [{ trace_id, error_type: job.error_type }], spans, truncated: false }
}

// ---- Kibana (D14): a Discover link filtered by job or execution, over its time ------------------

/** The mock's `KIBANA_URL`; a deployment's is in `GET /config`. */
export const MOCK_KIBANA_URL = 'https://kibana.prod-eu.internal'
/** The data view deploy/observability/kibana creates over `reflowfy-logs-*`. */
const DATA_VIEW = 'reflowfy-logs'

export interface LogFilter {
  job_id?: string
  execution_id?: string
}

/** The filter as Kibana's search bar shows it. */
export const logQuery = (filter: LogFilter): string =>
  (['execution_id', 'job_id'] as const)
    .filter((field) => filter[field])
    .map((field) => `${field}:"${filter[field]}"`)
    .join(' and ')

/** `from`/`to`: when it ran (Discover would show the last 15 minutes otherwise), with room for
 * the lines around it; no `to`: until now. */
export function kibanaLogsUrl(base: string, filter: LogFilter, from: string, to: string | null): string {
  const query = logQuery(filter)
  const start = new Date(Date.parse(from) - 60_000).toISOString()
  const end = to ? `'${new Date(Date.parse(to) + 5 * 60_000).toISOString()}'` : 'now'
  const range = `(time:(from:'${start}',to:${end}))`
  const app = `(index:'${DATA_VIEW}',query:(language:kuery,query:'${query}'))`
  return `${base.replace(/\/+$/, '')}/app/discover#/?_g=${encodeURIComponent(range)}&_a=${encodeURIComponent(app)}`
}
