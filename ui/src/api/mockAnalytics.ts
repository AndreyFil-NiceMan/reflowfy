// The demo's answers of the /analytics/* routes (ClickHouse history and telemetry), each named
// above its function: the demo data's counterpart of history.ts.
import { STREAM_TABLES, type DailyRow, type StepRow, type SyncStream } from './history'
import { NOW, hash, rng } from './mockData'
import type * as A from './schema'
import type { Job, Pipeline } from './types'
import { RANGE_HOURS, type RangeKey } from '../lib/range'

export { errorsExplorer } from './errorsOfRuns'

const DAY = 24 * 3_600_000

// ---- GET /analytics/pipelines/{name}/steps ------------------------------------------------------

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

/** GET /analytics/pipelines/{name}/skip-reasons: adds up to what `slowestSteps` says was skipped. */
export function skipReasons(p: Pipeline, range: RangeKey): A.SkipReason[] {
  return slowestSteps(p, range)
    .filter((s) => s.skipped > 0)
    .flatMap((s) => {
      const most = Math.ceil(s.skipped * 0.8)
      return [
        { step: s.step, reason: 'test tenant', count: most },
        { step: s.step, reason: 'invalid data.phone: string_pattern_mismatch', count: s.skipped - most },
      ]
    })
    .filter((s) => s.count > 0)
    .map((s, i) => ({ ...s, last_seen: new Date(NOW - (i + 1) * 260_000).toISOString() }))
    .sort((a, b) => b.count - a.count)
}

/** GET /analytics/pipelines/{name}/timeseries?metric=jobs|failures&interval=1d */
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
        failures: failed,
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
