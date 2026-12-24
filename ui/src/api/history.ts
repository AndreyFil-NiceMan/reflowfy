// The console's reads of /analytics/* (run history in ClickHouse), each answer shaped as the
// row the screens already draw. The mock's stand-ins for the same routes are in analytics.ts.
import { call } from './client'
import { fromAttempt } from './live'
import type * as A from './schema'
import type { Job } from './types'
import type { Bucket, Totals } from '../lib/timeline'
import type { DailyRow, ErrorRow, RangeKey, StepRow } from './analytics'
import { NEVER_RETRIED, RANGE_HOURS } from './analytics'

const none = {}
const HOUR = 3_600_000
const DAY = 24 * HOUR

/** Where a range starts: `hours` back, never further than the history the API answers for. */
export function since(hours: number | null, maxDays: number, now = Date.now()): string {
  const most = maxDays * DAY - 60_000 // a minute inside, so `now` moving on is not past the limit
  return new Date(now - Math.min(hours === null ? most : hours * HOUR, most)).toISOString()
}

const fromRange = (range: RangeKey, maxDays: number, now = Date.now()) => ({ from: since(RANGE_HOURS[range], maxDays, now) })

function toErrorRow(pipeline: string, e: A.ErrorTypeHistory): ErrorRow {
  return {
    error_type: e.error_type,
    message: e.sample_message ?? '',
    failures: e.failures,
    failed_jobs: e.failed_jobs,
    pipelines: [pipeline],
    affected_runs: e.runs,
    first_seen: e.first_seen,
    last_seen: e.last_seen,
    sample: e.sample_job_id ? { execution_id: e.sample_execution_id, job_id: e.sample_job_id } : null,
    series: [],
    retried: !NEVER_RETRIED.has(e.error_type),
  }
}

/** What a read is of: from a time on, until another or now. */
export type Between = { from: string; to?: string }

async function errorsOf(pipeline: string, query: Between): Promise<ErrorRow[]> {
  const answer = await call('GET /analytics/pipelines/{pipeline_name}/errors', { pipeline_name: pipeline }, { query })
  return answer.errors.map((e) => toErrorRow(pipeline, e))
}

/** One pipeline's error types: `GET /analytics/pipelines/{name}/errors`, most failures first. */
export const pipelineErrors = (pipeline: string, range: RangeKey, maxDays: number) => errorsOf(pipeline, fromRange(range, maxDays))

/** Error types across pipelines: the pipelines that ran in the range (`GET /analytics/pipelines`),
 * each one's errors, the same type in several pipelines as one row. */
export const errors = (range: RangeKey, maxDays: number, pipeline: string) => errorsBetween(fromRange(range, maxDays), pipeline)

export async function errorsBetween(query: Between, pipeline = ''): Promise<ErrorRow[]> {
  const names = pipeline
    ? [pipeline]
    : (await call('GET /analytics/pipelines', none, { query })).pipelines
        .filter((p) => p.jobs > 0)
        .map((p) => p.pipeline)
  const byType = new Map<string, ErrorRow>()
  for (const rows of await inGroups(names, 6, (name) => errorsOf(name, query))) {
    for (const row of rows) {
      const seen = byType.get(row.error_type)
      if (!seen) {
        byType.set(row.error_type, row)
        continue
      }
      const newer = row.last_seen > seen.last_seen
      byType.set(row.error_type, {
        ...seen,
        failures: seen.failures + row.failures,
        failed_jobs: seen.failed_jobs + row.failed_jobs,
        affected_runs: seen.affected_runs + row.affected_runs,
        pipelines: [...seen.pipelines, ...row.pipelines],
        first_seen: row.first_seen < seen.first_seen ? row.first_seen : seen.first_seen,
        last_seen: newer ? row.last_seen : seen.last_seen,
        message: newer ? row.message : seen.message,
        sample: newer ? row.sample : seen.sample,
      })
    }
  }
  return [...byType.values()].sort((a, b) => b.failed_jobs - a.failed_jobs || b.failures - a.failures)
}

/** `load` for every item, `size` requests at a time, answers in the items' order. */
async function inGroups<T, R>(items: T[], size: number, load: (item: T) => Promise<R>): Promise<R[]> {
  const out: R[] = []
  for (let i = 0; i < items.length; i += size) out.push(...(await Promise.all(items.slice(i, i + size).map(load))))
  return out
}

/** `GET /analytics/pipelines/{name}/steps`, slowest (p95) first. */
export async function steps(pipeline: string, range: RangeKey, maxDays: number): Promise<StepRow[]> {
  const answer = await call('GET /analytics/pipelines/{pipeline_name}/steps', { pipeline_name: pipeline }, { query: fromRange(range, maxDays) })
  return answer.steps.map((s) => ({
    step: s.step,
    mode: s.mode,
    runs: s.runs,
    p50_ms: s.p50_ms,
    p95_ms: s.p95_ms,
    p99_ms: s.p99_ms,
    records_in: s.records_in,
    records_out: s.records_out,
    skipped: s.records_skipped,
  }))
}

/** Jobs and failures per hour (24 h) or per day: two reads of
 * `GET /analytics/pipelines/{name}/timeseries`. An interval with no job is absent from the
 * answer and a zero here, so the bars keep their place in time. */
export async function daily(pipeline: string, range: RangeKey, maxDays: number, now = Date.now()): Promise<DailyRow[]> {
  const interval = range === '24h' ? '1h' : '1d'
  const step = range === '24h' ? HOUR : DAY
  const query = { ...fromRange(range, maxDays, now), interval }
  const read = (metric: string) =>
    call('GET /analytics/pipelines/{pipeline_name}/timeseries', { pipeline_name: pipeline }, { query: { ...query, metric } })
  const [jobs, failures] = await Promise.all([read('jobs'), read('failures')])
  const at = (points: A.Point[]) => new Map(points.map((p) => [Date.parse(p.at), p.value ?? 0]))
  return everyInterval(query.from, now, step, at(jobs.points), at(failures.points))
}

/** One row per interval from `from` to `now`, a zero where nothing finished. */
function everyInterval(from: string, now: number, step: number, jobs: Map<number, number>, failed: Map<number, number>): DailyRow[] {
  const rows: DailyRow[] = []
  for (let t = Math.floor(Date.parse(from) / step) * step; t <= now; t += step)
    rows.push({ at: new Date(t).toISOString(), jobs: jobs.get(t) ?? 0, failed: failed.get(t) ?? 0 })
  return rows
}

/** A job that was cancelled never ran: the totals leave it out, so its hour does too. */
const finished = (byOutcome: Record<string, number>) => Object.entries(byOutcome).reduce((a, [outcome, n]) => a + (outcome === 'cancelled' ? 0 : n), 0)

/** Every pipeline's finished jobs between two times, by the hour and by pipeline:
 * `GET /analytics/overview` and `GET /analytics/pipelines`. */
export async function jobsBetween(query: Between): Promise<JobsBetween> {
  const [all, each] = await Promise.all([call('GET /analytics/overview', none, { query }), call('GET /analytics/pipelines', none, { query })])
  const failed = all.jobs_by_outcome.failed ?? 0
  const failures = new Map(all.top_failing.map((p) => [p.pipeline, p.failures]))
  return {
    total: { done: all.jobs - failed, failed, records: all.records_out },
    hours: all.hourly.map((h) => {
      const jobs = finished(h.jobs)
      return { at: Date.parse(h.hour), done: jobs - (h.jobs.failed ?? 0), failed: h.jobs.failed ?? 0 }
    }),
    pipelines: new Map(
      each.pipelines.flatMap((p) => {
        const lost = failures.get(p.pipeline) ?? (failures.size < MOST_FAILING ? 0 : null)
        return lost === null ? [] : [[p.pipeline, { done: p.jobs - lost, failed: lost, records: p.records_out }]]
      }),
    ),
  }
}

export interface JobsBetween {
  total: Totals
  hours: Bucket[]
  /** Without a pipeline whose failures the answer does not tell. */
  pipelines: Map<string, Totals>
}

/** `/analytics/overview` names at most this many failing pipelines. */
const MOST_FAILING = 10

/** Each pipeline's runs over the range, by its name: `GET /analytics/pipelines`. */
export async function pipelines(range: RangeKey, maxDays: number): Promise<Map<string, A.PipelineHistory>> {
  const answer = await call('GET /analytics/pipelines', none, { query: fromRange(range, maxDays) })
  return new Map(answer.pipelines.map((p) => [p.pipeline, p]))
}

/** Every finished attempt of a job, newest first: `GET /analytics/jobs/{id}`. */
export async function jobAttempts(jobId: string, executionId: string): Promise<Job[]> {
  const answer = await call('GET /analytics/jobs/{job_id}', { job_id: jobId }, { query: { execution_id: executionId } })
  return answer.attempts.map(fromAttempt)
}

/** What a job did, span by span; `traceId`: one of its earlier runs, else the newest. */
export const jobTrace = (jobId: string, traceId: string | null): Promise<A.JobTrace> =>
  call('GET /analytics/jobs/{job_id}/trace', { job_id: jobId }, { query: { trace_id: traceId } })

/** CPU, memory and dropped log lines of every process, over the last `hours`. */
export const system = (hours: number, now = Date.now()): Promise<A.SystemUsage> =>
  call('GET /analytics/system', none, { query: { from: new Date(now - hours * HOUR).toISOString() } })
