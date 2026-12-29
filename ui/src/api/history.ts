// The console's reads of /analytics/* (run history in ClickHouse), each answer shaped as the
// row the screens already draw. The mock's stand-ins for the same routes are in mockAnalytics.ts.
import { call, serverNow } from './client'
import { fromAttempt } from './live'
import type * as A from './schema'
import type { Job } from './types'
import type { Bucket, Totals } from '../lib/timeline'
import { RANGE_HOURS, type RangeKey } from '../lib/range'
import { toErrorRow, type ErrorRow } from './errorRows'

const none = {}
const HOUR = 3_600_000
const DAY = 24 * HOUR

/** Where a range starts: `hours` back, never further than the history the API answers for. */
export function since(hours: number | null, maxDays: number, now = serverNow()): string {
  const most = maxDays * DAY - 60_000 // a minute inside, so `now` moving on is not past the limit
  return new Date(now - Math.min(hours === null ? most : hours * HOUR, most)).toISOString()
}

const fromRange = (range: RangeKey, maxDays: number, now = serverNow()) => ({ from: since(RANGE_HOURS[range], maxDays, now) })

/** What a read is of: from a time on, until another or now. */
export type Between = { from: string; to?: string }

async function errorsOf(pipeline: string, query: Between, parts: number | null = null): Promise<ErrorRow[]> {
  const answer = await call('GET /analytics/pipelines/{pipeline_name}/errors', { pipeline_name: pipeline }, { query: { ...query, parts } })
  return mostFailedJobs(answer.errors.map((e) => toErrorRow(pipeline, e)))
}

/** The types that failed most jobs first: the routes order by failures, retried attempts too. */
const mostFailedJobs = (rows: ErrorRow[]) => rows.sort((a, b) => b.failed_jobs - a.failed_jobs || (b.failures ?? 0) - (a.failures ?? 0))

/** The types of the jobs that are failed: one that only retried attempts met has none. */
export const ofFailedJobs = (rows: ErrorRow[]) => rows.filter((r) => r.failed_jobs > 0)

/** The error types of one pipeline's failed jobs: `GET /analytics/pipelines/{name}/errors`, most
 * failed jobs first. */
export const pipelineErrors = (pipeline: string, range: RangeKey, maxDays: number) => errorsOf(pipeline, fromRange(range, maxDays)).then(ofFailedJobs)

/** Error types across pipelines (`GET /analytics/errors`), or one pipeline's. */
export const errors = (range: RangeKey, maxDays: number, pipeline: string) =>
  errorsBetween(fromRange(range, maxDays), pipeline, range === '24h' ? 24 : RANGE_HOURS[range] / 24)

/** `parts`: how many counts each type's trend has (24 unless given). */
export async function errorsBetween(query: Between, pipeline = '', parts: number | null = null): Promise<ErrorRow[]> {
  if (pipeline) return errorsOf(pipeline, query, parts)
  const answer = await call('GET /analytics/errors', none, { query: { ...query, parts } })
  return mostFailedJobs(answer.errors.map((e) => ({ ...toErrorRow('', e), pipelines: e.pipelines })))
}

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

/** Why its steps skipped records and dropped whole jobs (`step` null), most frequent first:
 * `GET /analytics/pipelines/{name}/skip-reasons`. */
export async function skipReasons(pipeline: string, range: RangeKey, maxDays: number): Promise<A.SkipReason[]> {
  const { records, jobs } = await call('GET /analytics/pipelines/{pipeline_name}/skip-reasons', { pipeline_name: pipeline }, { query: fromRange(range, maxDays) })
  return [...records, ...jobs].sort((a, b) => b.count - a.count)
}

export interface DailyRow {
  at: string
  jobs: number
  failed: number
}

/** Jobs and failures per hour (24 h) or per day: two reads of
 * `GET /analytics/pipelines/{name}/timeseries`. An interval with no job is absent from the
 * answer and a zero here, so the bars keep their place in time. */
export async function daily(pipeline: string, range: RangeKey, maxDays: number, now = serverNow()): Promise<DailyRow[]> {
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

/** Every pipeline's finished jobs between two times, by the hour and by pipeline:
 * `GET /analytics/overview` and `GET /analytics/pipelines`. */
export async function jobsBetween(query: Between): Promise<JobsBetween> {
  const [all, each] = await Promise.all([call('GET /analytics/overview', none, { query }), call('GET /analytics/pipelines', none, { query })])
  const failed = all.jobs_by_outcome.failed ?? 0
  return {
    total: { done: all.jobs - failed, failed, records: all.records_out },
    hours: all.hourly.map((h) => {
      // A cancelled job did not run: the total leaves it out too.
      const { failed = 0, cancelled: _, ...others } = h.jobs
      const jobs = Object.values(others).reduce((a, b) => a + b, 0)
      return { at: Date.parse(h.hour), done: jobs, failed }
    }),
    pipelines: new Map(each.pipelines.map((p) => [p.pipeline, { done: p.jobs - p.failures, failed: p.failures, records: p.records_out }])),
  }
}

export interface JobsBetween {
  total: Totals
  hours: Bucket[]
  pipelines: Map<string, Totals>
}

/** Each pipeline's runs over the range, by its name; null: as far back as the history answers for.
 * `GET /analytics/pipelines`. */
export async function pipelines(range: RangeKey | null, maxDays: number): Promise<Map<string, A.PipelineHistory>> {
  const answer = await call('GET /analytics/pipelines', none, { query: range ? fromRange(range, maxDays) : { from: since(null, maxDays) } })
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
export const system = (hours: number, now = serverNow()): Promise<A.SystemUsage> =>
  call('GET /analytics/system', none, { query: { from: new Date(now - hours * HOUR).toISOString() } })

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
