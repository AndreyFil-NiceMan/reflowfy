// An error type as the Errors page, the Overview and a pipeline's panel list it, from what the
// manager (Postgres) or the history (ClickHouse) answers.
import { neverRetried } from '../lib/errorTypes'
import * as live from './live'
import type * as A from './schema'
import { errorsFor } from './store'
import type { Execution } from './types'

export interface ErrorRow {
  error_type: string
  message: string
  /** Every attempt that failed with it. Only the history counts them; null: not known. */
  failures: number | null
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

/** The live level's answer: `/stats/errors?since=` (a range of the last 24 hours, failed jobs in
 * Postgres). Postgres keeps each job's latest attempt only, so the failures are not known; the
 * series is there when the range was asked for in `parts`. */
export function errorsFromManager(groups: A.ErrorGroup[]): ErrorRow[] {
  return groups.map((g) => {
    const [group] = live.toErrorGroups([g])
    const execution = g.sample_execution_id
    return {
      error_type: group.error_type,
      message: group.message,
      failures: null,
      failed_jobs: group.count,
      pipelines: g.pipelines,
      affected_runs: g.executions,
      first_seen: group.first_seen,
      last_seen: group.last_seen,
      sample: execution && group.sample_job_id ? { execution_id: execution, job_id: group.sample_job_id } : null,
      series: g.over_time ?? [],
      retried: !neverRetried(group.error_type),
    }
  })
}

/** The history's answer. */
export function toErrorRow(pipeline: string, e: A.ErrorTypeHistory): ErrorRow {
  return {
    error_type: e.error_type,
    message: e.sample_message ?? '',
    failures: e.failures,
    failed_jobs: e.failed_jobs,
    pipelines: [pipeline],
    affected_runs: e.runs,
    first_seen: e.first_seen,
    last_seen: e.last_seen,
    sample: e.sample_job_id && e.sample_execution_id ? { execution_id: e.sample_execution_id, job_id: e.sample_job_id } : null,
    series: e.over_time,
    retried: !neverRetried(e.error_type),
  }
}

/** The error types of these runs, as the demo groups them. `counted`: how many of a run's failures
 * of one type count, and their series; null for a run that has none to count. */
export function errorsOf(runs: Execution[], counted: (e: Execution) => ((failures: number) => { count: number; series: number[] }) | null): ErrorRow[] {
  const rows = new Map<string, ErrorRow>()
  for (const e of runs) {
    const share = counted(e)
    if (!share) continue
    for (const g of errorsFor(e)) {
      const { count, series } = share(g.count)
      const row = rows.get(g.error_type)
      if (!row) {
        rows.set(g.error_type, {
          error_type: g.error_type,
          message: g.message,
          failures: null,
          failed_jobs: count,
          pipelines: [e.pipeline_name],
          affected_runs: 1,
          first_seen: g.first_seen,
          last_seen: g.last_seen,
          sample: { execution_id: e.execution_id, job_id: g.sample_job_id },
          series,
          retried: !neverRetried(g.error_type),
        })
        continue
      }
      row.failed_jobs += count
      row.series = series.map((n, i) => n + row.series[i])
      row.affected_runs += 1
      if (!row.pipelines.includes(e.pipeline_name)) row.pipelines.push(e.pipeline_name)
      if (g.first_seen < row.first_seen) row.first_seen = g.first_seen
      if (g.last_seen > row.last_seen) row.last_seen = g.last_seen
    }
  }
  return [...rows.values()]
}
