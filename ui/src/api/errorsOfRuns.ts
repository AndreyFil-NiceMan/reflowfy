// The error types of the runs in hand, for a page whose server does not group them.
import type { ErrorRow } from './errorRows'
import { errorsFor } from './store'
import type { Execution } from './types'
import { neverRetried } from '../lib/errorTypes'
import { hash, rng } from '../lib/random'
import { RANGE_HOURS, type RangeKey } from '../lib/range'

const OPENED = Date.now()

/** What `GET /analytics/pipelines/{name}/errors` answers in the demo, across pipelines. Also what the
 * Errors page shows of a manager from before `/stats/errors`. */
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
          retried: !neverRetried(g.error_type),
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
        first_seen: new Date(OPENED - firstSeenOffset * 3_600_000 - r() * 3_600_000).toISOString(),
        series,
      }
    })
    .sort((a, b) => b.failed_jobs - a.failed_jobs)
}
