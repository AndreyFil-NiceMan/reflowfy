// The error types of the runs in hand, for the demo, which has no server to group them.
import { errorsOf, type ErrorRow } from './errorRows'
import type { Execution } from './types'
import { hash, rng } from '../lib/random'
import { RANGE_HOURS, type RangeKey } from '../lib/range'

const OPENED = Date.now()

/** What `GET /analytics/pipelines/{name}/errors` answers in the demo, across pipelines. */
export function errorsExplorer(executions: Execution[], range: RangeKey): ErrorRow[] {
  const days = RANGE_HOURS[range] / 24
  const scale = range === '24h' ? 1 : range === '7d' ? 4.6 : 17
  return errorsOf(executions, () => (count) => ({ count, series: [] }))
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
