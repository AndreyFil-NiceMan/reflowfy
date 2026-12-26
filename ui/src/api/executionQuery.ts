// The filters of the Executions list, as each store of runs is asked about them.
import { OPEN_RUN } from '../lib/states'
import { since } from './history'
import type { ExecutionState } from './types'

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

/** The filters as `GET /executions` query parameters; `since` is taken at the call. */
export function executionQuery(f: ExecutionFilters, limit: number, now: number): Record<string, string | number | null> {
  return {
    state: f.state === 'all' ? null : f.state === 'active' ? OPEN_RUN.join(',') : f.state,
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
    state: f.state === 'all' ? null : f.state === 'active' ? OPEN_RUN.join(',') : f.state,
    pipeline: f.pipeline || null,
    triggered_by: f.trigger || null,
    from: since(f.hours, maxDays, now),
    cursor: f.before,
    limit,
  }
}
