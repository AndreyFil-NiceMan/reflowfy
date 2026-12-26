// The filters and the order of the Executions list, as each store of runs is asked about them.
import { since } from './history'
import type { Query } from './client'
import type { ExecutionState } from './types'

export type RunSort = 'created_at' | 'pipeline' | 'jobs' | 'records_out' | 'duration'
/** Runs by their jobs: with failed ones, or completed without any. */
export type JobFilter = 'failed' | 'none'

/** Of several values of one filter, one is enough; an empty one lets every run pass. */
export interface ExecutionFilters {
  states: ExecutionState[]
  pipelines: string[]
  triggers: string[]
  jobs: JobFilter[]
  /** How the execution ID begins, or the part of it that is shown. */
  id: string
  /** Hours back from now, or null for any time. */
  hours: number | null
  sort: RunSort
  order: 'desc' | 'asc'
  /** The last execution id of the page before (the manager's `before=` cursor). */
  before: string | null
}

export const EVERY_RUN: ExecutionFilters = { states: [], pipelines: [], triggers: [], jobs: [], id: '', hours: null, sort: 'created_at', order: 'desc', before: null }

const listed = (values: string[]) => (values.length ? values.join(',') : null)
const filters = (f: ExecutionFilters): Query => ({ state: listed(f.states), pipeline: f.pipelines, triggered_by: listed(f.triggers), jobs: listed(f.jobs), id: f.id || null })
const page = (f: ExecutionFilters, limit: number): Query => ({ sort: f.sort, order: f.order, limit })
const created = (f: ExecutionFilters, now: number) => (f.hours === null ? null : new Date(now - f.hours * 3600_000).toISOString())

/** The filters as `GET /executions` query parameters; `since` is taken at the call. */
export function executionQuery(f: ExecutionFilters, limit: number, now: number): Query {
  return { ...countsQuery(f, now), ...page(f, limit), before: f.before }
}

/** The filters alone, which is what `GET /executions/counts` reads. */
export function countsQuery(f: ExecutionFilters, now: number): Query {
  return { ...filters(f), since: created(f, now) }
}

/** The same filters as `GET /analytics/executions` reads them: a range is `from` (never
 * further back than the history answers for, which is also what "any time" means), and
 * `before` is the opaque `next_cursor` of the page before. */
export function historyExecutionQuery(f: ExecutionFilters, limit: number, maxDays: number, now: number): Query {
  return { ...historyCountsQuery(f, maxDays, now), ...page(f, limit), cursor: f.before }
}

export function historyCountsQuery(f: ExecutionFilters, maxDays: number, now: number): Query {
  return { ...filters(f), from: since(f.hours, maxDays, now) }
}
