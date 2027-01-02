// The filters and the order of the Executions list, as each store of runs is asked about them.
import { since } from './history'
import type { Query } from './client'
import { lengthOf } from '../lib/timeline'
import type { Execution, ExecutionState } from './types'

export type RunSort = 'created_at' | 'pipeline' | 'jobs' | 'records_out' | 'duration'
/** Runs by their jobs: with failed ones, completed without any (`none`), or all but those (`some`). */
export type JobFilter = 'failed' | 'none' | 'some'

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
  /** Created from the first of these times until just before the second, instead of `hours`. */
  between?: [from: number, until: number] | null
  sort: RunSort
  order: 'desc' | 'asc'
  /** The `next_cursor` of the page before. */
  before: string | null
}

export const EVERY_RUN: ExecutionFilters = { states: [], pipelines: [], triggers: [], jobs: [], id: '', hours: null, sort: 'created_at', order: 'desc', before: null }

/** The orders by what an open run changes. */
export const MOVING: RunSort[] = ['jobs', 'records_out', 'duration']

/** The manager's order of two runs; those with the same value go by id, in the same direction. */
export function inOrderOf(f: ExecutionFilters, now: number): (a: Execution, b: Execution) => number {
  const value = (e: Execution) => ({ created_at: Date.parse(e.created_at), pipeline: e.pipeline_name, jobs: e.total_jobs, records_out: e.records_out, duration: lengthOf(e, now) })[f.sort]
  const compare = (a: string | number, b: string | number) => (a < b ? -1 : a > b ? 1 : 0)
  const way = f.order === 'desc' ? -1 : 1
  return (a, b) => way * (compare(value(a), value(b)) || compare(a.execution_id, b.execution_id))
}

const listed = (values: string[]) => (values.length ? values.join(',') : null)
const filters = (f: ExecutionFilters): Query => ({ state: listed(f.states), pipeline: f.pipelines, triggered_by: listed(f.triggers), jobs: listed(f.jobs), id: f.id || null })
const page = (f: ExecutionFilters, limit: number): Query => ({ sort: f.sort, order: f.order, limit, cursor: f.before })
const iso = (t: number) => new Date(t).toISOString()
const created = (f: ExecutionFilters, now: number): Query => {
  if (f.between) return { since: iso(f.between[0]), until: iso(f.between[1]) }
  return { since: f.hours === null ? null : iso(now - f.hours * 3600_000) }
}

/** The filters as `GET /executions/page` query parameters; `since` is taken at the call. */
export function executionQuery(f: ExecutionFilters, limit: number, now: number): Query {
  return { ...countsQuery(f, now), ...page(f, limit) }
}

/** The filters alone, which is what `GET /executions/counts` reads. */
export function countsQuery(f: ExecutionFilters, now: number): Query {
  return { ...filters(f), ...created(f, now) }
}

/** The same filters as `GET /analytics/executions` reads them: a range is `from` (never
 * further back than the history answers for, which is also what "any time" means). */
export function historyExecutionQuery(f: ExecutionFilters, limit: number, maxDays: number, now: number): Query {
  return { ...historyCountsQuery(f, maxDays, now), ...page(f, limit) }
}

export function historyCountsQuery(f: ExecutionFilters, maxDays: number, now: number): Query {
  return { ...filters(f), ...(f.between ? { from: iso(f.between[0]), to: iso(f.between[1]) } : { from: since(f.hours, maxDays, now) }) }
}
