// The filters and the order of a run's jobs, as the manager is asked about them.
import type { Query } from './client'
import type { JobState } from './types'

/** By creation, by the records read from the source, or by the time the last try took. */
export type JobSort = 'created_at' | 'records' | 'duration'

/** Of several values of one filter, one is enough; an empty one lets every job pass. */
export interface JobFilters {
  states: JobState[]
  /** Error types; '' is the failed jobs stored without one. */
  errors: string[]
  /** How the job ID begins, or its batch number. */
  job: string
  sort: JobSort
  order: 'desc' | 'asc'
}

export const EVERY_JOB: JobFilters = { states: [], errors: [], job: '', sort: 'created_at', order: 'asc' }

/** A run counts its jobs by state itself: any other filter needs the manager's counts. */
export const byStateOnly = (f: JobFilters) => f.errors.length === 0 && f.job === ''

/** The filters alone, which is what `GET …/jobs/counts` reads. */
export function jobCountsQuery(f: JobFilters): Query {
  return { state: f.states.length > 0 ? f.states.join(',') : null, error_type: f.errors, job: f.job || null }
}

/** Oldest first is the manager's own order. */
export function jobsQuery(f: JobFilters, offset: number, limit: number): Query {
  const plain = f.sort === 'created_at' && f.order === 'asc'
  return { ...jobCountsQuery(f), sort: plain ? null : f.sort, order: plain ? null : f.order, offset, limit, compact: 'true' }
}
