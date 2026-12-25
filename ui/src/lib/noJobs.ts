import type { Execution } from '../api/types'
import { plural } from './format'

/** Why a run counts 0 jobs: `planning`, they are still being created; `none`, the plan is whole
 * and holds none (the source had nothing); `unplanned`, the run ended before its plan was whole.
 * null: it has jobs. */
export type NoJobs = 'planning' | 'none' | 'unplanned'

export function noJobs(e: Pick<Execution, 'state' | 'total_jobs' | 'plan_complete'>): NoJobs | null {
  if (e.total_jobs > 0) return null
  if (e.plan_complete) return 'none'
  return e.state === 'failed' || e.state === 'cancelled' ? 'unplanned' : 'planning'
}

export const NO_JOBS_LABEL: Record<NoJobs, string> = {
  planning: 'Planning jobs…',
  none: 'No jobs',
  unplanned: 'Planning did not finish',
}

/** "1,200 jobs", or why there are none. */
export function jobCount(e: Pick<Execution, 'state' | 'total_jobs' | 'plan_complete'>): string {
  const why = noJobs(e)
  return why ? NO_JOBS_LABEL[why] : plural(e.total_jobs, 'job')
}
