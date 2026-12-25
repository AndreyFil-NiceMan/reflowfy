import type { Execution, Pipeline, Schedule } from '../api/types'

/** The schedule that runs next; none when all are paused, or there is none. */
export function nextSchedule(p: Pipeline): Schedule | undefined {
  return p.schedules.filter((s) => !s.paused).sort((a, b) => Date.parse(a.next_run_at) - Date.parse(b.next_run_at))[0]
}

export type Standing = 'all' | 'failed' | 'running' | 'paused' | 'never'

const OPEN = new Set(['pending', 'running', 'paused'])

/** Whether a pipeline belongs under a choice of the list's state filter. Failing: jobs of its last run
 * failed, also while that run goes on. */
export function stands(p: Pipeline, last: Execution | undefined, as: Standing): boolean {
  if (as === 'all') return true
  if (as === 'never') return last === undefined
  if (as === 'paused') return p.schedules.some((s) => s.paused)
  return last !== undefined && (as === 'failed' ? last.state === 'failed' || last.jobs.failed > 0 : OPEN.has(last.state))
}
