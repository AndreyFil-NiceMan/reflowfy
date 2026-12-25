import type { ExecutionState, Pipeline, Schedule } from '../api/types'

/** The schedule that runs next; none when all are paused, or there is none. */
export function nextSchedule(p: Pipeline): Schedule | undefined {
  return p.schedules.filter((s) => !s.paused).sort((a, b) => Date.parse(a.next_run_at) - Date.parse(b.next_run_at))[0]
}

/** A pipeline's last run: its row, or what is left once Postgres has purged that. */
export interface LastRun {
  /** Null: only when it ran is known. */
  state: ExecutionState | null
  at: string
  failed_jobs: number
  /** Its row is still in Postgres. */
  kept: boolean
}

/** The runs known of one pipeline. */
export interface PipelineRuns {
  last?: LastRun
  /** Its open runs, the last one too. */
  open: number
}

export type Standing = 'all' | 'failed' | 'running' | 'paused' | 'never'

const OPEN = new Set<ExecutionState | null>(['pending', 'running', 'paused'])

/** Open runs older than the last one, which itself shows only its own state. */
export const olderOpen = ({ open, last }: PipelineRuns): number => open - (last && OPEN.has(last.state) ? 1 : 0)

/** Whether a pipeline belongs under a choice of the list's state filter. Failing: jobs of its last run
 * failed, also while that run goes on. Running: any run of it is open, not only the last. */
export function stands(p: Pipeline, runs: PipelineRuns | undefined, as: Standing): boolean {
  if (as === 'all') return true
  if (as === 'never') return !runs?.last
  if (as === 'paused') return p.schedules.some((s) => s.paused)
  if (as === 'running') return runs !== undefined && (runs.open > 0 || OPEN.has(runs.last?.state ?? null))
  return runs?.last !== undefined && (runs.last.state === 'failed' || runs.last.failed_jobs > 0)
}
