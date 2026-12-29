import type { Execution, ExecutionState, Pipeline, Schedule } from '../api/types'
import { isOpen } from './states'

/** A schedule the manager did not find in the project at its last start keeps its row, with the
 * time it would have run next. It never fires, paused or not. */
export const scheduleStanding = (s: Schedule): 'active' | 'paused' | 'undeclared' => (!s.enabled ? 'undeclared' : s.paused ? 'paused' : 'active')

/** The schedules a pipeline has in the code. */
export const schedulesOf = (pipeline: string, all: Schedule[]) => all.filter((s) => s.pipeline_name === pipeline && scheduleStanding(s) !== 'undeclared')

/** How a schedule's last run stands: the list of runs hears of a change before the schedules are read again. */
export const lastRunState = (s: Schedule, runs: Execution[]) => runs.find((e) => e.execution_id === s.last_execution_id)?.state ?? s.last_state

/** The schedule that runs next; none when all are paused, or there is none. */
export function nextSchedule(p: Pipeline): Schedule | undefined {
  return p.schedules.filter((s) => !s.paused).sort((a, b) => Date.parse(a.next_run_at) - Date.parse(b.next_run_at))[0]
}

/** A pipeline's last run: its row, or what is left once Postgres has purged that. */
export interface LastRun {
  /** Null: only when it ran is known. */
  state: ExecutionState | null
  at: string
  /** `at` is when it ended, not when it began: the history says no more. */
  ended?: boolean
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

/** A last run whose state is not known counts as ended. */
const lastOpen = (last?: LastRun): boolean => last !== undefined && last.state !== null && isOpen(last.state)

/** Open runs older than the last one, which itself shows only its own state. */
export const olderOpen = ({ open, last }: PipelineRuns): number => open - (lastOpen(last) ? 1 : 0)

/** Whether a pipeline belongs under a choice of the list's state filter. Failing: jobs of its last run
 * failed, also while that run goes on. Running: any run of it is open, not only the last. */
export function stands(p: Pipeline, runs: PipelineRuns | undefined, as: Standing): boolean {
  if (as === 'all') return true
  if (as === 'never') return !runs?.last
  if (as === 'paused') return p.schedules.some((s) => s.paused)
  if (as === 'running') return runs !== undefined && (runs.open > 0 || lastOpen(runs.last))
  return runs?.last !== undefined && (runs.last.state === 'failed' || runs.last.failed_jobs > 0)
}

/** The end-of-run hook that the manager calls for a run that ended so. */
export const endHook = (state: ExecutionState) => `on_execution_${state === 'completed' ? 'complete' : state}`

/** Why a pipeline without a run route cannot be started from here. */
export const noRoute = (name: string) =>
  `The API cannot run ${name}: one of its parameters has a name that the run route uses itself. Rename that parameter in the code.`
