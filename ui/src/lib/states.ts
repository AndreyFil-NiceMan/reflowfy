// Which states of a run, and of a job, mean what.
import type { ExecutionState, JobState } from '../api/types'

export const OPEN_RUN: readonly ExecutionState[] = ['pending', 'running', 'paused']
const ENDED_RUN: readonly ExecutionState[] = ['completed', 'failed', 'cancelled']

/** Not ended: it can still change. */
export const isOpen = (state: ExecutionState) => OPEN_RUN.includes(state)
export const isOver = (state: ExecutionState) => ENDED_RUN.includes(state)

const ENDED_JOB: readonly JobState[] = ['completed', 'failed', 'deduplicated', 'cancelled']

export const isJobOver = (state: JobState) => ENDED_JOB.includes(state)
