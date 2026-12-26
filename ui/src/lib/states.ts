// Which states of a run mean what.
import type { ExecutionState } from '../api/types'

export const OPEN_RUN: readonly ExecutionState[] = ['pending', 'running', 'paused']
const ENDED_RUN: readonly ExecutionState[] = ['completed', 'failed', 'cancelled']

/** Not ended: it can still change. */
export const isOpen = (state: ExecutionState) => OPEN_RUN.includes(state)
export const isOver = (state: ExecutionState) => ENDED_RUN.includes(state)
