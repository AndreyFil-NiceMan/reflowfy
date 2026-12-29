// The state every screen reads, and what a person can do to it. Who fills it is store.ts (a
// deployment) or demo.ts (no API behind the page).
import { useSyncExternalStore } from 'react'
import { sameValues } from '../lib/sameValues'
import type { ApiConfig } from './client'
import type { Day, RecordSearch } from './live'
import type * as A from './schema'
import type { ArchivedDlqJob, DlqJob, Execution, ExecutionMode, LimitChange, Pipeline, RunOptions, Schedule, SystemHealth } from './types'

export interface State {
  executions: Execution[]
  pipelines: Pipeline[]
  schedules: Schedule[]
  dlq: DlqJob[]
  archive: ArchivedDlqJob[]
  /** How many more there are of each than were read. */
  dlq_unread: number
  archive_unread: number
  /** What the deployment has on: Postgres only, + ClickHouse history, + collector telemetry. */
  level: DataLevel
  /** Last history sync (ClickHouse), for "synced Ns ago". */
  synced_at: number
  /** 'probing' until GET /config answers (or does not): then the API, or the mock. */
  source: 'probing' | 'live' | 'mock'
  config: ApiConfig | null
  /** The last read that failed (`/config` while probing), shown until it succeeds. */
  poll_error: string | null
  /** The lists have been read once. Until then an empty one says nothing about the deployment. */
  loaded: boolean
  /** The executions are being pushed (GET /events); false: they are polled. */
  pushed: boolean
  /** The manager's last 24 hours (/stats/errors?since=); null in the mock and before the first answer. */
  day: Day | null
  /** The pipeline `day` is about (empty: every one); null: not read yet. */
  day_of: string | null
  /** Why the last read of `day` failed; it then keeps what it said before. */
  day_error: string | null
  /** What of the project did not load (`GET /pipelines` problems), one line each. */
  problems: string[]
  /** GET /system/health; null in the mock, before it answers, or from a manager without it. */
  health: SystemHealth | null
  /** GET /analytics/status; null in the mock and from a deployment with analytics off. */
  history: A.AnalyticsStatus | null
  /** Whether `/analytics/status` has been asked yet: until then nobody knows which store lists the runs. */
  history_asked: boolean
  /** It was asked and has never answered: whether there is history is not known. */
  history_unread: boolean
  /** ClickHouse did not answer: the runs are listed from Postgres until it does. */
  history_down: boolean
  version: number
}

export type DataLevel = 'live' | 'history' | 'telemetry'

let current: State = {
  executions: [],
  pipelines: [],
  schedules: [],
  dlq: [],
  archive: [],
  dlq_unread: 0,
  archive_unread: 0,
  level: 'live',
  synced_at: Date.now(),
  source: 'probing',
  config: null,
  poll_error: null,
  loaded: false,
  pushed: false,
  day: null,
  day_of: null,
  day_error: null,
  problems: [],
  health: null,
  history: null,
  history_asked: false,
  history_unread: false,
  history_down: false,
  version: 0,
}

/** The state as it is now. A component reads it with `useStore`. */
export const state = (): State => current

const listeners = new Set<() => void>()

/** `next`, with what says the same as before as the object it was: each read makes all of them anew,
 * and what is drawn from one is drawn again for another. */
function kept<T>(before: T[], next: T[], idOf: (x: T) => string): T[] {
  const known = new Map(before.map((x) => [idOf(x), x]))
  const rows = next.map((x) => {
    const old = known.get(idOf(x))
    return old !== undefined && sameValues(old, x) ? old : x
  })
  return rows.length === before.length && rows.every((x, i) => x === before[i]) ? before : rows
}

export function commit(next: Partial<State>) {
  next = { ...next }
  if (next.executions) next.executions = kept(current.executions, next.executions, (e) => e.execution_id)
  if (next.pipelines) next.pipelines = kept(current.pipelines, next.pipelines, (p) => p.name)
  if (next.schedules) next.schedules = kept(current.schedules, next.schedules, (s) => `${s.pipeline_name}/${s.schedule_name}`)
  current = { ...current, ...next, version: current.version + 1 }
  listeners.forEach((l) => l())
}

function subscribe(l: () => void) {
  listeners.add(l)
  return () => listeners.delete(l)
}

/** Reads each state once, so React finds the same value however often it asks. */
function reader<T>(select: (s: State) => T): () => T {
  let read: { from: State; value: T } | null = null
  return () => {
    if (read?.from !== current) read = { from: current, value: select(current) }
    return read.value
  }
}

/** What `select` takes from the state. The component is drawn again when a commit changes that, not
 * at every commit (an event a second while runs are open), so what shows the time needs `useNow`.
 * `select` may close over props: each render reads with its own. One that builds a new array or
 * object has a new value at every commit, and is drawn at each; it cannot loop (`reader`). */
export function useStore<T>(select: (s: State) => T): T {
  return useSyncExternalStore(subscribe, reader(select))
}

export class ActionError extends Error {
  /** What the API answered; 0 when it was not the API that refused. */
  readonly status: number
  constructor(message: string, status = 0) {
    super(message)
    this.status = status
  }
}

/** What a person can do from the console, whatever is behind the page: a deployment (store.ts) or
 * the demo (demo.ts). A refusal is an ActionError. */
export interface Actions {
  cancelExecution(id: string): Promise<{ jobs_cancelled: number }>
  pauseExecution(id: string): Promise<void>
  resumeExecution(id: string): Promise<void>
  changeLimits(id: string, change: LimitChange): Promise<void>
  /** `force`: also the failures the history does not hold yet, which it then never will. */
  retryFailed(id: string, errorType?: string | null, force?: boolean): Promise<{ requeued: number }>
  /** Run the records its jobs set aside again; `left`: those that still wait. */
  retryFailedRecords(id: string): Promise<{ requeued: number; left: number }>
  forceFail(id: string, message: string): Promise<void>
  /** The new run's id. */
  runPipeline(name: string, params: Record<string, unknown>, opts: RunOptions & { mode: ExecutionMode | null }): Promise<string>
  /** The Elasticsearch sources Archaeologist can search; null when this deployment does not have it
   * (turned off, or a manager from before it). Throws when they could not be read. */
  searchableSources(): Promise<A.SearchableSource[] | null>
  searchRecords(search: RecordSearch): Promise<A.FoundRecords>
  runFound(name: string, found: A.FoundRecords, params: Record<string, unknown>, opts: RunOptions & { mode: ExecutionMode | null }): Promise<string>
  /** How many schedules it changed. */
  pauseSchedules(pipeline: string, schedule: string | null, reason: string): Promise<number>
  resumeSchedules(pipeline: string, schedule: string | null): Promise<number>
  /** Pause each of these with one reason, or resume each (`reason` null). The answer is those that were
   * refused, with why: one does not stop the others. */
  changeSchedules(picked: Schedule[], reason: string | null): Promise<{ schedule: Schedule; why: string }[]>
  cancelDlq(jobId: string): Promise<void>
  /** The id of the run it started. */
  dispatchDlq(jobId: string): Promise<string>
  /** Queue a run; what the manager noticed about it (a parameter it will ignore). */
  scheduleDlq(pipeline: string, payload: Record<string, unknown>, at: string, options: RunOptions): Promise<string[]>
}
