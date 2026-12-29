// The last run of every pipeline, from everything that may know of one. No store has them all: the
// list in hand is the newest 200, Postgres purges a finished run after a day, and the history
// starts when it was turned on.
import { useEffect, useMemo, useState } from 'react'
import type { PipelineRuns } from '../lib/pipelines'
import { isOpen } from '../lib/states'
import { startedAt } from '../lib/timeline'
import * as historyRead from './history'
import * as live from './live'
import { newestFirst, useMaxRangeDays, useStore } from './store'
import type { PipelineHistory } from './schema'
import type { Execution, ExecutionState, Schedule } from './types'
import { useHistory } from './useHistory'

/** How often the reads are asked again: as often as the pipelines themselves. */
const AGAIN = 15_000
const nobody = new Set<string>()

export interface LastRuns {
  of: Map<string, PipelineRuns>
  /** Every store has answered. Until then a pipeline without a run here may well have one. */
  known: boolean
  /** Why they are not known, once a read has failed. */
  error: string | null
  /** What a pipeline without one is said to be: the history cannot speak of the time before it. */
  none: string
}

export function useLastRuns(): LastRuns {
  const executions = useStore((s) => s.executions)
  const schedules = useStore((s) => s.schedules)
  const liveMode = useStore((s) => s.source === 'live')
  const asked = useStore((s) => s.history_asked)
  const history = useStore((s) => s.level !== 'live')
  const maxDays = useMaxRangeDays()
  const [read, setRead] = useState<{ rows: Execution[] | null; error: string | null }>({ rows: null, error: null })
  useEffect(() => {
    if (!liveMode) return
    let alive = true
    const ask = () =>
      void live.read.lastRuns().then(
        (rows) => alive && setRead({ rows: rows.map((r) => live.toExecution(r, undefined, nobody, nobody)), error: null }),
        (err: unknown) => alive && setRead((was) => ({ ...was, error: err instanceof Error ? err.message : 'The API did not answer.' })),
      )
    ask()
    const t = window.setInterval(() => !document.hidden && ask(), AGAIN)
    return () => {
      alive = false
      window.clearInterval(t)
    }
  }, [liveMode])
  const past = useHistory(`last runs ${maxDays}`, () => historyRead.pipelines(null, maxDays), () => null, liveMode && history, (data) => (data ? 60_000 : AGAIN))
  const of = useMemo(() => lastRuns([...executions, ...(read.rows ?? [])], past.data, schedules), [executions, read.rows, past.data, schedules])
  return {
    of,
    known: !liveMode || (read.rows !== null && asked && (!history || past.data !== null)),
    error: read.error ?? past.error,
    none: history ? `No run in ${maxDays === 1 ? 'a day' : `${maxDays} days`}` : 'Never run',
  }
}

/** `rows`: the runs Postgres holds, of one that is there twice the newer reading first. */
function lastRuns(rows: Execution[], history: Map<string, PipelineHistory> | null, schedules: Schedule[]): Map<string, PipelineRuns> {
  const of = new Map<string, PipelineRuns>()
  const ended = new Map<string, number>()
  const seen = new Set<string>()
  for (const e of [...rows].sort(newestFirst)) {
    if (seen.has(e.execution_id)) continue
    seen.add(e.execution_id)
    const known = of.get(e.pipeline_name) ?? { last: { state: e.state, at: startedAt(e), failed_jobs: e.jobs.failed, kept: true }, open: 0 }
    of.set(e.pipeline_name, { ...known, open: known.open + (isOpen(e.state) ? 1 : 0) })
    if (e.completed_at) ended.set(e.pipeline_name, Math.max(ended.get(e.pipeline_name) ?? 0, Date.parse(e.completed_at)))
  }
  // Postgres keeps a failed run longer than the others, so what it holds may not be the last. The
  // history has a newer one when it ended after all of these.
  for (const h of history?.values() ?? []) {
    const at = live.iso(h.last_run_at)
    const last = of.get(h.pipeline)?.last
    if (!at || (last?.state && isOpen(last.state)) || Date.parse(at) <= (ended.get(h.pipeline) ?? 0)) continue
    of.set(h.pipeline, { open: of.get(h.pipeline)?.open ?? 0, last: { state: h.last_state as ExecutionState | null, at, ended: true, failed_jobs: 0, kept: false } })
  }
  // A schedule remembers when it last started a run, for good.
  for (const s of schedules) {
    const last = of.get(s.pipeline_name)?.last
    if (!s.last_run_at || !s.last_execution_id || seen.has(s.last_execution_id) || (last && Date.parse(last.at) >= Date.parse(s.last_run_at))) continue
    of.set(s.pipeline_name, { open: of.get(s.pipeline_name)?.open ?? 0, last: { state: s.last_state, at: s.last_run_at, failed_jobs: 0, kept: false } })
  }
  return of
}
