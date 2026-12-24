// The Overview's reads: every run of a time window, the error types in it, and, where the
// deployment keeps history, its jobs counted by ClickHouse. The store holds the newest runs and
// keeps them current; what a window needs beyond those is read here, page by page.
import { useEffect, useMemo, useState } from 'react'
import type { Bucket, Totals, Window } from '../lib/timeline'
import { DAY, HOUR, MIN, floorTo, jobsIn, startOf } from '../lib/timeline'
import { errorsFromManager, NEVER_RETRIED, type ErrorRow } from './analytics'
import { call } from './client'
import * as historyRead from './history'
import * as live from './live'
import { errorsFor, useMaxRangeDays, useStore } from './store'
import type { Execution } from './types'
import { useHistory } from './useHistory'

/** The rows of a page, and the most pages one window reads: a wider one shows its newest runs. */
const PAGE = 200
const MOST_PAGES = 10
/** The routes filter on when a run was created, so one that began before the window and ran into
 * it is asked for at least this much earlier. Open runs are in the store whatever their age. */
const BEFORE = 6 * HOUR
/** From this long on, the history counts a window's jobs (by the hour) and those before it. */
const LONG = DAY

const nobody = new Set<string>()
const iso = (t: number) => new Date(t).toISOString()

/** How far back a window may reach: a day of finished runs in Postgres, the history past that. */
export function useReach(): number {
  const history = useStore((s) => s.level !== 'live')
  const maxDays = useMaxRangeDays()
  return history ? maxDays * DAY - 10 * MIN : DAY
}

interface Read {
  /** What was asked for. */
  lo: number
  hi: number
  runs: Map<string, Execution>
  /** Every run created since then is here. */
  since: number
  done: boolean
  error: string | null
}

export interface RunsRead {
  runs: Execution[]
  loading: boolean
  error: string | null
  /** Every run created since then is in `runs`; older ones may be missing. */
  since: number
}

async function readPages(lo: number, hi: number, history: boolean, page: (rows: Execution[], more: boolean) => boolean) {
  let before: string | null = null
  for (let n = 1; n <= MOST_PAGES; n++) {
    let rows: Execution[]
    if (history) {
      const answer = await live.read.historyExecutionPage({ from: iso(lo), to: iso(hi), cursor: before, limit: PAGE })
      rows = answer.executions.map((r) => live.fromHistory(r, undefined, nobody, nobody))
      before = answer.next_cursor
    } else {
      const answer = await live.read.executionPage({ since: iso(lo), until: iso(hi), before, limit: PAGE })
      rows = answer.map((r) => live.toExecution(r, undefined, nobody, nobody))
      before = answer.length === PAGE ? answer[PAGE - 1].execution_id : null
    }
    if (!page(rows, before !== null) || before === null) return
  }
}

/** The runs of the window, each as the store has it where it does. `window` may move with the
 * clock: it is read again only once it reaches past what was. */
export function useRuns([from, to]: Window, now: number): RunsRead {
  const inStore = useStore((s) => s.executions)
  const liveMode = useStore((s) => s.source === 'live')
  const asked = useStore((s) => s.history_asked)
  const history = useStore((s) => s.source === 'live' && s.history !== null)
  const reach = useReach()
  const [read, setRead] = useState<Read | null>(null)
  const [attempt, setAttempt] = useState(0)

  // A short window also reads as long before it, to compare with; the history counts a long one.
  const span = to - from
  const step = Math.max(MIN, span / 12)
  const start = floorTo(from - (history && span >= LONG ? BEFORE : Math.max(BEFORE, span)), step)
  const lo = Math.max(start, now - reach)
  const hi = Math.min(to, now)
  // The newest runs are in the store, so a window that follows the clock is read once.
  const newest = inStore.length < PAGE ? -Infinity : startOf(inStore[PAGE - 1])
  // Cut short, a read covers only a window about as wide that ends where it did.
  const cut = read !== null && read.done && read.since > read.lo
  const covered =
    read !== null &&
    read.done &&
    read.error === null &&
    read.lo <= lo + step &&
    (read.hi >= hi || newest <= read.hi) &&
    (!cut || read.since <= from || (hi - lo > (read.hi - read.lo) * 0.8 && hi > read.hi - step))
  const wanted = covered ? 'covered' : `${start} ${floorTo(hi, step)} ${attempt}`

  useEffect(() => {
    if (!liveMode || !asked || covered) return
    let alive = true
    let again: number | undefined
    // Zooming with the wheel passes through many windows: the one it stops at is read.
    const t = window.setTimeout(() => {
      const runs = new Map<string, Execution>()
      const earliest = Math.max(lo, Date.now() - reach)
      const base = { lo, hi, runs, error: null }
      let since = hi
      readPages(earliest, hi, history, (rows, more) => {
        if (!alive) return false
        for (const e of rows) runs.set(e.execution_id, e)
        since = more && rows.length ? startOf(rows[rows.length - 1]) : lo
        // What was on the screen stays until the last page.
        setRead((last) => ({ ...base, runs: new Map([...(last?.runs ?? []), ...runs]), since, done: false }))
        return true
      }).then(
        () => alive && setRead({ ...base, since, done: true }),
        (err: unknown) => {
          if (!alive) return
          setRead({ ...base, since, done: true, error: err instanceof Error ? err.message : 'The runs could not be read.' })
          again = window.setTimeout(() => setAttempt((n) => n + 1), 10_000)
        },
      )
    }, 250)
    return () => {
      alive = false
      window.clearTimeout(t)
      window.clearTimeout(again)
    }
    // `lo` and `hi` move with the clock; `wanted` says when that matters.
  }, [liveMode, asked, history, reach, wanted])

  const runs = useMemo(() => {
    if (!read) return inStore
    const all = new Map(read.runs)
    for (const e of inStore) all.set(e.execution_id, e)
    return [...all.values()]
  }, [read, inStore])
  if (!liveMode) return { runs: inStore, loading: false, error: null, since: -Infinity }
  return { runs, loading: !covered && !read?.error, error: read?.error ?? null, since: Math.min(read?.since ?? Infinity, newest) }
}

// ---- Error types in a window ---------------------------------------------------------------------

/** `/stats/errors` counts from a time on. What failed after the window is what it counts from the
 * window's end, so a window in the past is the difference of the two. */
export function without(all: ErrorRow[], later: ErrorRow[], to: number): ErrorRow[] {
  const after = new Map(later.map((r) => [r.error_type, r]))
  return all
    .map((r) => {
      const failed_jobs = r.failed_jobs - (after.get(r.error_type)?.failed_jobs ?? 0)
      const last_seen = after.has(r.error_type) && Date.parse(r.last_seen) > to ? iso(to) : r.last_seen
      return { ...r, failed_jobs, failures: failed_jobs, last_seen }
    })
    .filter((r) => r.failed_jobs > 0)
}

async function managerErrors(from: number, to: number | null): Promise<ErrorRow[]> {
  const since = (t: number) => call('GET /stats/errors', {}, { query: { since: iso(t) } }).then((r) => errorsFromManager(r.groups))
  if (to === null) return since(from)
  const [all, later] = await Promise.all([since(from), since(to)])
  return without(all, later, to)
}

/** The demo's: the errors of the runs in the window. */
function errorsOfRuns(runs: Execution[], window: Window, now: number): ErrorRow[] {
  const rows = new Map<string, ErrorRow>()
  for (const e of runs) {
    const { failed } = jobsIn(e, window, now)
    if (failed === 0) continue
    for (const g of errorsFor(e)) {
      const count = Math.round((g.count * failed) / e.jobs.failed)
      const row = rows.get(g.error_type)
      const sample = { execution_id: e.execution_id, job_id: g.sample_job_id }
      if (!row)
        rows.set(g.error_type, { error_type: g.error_type, message: g.message, failures: count, failed_jobs: count, pipelines: [e.pipeline_name], affected_runs: 1, first_seen: g.first_seen, last_seen: g.last_seen, sample, series: [], retried: !NEVER_RETRIED.has(g.error_type) })
      else {
        row.failed_jobs += count
        row.failures += count
        row.affected_runs += 1
        if (!row.pipelines.includes(e.pipeline_name)) row.pipelines.push(e.pipeline_name)
        if (g.first_seen < row.first_seen) row.first_seen = g.first_seen
        if (g.last_seen > row.last_seen) row.last_seen = g.last_seen
      }
    }
  }
  return [...rows.values()]
}

/** Failed jobs of the window by error type, most first: Postgres for the last day, the history
 * for anything older. */
export function useErrorsIn(window: Window, following: boolean, runs: Execution[], now: number) {
  const history = useStore((s) => s.source === 'live' && s.history !== null)
  const reach = useReach()
  const [from, to] = window
  const start = Math.max(from, now - reach)
  const ended = !following && to < now
  const old = history && start < now - DAY
  const key = following ? `last ${to - from}` : `${Math.round(from)}-${ended ? Math.round(to) : 'now'}`
  const read = useHistory(
    `errors ${key} ${old}`,
    () => {
      // Asked again as time goes on, so the start is taken from the clock at each call.
      const since = following ? Date.now() - (now - start) : start
      return old ? historyRead.errorsBetween(ended ? { from: iso(since), to: iso(to) } : { from: iso(since) }) : managerErrors(since, ended ? to : null)
    },
    () => errorsOfRuns(runs, window, now),
    true,
    () => (ended ? null : old ? 60_000 : 10_000),
  )
  const rows = useMemo(() => [...(read.data ?? [])].sort((a, b) => b.failed_jobs - a.failed_jobs), [read.data])
  return { ...read, rows }
}

// ---- Jobs of a long window, counted by the history --------------------------------------------------

export interface Counted {
  total: Totals
  before: Totals | null
  hours: Bucket[]
  pipelines: Map<string, Totals>
}

/** The window's jobs as ClickHouse counted them, and the ones of as long before it; null where
 * there is no history or the window is short enough to count its runs. */
export function useCounted([from, to]: Window, following: boolean, now: number): Counted | null {
  const history = useStore((s) => s.source === 'live' && s.history !== null)
  const reach = useReach()
  const wanted = history && to - from >= LONG && from < now
  const start = Math.max(from, now - reach)
  const read = useHistory(
    `counted ${following ? `last ${to - from}` : `${Math.round(from)}-${Math.round(to)}`}`,
    async (): Promise<Counted> => {
      const shift = following ? Date.now() - now : 0
      const a = start + shift
      const b = Math.min(to, now) + shift
      const earlier = a - (b - a)
      const [current, before] = await Promise.all([
        historyRead.jobsBetween({ from: iso(a), to: iso(b) }),
        earlier >= Date.now() - reach ? historyRead.jobsBetween({ from: iso(earlier), to: iso(a) }) : null,
      ])
      return { ...current, before: before?.total ?? null }
    },
    () => ({ total: { done: 0, failed: 0, records: 0 }, before: null, hours: [], pipelines: new Map() }),
    wanted,
    () => 60_000,
  )
  return read.data
}
