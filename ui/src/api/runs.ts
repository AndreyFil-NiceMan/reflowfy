// The Overview's reads: every run of a time window, its jobs as the server counts them, and the
// error types in it, from Postgres or, for older days, the ClickHouse history. The store holds the newest runs and
// keeps them current; what a window needs beyond those is read here, page by page.
import { useEffect, useMemo, useRef, useState } from 'react'
import { neverRetried } from '../lib/errorTypes'
import { isOpen } from '../lib/states'
import type { Bucket, Totals, Window } from '../lib/timeline'
import { DAY, HOUR, MIN, floorTo, jobsIn, startOf } from '../lib/timeline'
import { errorsFromManager, type ErrorRow } from './errorRows'
import { call, serverNow } from './client'
import * as historyRead from './history'
import * as live from './live'
import { errorsFor, useMaxRangeDays, useStore } from './store'
import type { Execution } from './types'
import { useHistory } from './useHistory'

/** The rows of a page, and the most pages one window reads: a wider one shows its newest runs. */
const PAGE = 200
const MOST_PAGES = 10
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
  /** Every run created since then is here; `lo` when none is missing. */
  since: number
  done: boolean
  error: string | null
  /** How many times the store had lost a run when this was asked for. */
  losses: number
}

export interface RunsRead {
  runs: Execution[]
  loading: boolean
  error: string | null
  /** Every run created since then is in `runs`; older ones may be missing. */
  since: number
}

/** The runs that were under way between `lo` and `hi`, newest first; `oldest`: when the first one
 * the history has may have begun. */
async function readPages(lo: number, hi: number, oldest: number, history: boolean, page: (rows: Execution[], more: boolean) => boolean) {
  let before: string | null = null
  for (let n = 1; n <= MOST_PAGES; n++) {
    let rows: Execution[]
    if (history) {
      const answer = await live.read.historyExecutionPage({ from: iso(oldest), active_since: iso(lo), to: iso(hi), cursor: before, limit: PAGE })
      rows = answer.executions.map((r) => live.fromHistory(r, undefined, nobody, nobody))
      before = answer.next_cursor
    } else {
      const answer = await live.read.executionPage({ active_since: iso(lo), until: iso(hi), before, limit: PAGE })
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

  // A little before the window too, so a small move back needs no read.
  const span = to - from
  const step = Math.max(MIN, span / 12)
  const start = floorTo(from - span / 4, step)
  const lo = Math.max(start, now - reach)
  const hi = Math.min(to, now)
  // Every run created since then is in the store, so a window that follows the clock is read once:
  // it has the newest page of those Postgres holds, which keeps a finished run for a day.
  const newest = Math.max(now - DAY, inStore.length < PAGE ? -Infinity : startOf(inStore[PAGE - 1]))
  // Or for less (EXECUTION_RETENTION_HOURS): a run gone from the store that should still be there
  // was purged, and only a new read has it, as it ended. So does one read while it was still open.
  const [losses, setLosses] = useState(0)
  const held = useRef(inStore)
  useEffect(() => {
    const here = new Set(inStore.map((e) => e.execution_id))
    const outdated = (e: Execution) => {
      const copy = read?.runs.get(e.execution_id)
      return copy !== undefined && isOpen(copy.state)
    }
    if (held.current.some((e) => !here.has(e.execution_id) && (startOf(e) > newest || outdated(e)))) setLosses((n) => n + 1)
    held.current = inStore
    // Compared when the store changes, not as the clock moves on.
  }, [inStore])
  // Cut short, a read covers only a window about as wide that ends where it did.
  const cut = read !== null && read.done && read.since > read.lo
  const covered =
    read !== null &&
    read.done &&
    read.error === null &&
    read.losses === losses &&
    read.lo <= Math.max(from, now - reach) &&
    (read.hi >= hi || newest <= read.hi) &&
    (!cut || read.since <= from || (hi - lo > (read.hi - read.lo) * 0.8 && hi > read.hi - step))
  const wanted = covered ? 'covered' : `${start} ${floorTo(hi, step)} ${attempt} ${losses}`

  useEffect(() => {
    if (!liveMode || !asked || covered) return
    let alive = true
    let again: number | undefined
    // Zooming with the wheel passes through many windows: the one it stops at is read.
    const t = window.setTimeout(() => {
      const runs = new Map<string, Execution>()
      const earliest = Math.max(lo, serverNow() - reach)
      const base = { lo, hi, runs, error: null, losses }
      let since = hi
      readPages(earliest, hi, serverNow() - reach, history, (rows, more) => {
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

/** Whether `key` has stood still for a moment: zooming with the wheel passes through many
 * windows, and only the one it stops at is asked about, and drawn off the screen too. */
export function useSettled(key: string): boolean {
  const [settled, setSettled] = useState(key)
  useEffect(() => {
    if (settled === key) return
    const t = window.setTimeout(() => setSettled(key), 250)
    return () => window.clearTimeout(t)
  }, [key, settled])
  return settled === key
}

// ---- Error types in a window ---------------------------------------------------------------------

/** Each error type's failures are counted in this many parts of the window. */
const PARTS = 24

const managerErrors = (from: number, to: number | null): Promise<ErrorRow[]> =>
  call('GET /stats/errors', {}, { query: { since: iso(from), until: to === null ? null : iso(to), parts: PARTS } }).then((r) => errorsFromManager(r.groups))

/** The demo's: the errors of the runs in the window. */
function errorsOfRuns(runs: Execution[], window: Window, now: number): ErrorRow[] {
  const rows = new Map<string, ErrorRow>()
  for (const e of runs) {
    const { failed } = jobsIn(e, window, now)
    if (failed === 0) continue
    const [from, end] = [window[0], Math.min(window[1], now)]
    const part = (end - from) / PARTS
    const each = (count: number) => Array.from({ length: PARTS }, (_, i) => (count * jobsIn(e, [from + i * part, from + (i + 1) * part], now).failed) / failed)
    for (const g of errorsFor(e)) {
      const count = Math.round((g.count * failed) / e.jobs.failed)
      const row = rows.get(g.error_type)
      const sample = { execution_id: e.execution_id, job_id: g.sample_job_id }
      if (!row)
        rows.set(g.error_type, { error_type: g.error_type, message: g.message, failures: count, failed_jobs: count, pipelines: [e.pipeline_name], affected_runs: 1, first_seen: g.first_seen, last_seen: g.last_seen, sample, series: each(count), retried: !neverRetried(g.error_type) })
      else {
        row.failed_jobs += count
        row.failures += count
        row.series = each(count).map((n, i) => n + row.series[i])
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
  const live = useStore((s) => s.source === 'live')
  const history = useStore((s) => s.source === 'live' && s.history !== null)
  const reach = useReach()
  const [from, to] = window
  const start = Math.max(from, now - reach)
  const ended = !following && to < now
  const old = history && start < now - DAY
  const key = following ? `last ${to - from}` : `${Math.round(from)}-${ended ? Math.round(to) : 'now'}`
  const settled = useSettled(key) || !live
  const read = useHistory(
    `errors ${key} ${old}`,
    () => {
      // Asked again as time goes on, so the start is taken from the clock at each call.
      const since = following ? serverNow() - (now - start) : start
      return old ? historyRead.errorsBetween(ended ? { from: iso(since), to: iso(to) } : { from: iso(since) }) : managerErrors(since, ended ? to : null)
    },
    () => errorsOfRuns(runs, window, now),
    // A range that has not begun has no errors yet, and the server refuses a start after its now.
    settled && from < now,
    () => (ended ? null : old ? 60_000 : 10_000),
  )
  const rows = useMemo(() => [...(read.data ?? [])].sort((a, b) => b.failed_jobs - a.failed_jobs), [read.data])
  return { ...read, loading: read.loading || !settled, rows }
}

// ---- Jobs of a window, counted by the server ------------------------------------------------------

export interface Counted {
  total: Totals
  before: Totals | null
  buckets: Bucket[]
  /** What each bucket spans. */
  step: number
  /** The time that was counted: the range may have moved on since. */
  window: Window
  pipelines: Map<string, Totals>
  /** The history counts every attempt of a job, Postgres each job once. */
  attempts: boolean
}

/** Bucket lengths each axis step is a whole number of, and the most buckets asked for. */
const FINE = [10_000, 30_000, MIN, 5 * MIN]
const MOST_BUCKETS = 450 // the server allows 500, and counts to its own now

const totals = (j: { completed: number; failed: number; deduplicated: number; records_out: number }): Totals => ({ done: j.completed + j.deduplicated, failed: j.failed, records: j.records_out })

async function countedByManager(from: number, to: number | null, now: number): Promise<Counted> {
  const span = (to ?? now) - from
  const step = FINE.find((s) => span / s <= MOST_BUCKETS) ?? HOUR
  const answer = await call('GET /stats/timeline', {}, { query: { since: iso(from), until: to === null ? null : iso(to), step: step / 1000 } })
  return {
    total: totals(answer.total),
    // Postgres keeps a day of finished runs: half a period is nothing to compare with.
    before: from - span >= now - DAY ? totals(answer.before) : null,
    buckets: answer.buckets.map((b) => ({ at: Date.parse(`${b.at}Z`), done: b.completed + b.deduplicated, failed: b.failed })),
    step,
    window: [from, to ?? now],
    pipelines: new Map(answer.pipelines.map((p) => [p.pipeline, totals(p)])),
    attempts: false,
  }
}

async function countedByHistory(from: number, to: number, oldest: number): Promise<Counted> {
  const earlier = from - (to - from)
  const [current, before] = await Promise.all([
    historyRead.jobsBetween({ from: iso(from), to: iso(to) }),
    earlier >= oldest ? historyRead.jobsBetween({ from: iso(earlier), to: iso(from) }) : null,
  ])
  return { total: current.total, before: before?.total ?? null, buckets: current.hours, step: HOUR, window: [from, to], pipelines: current.pipelines, attempts: true }
}

/** The window's jobs as the server counted them, and those of as long before it: by the history
 * a day and longer, by Postgres within its last day. Null for a shorter window of older days,
 * which the history has by the hour only, in the demo, and when the server cannot say: their runs
 * are counted. `counting`: the server is still at it, and `counted` is its answer for the window
 * before. The runs would give other numbers than it is about to. */
export function useCounted([from, to]: Window, following: boolean, now: number): { counted: Counted | null; counting: boolean } {
  const live = useStore((s) => s.source === 'live')
  const history = useStore((s) => s.source === 'live' && s.history !== null)
  const reach = useReach()
  const byHistory = history && to - from >= LONG
  const start = Math.max(from, now - reach)
  const wanted = live && from < now && (byHistory || start >= now - DAY)
  const ended = !following && to < now
  const key = `counted ${byHistory} ${following ? `last ${to - from}` : `${Math.round(from)}-${ended ? Math.round(to) : 'now'}`}`
  const settled = useSettled(key)
  const read = useHistory(
    key,
    () => {
      // Asked again as time goes on, so a window that follows the clock is taken from it.
      const clock = serverNow()
      const since = following ? clock - (now - start) : start
      return byHistory ? countedByHistory(since, ended ? to : clock, clock - reach) : countedByManager(since, ended ? to : null, clock)
    },
    () => null,
    wanted && settled,
    () => (ended ? null : byHistory ? 60_000 : 10_000),
  )
  const counting = wanted && (!settled || read.loading)
  const [last, setLast] = useState<Counted | null>(null)
  const counted = counting ? last : read.data
  if (counted !== last) setLast(counted)
  return { counted, counting }
}
