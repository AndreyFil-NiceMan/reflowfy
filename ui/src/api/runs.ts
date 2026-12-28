// The Overview's reads: every run of a time window, its jobs as the server counts them, and the
// error types in it, from Postgres or, for older days, the ClickHouse history. The store holds the newest runs and
// keeps them current; what a window needs beyond those is read here, page by page.
import { useEffect, useMemo, useRef, useState } from 'react'
import { useSettled } from '../lib/settled'
import { isOpen } from '../lib/states'
import type { Bucket, Totals, Window } from '../lib/timeline'
import { DAY, HOUR, MIN, floorTo, jobsIn } from '../lib/timeline'
import { errorsFromManager, errorsOf, type ErrorRow } from './errorRows'
import { call, isSignedOut, onDropToken, serverNow } from './client'
import * as historyRead from './history'
import * as live from './live'
import { useMaxRangeDays, useStore } from './store'
import type { Execution } from './types'
import { useHistory } from './useHistory'

/** The rows of a page, and the most pages one window reads: a wider one shows its newest runs. */
const PAGE = 200
/** A page may come every 50 ms: the runs are drawn at most this often while they do. */
const DRAWN_MS = 500
const MOST_PAGES = 10
/** From this long on, the history counts a window's jobs (by the hour) and those before it. */
const LONG = DAY

const nobody = new Set<string>()
/** What the lists of runs are ordered and cut by, which is not when a run began. */
const createdAt = (e: Execution) => Date.parse(e.created_at)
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
  /** When it was asked for, by the server's clock: each run is as it was then, or later. */
  at: number
  history: boolean
}

/** The last whole read, for a page that is come back to soon: only what changed since is read then. */
let kept: { read: Read; left: number } | null = null
const KEPT_MS = 10 * MIN
onDropToken(() => void (kept = null))
const keptRead = () => (kept && Date.now() - kept.left < KEPT_MS ? kept.read : null)

/** What of `last` still stands between `lo` and `hi`, to which the runs open or ended since are added:
 * the ended ones, for one that was open is among those, or purged. Null: it does not reach that far. */
function standing(last: Read, lo: number, hi: number, history: boolean): Map<string, Execution> | null {
  const whole = last.since <= lo || hi - lo > (last.hi - last.lo) * 0.8
  if (last.history !== history || last.lo > lo || last.hi < Math.min(hi, last.at - MIN) || !whole) return null
  return new Map([...last.runs].filter(([, e]) => e.completed_at !== null && Date.parse(e.completed_at) >= lo))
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
  // What the first read here adds to; shown until then.
  const [back] = useState(keptRead)
  const [read, setRead] = useState<Read | null>(back && { ...back, done: false })
  const last = useRef(back)
  useEffect(() => {
    if (read?.done && read.error === null) last.current = read
  }, [read])
  useEffect(
    () => () => {
      kept = last.current && !isSignedOut() ? { read: last.current, left: Date.now() } : null
    },
    [],
  )
  const [attempt, setAttempt] = useState(0)

  // A little before the window too, so a small move back needs no read.
  const span = to - from
  const step = Math.max(MIN, span / 12)
  const start = floorTo(from - span / 4, step)
  const lo = Math.max(start, now - reach)
  const hi = Math.min(to, now)
  // Every run created since then is in the store, so a window that follows the clock is read once:
  // it has the newest page of those Postgres holds, which keeps a finished run for a day.
  const newest = Math.max(now - DAY, inStore.length < PAGE ? -Infinity : createdAt(inStore[PAGE - 1]))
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
    if (held.current.some((e) => !here.has(e.execution_id) && (createdAt(e) > newest || outdated(e)))) setLosses((n) => n + 1)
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
      const at = serverNow()
      const earliest = Math.max(lo, at - reach)
      const known = last.current === back && back && standing(back, lo, hi, history)
      const runs = known || new Map<string, Execution>()
      const base = { lo, hi, runs, error: null, losses, at, history }
      // A minute more than since then: the server's clock is known to about a second.
      const changed = known ? Math.max(earliest, back.at - MIN) : earliest
      let since = hi
      let drawn = -Infinity
      readPages(changed, hi, at - reach, history, (rows, more) => {
        if (!alive) return false
        for (const e of rows) runs.set(e.execution_id, e)
        since = Math.max(more && rows.length ? createdAt(rows[rows.length - 1]) : lo, known ? back.since : lo)
        if (Date.now() - drawn < DRAWN_MS) return true
        drawn = Date.now()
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

/** What the server is asked about a window: its start within reach, its end once that is past (null:
 * it goes on), and the text it is known by. `since`: the start by the clock, as time goes on. */
function askedOf([from, to]: Window, following: boolean, now: number, reach: number) {
  const start = Math.max(from, now - reach)
  const end = !following && to < now ? to : null
  return {
    start,
    end,
    key: following ? `last ${to - from}` : `${Math.round(from)}-${end === null ? 'now' : Math.round(end)}`,
    since: (clock: number) => (following ? clock - (now - start) : start),
  }
}

// ---- Error types in a window ---------------------------------------------------------------------

/** Each error type's failures are counted in this many parts of the window. */
const PARTS = 24

const managerErrors = (from: number, to: number | null): Promise<ErrorRow[]> =>
  call('GET /stats/errors', {}, { query: { since: iso(from), until: to === null ? null : iso(to), parts: PARTS } }).then((r) => errorsFromManager(r.groups))

/** The demo's: the errors of the runs in the window, each with the window's share of its failures. */
const errorsOfRuns = (runs: Execution[], window: Window, now: number): ErrorRow[] =>
  errorsOf(runs, (e) => {
    const { failed } = jobsIn(e, window, now)
    if (failed === 0) return null
    const [from, end] = [window[0], Math.min(window[1], now)]
    const part = (end - from) / PARTS
    const shares = Array.from({ length: PARTS }, (_, i) => jobsIn(e, [from + i * part, from + (i + 1) * part], now).failed / failed)
    return (failures) => {
      const count = Math.round((failures * failed) / e.jobs.failed)
      return { count, series: shares.map((share) => count * share) }
    }
  })

/** Failed jobs of the window by error type, most first: Postgres for the last day, the history
 * for anything older. */
export function useErrorsIn(window: Window, following: boolean, runs: Execution[], now: number) {
  const live = useStore((s) => s.source === 'live')
  const history = useStore((s) => s.source === 'live' && s.history !== null)
  const reach = useReach()
  const { start, end, key, since } = askedOf(window, following, now, reach)
  const old = history && start < now - DAY
  // Zooming with the wheel passes through many windows: the one it stops at is asked about.
  const settled = useSettled(key) === key || !live
  const read = useHistory(
    `errors ${key} ${old}`,
    () => {
      const from = since(serverNow())
      return old ? historyRead.errorsBetween(end === null ? { from: iso(from) } : { from: iso(from), to: iso(end) }) : managerErrors(from, end)
    },
    () => errorsOfRuns(runs, window, now),
    // A range that has not begun has no errors yet, and the server refuses a start after its now.
    settled && window[0] < now,
    () => (end !== null ? null : old ? 60_000 : 10_000),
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
  const { start, end, key: window, since } = askedOf([from, to], following, now, reach)
  const wanted = live && from < now && (byHistory || start >= now - DAY)
  const key = `counted ${byHistory} ${window}`
  const settled = useSettled(key) === key
  const read = useHistory(
    key,
    () => {
      const clock = serverNow()
      return byHistory ? countedByHistory(since(clock), end ?? clock, clock - reach) : countedByManager(since(clock), end, clock)
    },
    () => null,
    wanted && settled,
    () => (end !== null ? null : byHistory ? 60_000 : 10_000),
  )
  const counting = wanted && (!settled || read.loading)
  const [last, setLast] = useState<Counted | null>(null)
  const counted = counting ? last : read.data
  if (counted !== last) setLast(counted)
  return { counted, counting }
}
