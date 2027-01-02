// The Overview's reads: every run of a time window, its jobs as the server counts them, and the
// error types in it, from Postgres or, for older days, the ClickHouse history. The store holds the newest runs and
// keeps them current; what a window needs beyond those is read here, page by page.
import { useEffect, useMemo, useRef, useState } from 'react'
import { useSettled } from '../lib/settled'
import { isOpen } from '../lib/states'
import type { Bucket, Totals, Window } from '../lib/timeline'
import { DAY, HOUR, MIN, NOTHING, added, floorTo, isIn, jobsIn, jobsOverTime, totalsOf } from '../lib/timeline'
import { errorsFromManager, errorsOf, type ErrorRow } from './errorRows'
import { ApiError, call, isSignedOut, onDropToken, serverNow } from './client'
import * as historyRead from './history'
import { useLevelKnown } from './level'
import * as live from './live'
import { commit } from './state'
import { useMaxRangeDays, useStore } from './store'
import type { Execution } from './types'
import { useHistory } from './useHistory'

/** The rows of a page, and the most pages one window reads: a wider one shows its newest runs. */
const PAGE = 200
/** A page may come every 50 ms: the runs are drawn at most this often while they do. */
const DRAWN_MS = 500
const MOST_PAGES = 10

const nobody = new Set<string>()
/** What the lists of runs are ordered and cut by, which is not when a run began. */
const createdAt = (e: Execution) => Date.parse(e.created_at)
const iso = (t: number) => new Date(t).toISOString()

/** As good as any time: what is kept is not known yet, and the reader's range is not to be cut to a guess. */
const ANY = 3650 * DAY

/** How far back a window may reach: a day of finished runs in Postgres, the history past that. */
export function useReach(): number {
  const known = useLevelKnown()
  const history = useStore((s) => s.level !== 'live')
  const maxDays = useMaxRangeDays()
  if (!known) return ANY
  return history ? maxDays * DAY - 10 * MIN : DAY
}

/** Whether Postgres stands in for a ClickHouse that does not answer: only for what it holds whole. */
export function usePostgresInstead([from]: Window, now: number): boolean {
  const down = useStore((s) => s.source === 'live' && s.history !== null && s.history_down)
  return down && from >= now - DAY
}

/** Every read the Overview makes of the history. One that ClickHouse does not answer is said for the
 * whole page, so all that is shown of a range moves to Postgres together; `useHistoryBack` ends it. */
const ofHistory = <T>(read: Promise<T>): Promise<T> =>
  read.catch((err: unknown) => {
    if (err instanceof ApiError && err.status === 503) commit({ history_down: true })
    throw err
  })

const historyRuns = (oldest: number, lo: number, hi: number, cursor: string | null) =>
  live.read.historyExecutionPage({ from: iso(oldest), active_since: iso(lo), to: iso(hi), cursor, limit: PAGE })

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
      const answer: Awaited<ReturnType<typeof historyRuns>> = await ofHistory(historyRuns(oldest, lo, hi, before))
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
  const instead = usePostgresInstead([from, to], now)
  const history = useStore((s) => s.source === 'live' && s.history !== null) && !instead
  const furthest = useReach()
  const reach = instead ? DAY : furthest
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
  // Why the other store could not be read is no news once this one is asked.
  const error = read?.history === history ? read.error : null
  return { runs, loading: !covered && !error, error, since: Math.min(read?.since ?? Infinity, newest) }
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

/** An answer about a window. `data` is null until there is one. `counting`: the window is still
 * being read, and `data` is of the one before. `error`: it could not be read, or not again. */
export interface Told<T> {
  data: T | null
  counting: boolean
  error: string | null
}

/** What following the clock costs the server: one read this long after the last, whichever store it is. */
const AGAIN_MS = 10_000

/** What the server says about a window, which the runs in hand never stand in for. A window that
 * reaches back a day is the history's, where there is one that answers, any other Postgres's: one rule, for two
 * numbers of the same window must come from the same store. `ofRuns` counts the demo's runs, and the
 * nothing that finished in a range that has not begun. */
function useTold<T>(
  what: string,
  window: Window,
  following: boolean,
  now: number,
  load: { manager: (from: number, to: number | null) => Promise<T>; history: (from: number, to: number | null, oldest: number) => Promise<T> },
  ofRuns: () => T,
): Told<T> {
  const live = useStore((s) => s.source === 'live')
  const known = useLevelKnown()
  const synced = useStore((s) => s.synced_at)
  const reach = useReach()
  const { start, end, key: name, since } = askedOf(window, following, now, reach)
  const old = start <= now - DAY
  const history = useStore((s) => s.source === 'live' && s.history !== null)
  const instead = usePostgresInstead(window, now)
  const byHistory = history && old && !instead
  const key = `${what} ${byHistory} ${name}`
  // Zooming with the wheel passes through many windows: the one it stops at is asked about.
  const settled = useSettled(key) === key
  // The server refuses a start after its now.
  const begun = window[0] < now
  const read = useHistory(
    key,
    () => {
      const clock = serverNow()
      return byHistory ? ofHistory(load.history(since(clock), end, clock - reach)) : load.manager(since(clock), end)
    },
    ofRuns,
    !live || (begun && settled && (known || !old)),
    // Hours that have passed are read once, but for what the history had still to be given of them.
    (data) => (data !== null && end !== null && !(byHistory && end > synced) ? null : AGAIN_MS),
  )
  const counting = live && begun && (!settled || (!known && old) || read.loading)
  const [last, setLast] = useState<T | null>(null)
  const data = counting ? last : live && !begun ? ofRuns() : read.data
  if (live && begun && data !== last) setLast(data)
  return { data, counting, error: read.error }
}

// ---- Error types in a window ---------------------------------------------------------------------

/** Each error type's failures are counted in this many parts of the window. */
const PARTS = 24

const mostFirst = (rows: ErrorRow[]) => rows.sort((a, b) => b.failed_jobs - a.failed_jobs)

const managerErrors = (from: number, to: number | null): Promise<ErrorRow[]> =>
  call('GET /stats/errors', {}, { query: { since: iso(from), until: to === null ? null : iso(to), parts: PARTS } }).then((r) => mostFirst(errorsFromManager(r.groups)))

const historyErrors = (from: number, to: number | null): Promise<ErrorRow[]> =>
  historyRead.errorsBetween(to === null ? { from: iso(from) } : { from: iso(from), to: iso(to) }).then(historyRead.ofFailedJobs)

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

/** Failed jobs of the window by error type, most first. */
export const useErrorsIn = (window: Window, following: boolean, runs: Execution[], now: number): Told<ErrorRow[]> =>
  useTold('errors', window, following, now, { manager: managerErrors, history: historyErrors }, () => mostFirst(errorsOfRuns(runs, window, now)))

// ---- Jobs of a window, counted by the server ------------------------------------------------------

export interface Counted {
  total: Totals
  before: Totals | null
  buckets: Bucket[]
  /** What each bucket spans. */
  step: number
  /** The time that was counted: the range may have moved on since. */
  window: Window
  /** The history counts a job each time it ended (again after a retry by hand), Postgres once. */
  pipelines: Map<string, Totals>
  /** The demo's own count: each run's jobs are spread evenly over the time it took. */
  spread?: true
}

/** Bucket lengths each axis step is a whole number of, and the most buckets asked for. */
const FINE = [10_000, 30_000, MIN, 5 * MIN]
const MOST_BUCKETS = 450 // the server allows 500, and counts to its own now
const stepOf = (span: number) => FINE.find((s) => span / s <= MOST_BUCKETS) ?? HOUR

const totals = (j: { completed: number; failed: number; deduplicated: number; records_out: number }): Totals => ({ done: j.completed + j.deduplicated, failed: j.failed, records: j.records_out })

async function countedByManager(from: number, to: number | null): Promise<Counted> {
  const now = serverNow()
  const span = (to ?? now) - from
  const step = stepOf(span)
  const answer = await call('GET /stats/timeline', {}, { query: { since: iso(from), until: to === null ? null : iso(to), step: step / 1000 } })
  return {
    total: totals(answer.total),
    // Postgres keeps a day of finished runs: half a period is nothing to compare with.
    before: from - span >= now - DAY ? totals(answer.before) : null,
    buckets: answer.buckets.map((b) => ({ at: Date.parse(`${b.at}Z`), done: b.completed + b.deduplicated, failed: b.failed })),
    step,
    window: [from, to ?? now],
    pipelines: new Map(answer.pipelines.map((p) => [p.pipeline, totals(p)])),
  }
}

/** In all to the second, over time by the hour: that is how the history keeps it. */
async function countedByHistory(from: number, until: number | null, oldest: number): Promise<Counted> {
  const to = until ?? serverNow()
  const earlier = from - (to - from)
  const [current, before] = await Promise.all([
    historyRead.jobsBetween({ from: iso(from), to: iso(to) }),
    earlier >= oldest ? historyRead.jobsBetween({ from: iso(earlier), to: iso(from) }) : null,
  ])
  return { total: current.total, before: before?.total ?? null, buckets: current.hours, step: HOUR, window: [from, to], pipelines: current.pipelines }
}

/** The demo's, by its runs. */
function countedOfRuns(all: Execution[], window: Window, now: number, reach: number): Counted {
  const [from, to] = window
  const runs = all.filter((e) => isIn(e, window, now))
  const step = stepOf(to - from)
  const past = Math.min(to, now) - from
  const pipelines = new Map<string, Totals>()
  for (const e of runs) pipelines.set(e.pipeline_name, added(pipelines.get(e.pipeline_name) ?? NOTHING, jobsIn(e, window, now)))
  return {
    total: totalsOf(runs, window, now),
    before: past > 0 && from - past >= now - reach ? totalsOf(all, [from - past, from], now) : null,
    buckets: jobsOverTime(runs, window, step, now),
    step,
    window: [from, from + past],
    pipelines,
    spread: true,
  }
}

/** The window's jobs as the server counted them, and those of as long before it. */
export function useCounted(window: Window, following: boolean, runs: Execution[], now: number): Told<Counted> {
  const reach = useReach()
  return useTold('counted', window, following, now, { manager: countedByManager, history: countedByHistory }, () => countedOfRuns(runs, window, now, reach))
}

const PROBE_MS = 15_000

/** Asks a ClickHouse that was away for all the Overview has of it: one read may be answered while
 * another still is not, and the page would go back and forth between the two stores. */
export function useHistoryBack() {
  const down = useStore((s) => s.source === 'live' && s.history !== null && s.history_down)
  useEffect(() => {
    if (!down) return
    const t = window.setInterval(() => {
      if (document.hidden) return
      const now = serverNow()
      // A little under a day: that may be all it keeps, and it refuses more by a millisecond.
      const from = now - DAY + 10 * MIN
      void Promise.all([countedByHistory(from, null, from), historyErrors(from, null), historyRuns(from, from, now, null)]).then(() => commit({ history_down: false }), () => undefined)
    }, PROBE_MS)
    return () => window.clearInterval(t)
  }, [down])
}
