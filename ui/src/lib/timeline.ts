// The run timeline's arithmetic: the range in view, how far one may look, and how runs become
// bars, blocks, lanes and jobs over time. Nothing here draws or reads; times are epoch ms.
import type { Execution, Schedule } from '../api/types'

export const MIN = 60_000
export const HOUR = 60 * MIN
export const DAY = 24 * HOUR

/** `last` follows the clock; a window stands still. */
export type Range = { last: number } | { from: number; to: number }
export type Window = [from: number, to: number]

export const QUICK: { label: string; last: number }[] = [
  { label: 'Last 15 minutes', last: 15 * MIN },
  { label: 'Last hour', last: HOUR },
  { label: 'Last 6 hours', last: 6 * HOUR },
  { label: 'Last 24 hours', last: DAY },
  { label: 'Last 7 days', last: 7 * DAY },
  { label: 'Last 30 days', last: 30 * DAY },
]
export const DEFAULT_RANGE: Range = { last: 6 * HOUR }

/** How much of a range that follows the clock lies ahead of it, for the scheduled runs. */
const AHEAD = 1 / 6
/** The closest zoom. */
export const SHORTEST = 2 * MIN
/** The furthest ahead a window may reach. */
export const FURTHEST_AHEAD = 5 * DAY

export const windowOf = (r: Range, now: number): Window => ('last' in r ? [now - r.last, now + r.last * AHEAD] : [r.from, r.to])

/** The window, kept inside what can be shown: `back` ms behind now to a few days ahead. */
export function clampWindow([from, to]: Window, now: number, back: number): Window {
  const lo = now - back
  const hi = now + Math.min(FURTHEST_AHEAD, back * AHEAD)
  const span = Math.min(Math.max(to - from, SHORTEST), hi - lo)
  if (span === hi - lo) return [lo, hi]
  const mid = (from + to) / 2
  const start = Math.min(Math.max(mid - span / 2, lo), hi - span)
  return [start, start + span]
}

/** Zoomed by `factor` (under 1: in), `at` staying where it is on the screen. */
export const zoomed = ([from, to]: Window, factor: number, at: number): Window => [at - (at - from) * factor, at + (to - at) * factor]

/** The range as the address keeps it (`?last=…`, `?from=…&to=…`), so Back returns to it. */
export function rangeFromSearch(q: URLSearchParams): Range {
  const last = Number(q.get('last'))
  if (last >= SHORTEST) return { last }
  const from = Number(q.get('from'))
  const to = Number(q.get('to'))
  return from > 0 && to - from >= SHORTEST - 1 ? { from, to } : DEFAULT_RANGE
}

export function rangeToSearch(r: Range): Record<string, string> {
  if ('last' in r) return 'last' in DEFAULT_RANGE && r.last === DEFAULT_RANGE.last ? {} : { last: String(r.last) }
  return { from: String(Math.round(r.from)), to: String(Math.round(r.to)) }
}

// ---- The axis ----------------------------------------------------------------------------------

const STEPS = [10_000, 30_000, MIN, 2 * MIN, 5 * MIN, 10 * MIN, 15 * MIN, 30 * MIN, HOUR, 2 * HOUR, 3 * HOUR, 6 * HOUR, 12 * HOUR, DAY, 2 * DAY, 5 * DAY]

/** The round step that cuts `span` into at most `most` parts. */
export const stepFor = (span: number, most: number) => STEPS.find((s) => span / s <= most) ?? 5 * DAY

/** `t` down to a whole step of the reader's own clock. */
export function floorTo(t: number, step: number): number {
  const offset = new Date(t).getTimezoneOffset() * MIN
  return Math.floor((t - offset) / step) * step + offset
}

export function ticks([from, to]: Window, step: number): number[] {
  const out: number[] = []
  for (let t = floorTo(from, step); t < to; t += step) if (t >= from) out.push(t)
  return out
}

// ---- Runs in a window ----------------------------------------------------------------------------

export const startOf = (e: Execution) => Date.parse(e.created_at)
export const endOf = (e: Execution, now: number) => (e.completed_at ? Date.parse(e.completed_at) : Math.max(now, startOf(e)))
export const isIn = (e: Execution, [from, to]: Window, now: number) => startOf(e) <= to && endOf(e, now) >= from

/** The state a run is drawn as: one that is planning is under way. */
export type Kind = 'completed' | 'running' | 'failed' | 'paused' | 'cancelled'
export const KINDS: Kind[] = ['completed', 'running', 'failed', 'paused', 'cancelled']
export const kindOf = (e: Execution): Kind => (e.state === 'pending' ? 'running' : e.state)

export interface Totals {
  done: number
  failed: number
  records: number
}

export const NOTHING: Totals = { done: 0, failed: 0, records: 0 }
const finished = (e: Execution) => e.jobs.completed + e.jobs.deduplicated
export const successRate = (t: Totals): number | null => (t.done + t.failed > 0 ? t.done / (t.done + t.failed) : null)

/** The jobs of a run that finished in the window. A row says how many finished, not when, so a run
 * that is partly in the window counts for the part of its time that is. */
export function jobsIn(e: Execution, [from, to]: Window, now: number): Totals {
  const start = startOf(e)
  const end = endOf(e, now)
  const share = Math.max(0, Math.min(end, to) - Math.max(start, from)) / Math.max(end - start, 1)
  const whole = start >= from && end <= to
  const part = (n: number) => (whole ? n : Math.round(n * share))
  return { done: part(finished(e)), failed: part(e.jobs.failed), records: part(e.records_out) }
}

export function totalsOf(runs: Execution[], window: Window, now: number): Totals {
  return runs.reduce((sum, e) => {
    const t = jobsIn(e, window, now)
    return { done: sum.done + t.done, failed: sum.failed + t.failed, records: sum.records + t.records }
  }, NOTHING)
}

export interface Bucket {
  at: number
  done: number
  failed: number
}

/** Jobs finished per `step`, each run's spread evenly over the time it took. */
export function jobsOverTime(runs: Execution[], [from, to]: Window, step: number, now: number): Bucket[] {
  const first = floorTo(from, step)
  const buckets = Array.from({ length: Math.ceil((to - first) / step) }, (_, i) => ({ at: first + i * step, done: 0, failed: 0 }))
  for (const e of runs) {
    const start = startOf(e)
    const end = endOf(e, now)
    const length = Math.max(end - start, 1)
    for (let i = Math.max(0, Math.floor((start - first) / step)); i < buckets.length && buckets[i].at < end + 1; i++) {
      const share = end === start ? 1 : Math.max(0, Math.min(end, buckets[i].at + step) - Math.max(start, buckets[i].at)) / length
      buckets[i].done += finished(e) * share
      buckets[i].failed += e.jobs.failed * share
      if (end === start) break
    }
  }
  return buckets
}

/** When a running run ends if it goes on as it does: null while nothing says how fast that is. */
export function finishAt(e: Execution, now: number): number | null {
  const done = finished(e) + e.jobs.failed
  if (e.state !== 'running' || !e.plan_complete || done === 0) return null
  const recent = e.stats_read ? e.rate_history.slice(-5) : []
  const perMinute = recent.reduce((a, b) => a + b, 0) / Math.max(recent.length, 1)
  const average = done / Math.max((now - Date.parse(e.started_at ?? e.created_at)) / MIN, 1 / 60)
  return now + (Math.max(0, e.total_jobs - done) / (perMinute || average)) * MIN
}

// ---- Rows of the timeline --------------------------------------------------------------------------

/** One bar: a run, or several too short to be told apart at this zoom. */
export interface Item {
  runs: Execution[]
  left: number
  width: number
  lane: number
}

export const MOST_LANES = 4
const NARROW = 9
/** Short runs are put together per this many pixels, so a block says when as well as how many. */
const CELL = 26

/** The runs of one pipeline (oldest first) as bars over `width` pixels; runs that overlap in time
 * go on lanes of their own. */
export function layOut(runs: Execution[], [from, to]: Window, width: number, now: number): { items: Item[]; lanes: number } {
  const x = (t: number) => ((Math.min(Math.max(t, from), to) - from) / (to - from)) * width
  const cell = stepFor(to - from, width / CELL)
  const short = (e: Execution) => Boolean(e.completed_at) && x(endOf(e, now)) - x(startOf(e)) < NARROW
  const crowded = runs.filter(short).length > width / 10
  const drawn: { runs: Execution[]; left: number; right: number; cell: number | null }[] = []
  for (const e of runs) {
    const left = x(startOf(e))
    const right = x(endOf(e, now))
    const open = drawn.at(-1)
    const at = short(e) ? floorTo(startOf(e), cell) : null
    if (open && at !== null && open.cell === at && (crowded || left - open.right < 4)) {
      open.runs.push(e)
      open.right = Math.max(open.right, right)
    } else drawn.push({ runs: [e], left, right, cell: at })
  }
  const until: number[] = []
  const items = drawn.map((d) => {
    const start = startOf(d.runs[0])
    const end = Math.max(...d.runs.map((e) => endOf(e, now)))
    const free = until.findIndex((t) => t <= start)
    const lane = free < 0 ? until.length : free
    until[lane] = end
    const many = d.runs.length > 1
    const w = Math.max(d.right - d.left - (many ? 1.5 : 0), many ? 8 : 7)
    // A bar has a least width; a run of just now must not reach past now for it.
    return { runs: d.runs, left: Math.max(0, Math.min(d.left, x(now) - w)), width: w, lane: Math.min(lane, MOST_LANES - 1) }
  })
  return { items, lanes: Math.min(Math.max(until.length, 1), MOST_LANES) }
}

/** The period of the crons that repeat evenly; null for any other. */
function periodOf(cron: string): number | null {
  const [m, h, ...rest] = cron.trim().split(/\s+/)
  if (rest.length !== 3 || rest.some((f) => f !== '*')) return null
  const every = /^\*(?:\/(\d+))?$/.exec(m)
  if (every && h === '*') {
    const n = Number(every[1] ?? 1)
    return n > 0 && 60 % n === 0 ? n * MIN : null
  }
  if (!/^\d+$/.test(m)) return null
  return h === '*' ? HOUR : /^\d+$/.test(h) ? DAY : null
}

/** When a schedule fires in the window: worked out for an even cron, else the next times the
 * manager named. */
export function firesIn(s: Schedule, [from, to]: Window, now: number): number[] {
  const next = Date.parse(s.next_run_at)
  if (s.paused || !s.enabled || Number.isNaN(next)) return []
  const lo = Math.max(from, now)
  const period = periodOf(s.cron)
  if (period === null) {
    const named = s.upcoming_runs?.length ? s.upcoming_runs.map((t) => Date.parse(t)) : [next]
    return named.filter((t) => t >= lo && t <= to)
  }
  const out: number[] = []
  for (let t = next + Math.max(0, Math.ceil((lo - next) / period)) * period; t <= to; t += period) out.push(t)
  return out
}

/** Fire times put together as short runs are. */
export function groupTimes(times: number[], [from, to]: Window, width: number): number[][] {
  const x = (t: number) => ((t - from) / (to - from)) * width
  const cell = stepFor(to - from, width / CELL)
  const out: number[][] = []
  for (const t of times) {
    const open = out.at(-1)
    if (open && x(t) - x(open.at(-1)!) < 14 && floorTo(open[0], cell) === floorTo(t, cell)) open.push(t)
    else out.push([t])
  }
  return out
}
