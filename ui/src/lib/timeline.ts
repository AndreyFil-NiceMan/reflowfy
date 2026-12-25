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

export const added = (a: Totals, b: Totals): Totals => ({ done: a.done + b.done, failed: a.failed + b.failed, records: a.records + b.records })

export function totalsOf(runs: Execution[], window: Window, now: number): Totals {
  return runs.reduce((sum, e) => added(sum, jobsIn(e, window, now)), NOTHING)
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
/** The least width of a run, and of a block with the number of its runs in it. */
const LEAST = 7
const LEAST_BLOCK = 20
const GAP = 1.5
/** Short runs that do not fit side by side are put together per this many pixels, so a block says
 * when as well as how many. */
const CELL = 26

/** The runs of one pipeline (oldest first) as bars over `width` pixels. No bar covers another: runs
 * that overlap in time go on lanes of their own, and a short run, drawn wider than it lasted, moves
 * its neighbour aside. */
export function layOut(runs: Execution[], [from, to]: Window, width: number, now: number): { items: Item[]; lanes: number } {
  const x = (t: number) => ((Math.min(Math.max(t, from), to) - from) / (to - from)) * width
  const cell = stepFor(to - from, width / CELL)
  const fit = Math.floor((cell / (to - from)) * width / (LEAST + GAP))
  const short = (e: Execution) => Boolean(e.completed_at) && x(endOf(e, now)) - x(startOf(e)) < NARROW
  const crowded = runs.filter(short).length > width / 10

  const cells: { runs: Execution[]; at: number | null }[] = []
  for (const e of runs) {
    const at = short(e) ? floorTo(startOf(e), cell) : null
    const open = cells.at(-1)
    if (open && at !== null && open.at === at) open.runs.push(e)
    else cells.push({ runs: [e], at })
  }
  const drawn = cells.flatMap((c) => (crowded || c.runs.length > fit ? [c.runs] : c.runs.map((e) => [e])))

  const lanes: { until: number; bars: { runs: Execution[]; left: number; right: number; least: number }[] }[] = []
  for (const together of drawn) {
    const start = startOf(together[0])
    const until = Math.max(...together.map((e) => endOf(e, now)))
    let lane = lanes.find((l) => l.until <= start)
    if (!lane) lanes.push((lane = { until, bars: [] }))
    lane.until = until
    const least = together.length > 1 ? LEAST_BLOCK : LEAST
    const before = lane.bars.at(-1)
    const left = Math.max(x(start), before ? before.right + GAP : 0)
    lane.bars.push({ runs: together, left, right: Math.max(x(until), left + least), least })
  }
  // Nothing that has begun may reach past now: what does goes back, and moves those before it.
  for (const { bars } of lanes) {
    let edge = x(now)
    for (const b of bars.toReversed()) {
      b.right = Math.min(b.right, edge)
      b.left = Math.max(0, Math.min(b.left, b.right - b.least))
      edge = b.left - GAP
    }
  }
  const items = lanes.flatMap(({ bars }, n) => bars.map((b) => ({ runs: b.runs, left: b.left, width: b.right - b.left, lane: Math.min(n, MOST_LANES - 1) })))
  return { items: items.toSorted((a, b) => startOf(a.runs[0]) - startOf(b.runs[0])), lanes: Math.min(Math.max(lanes.length, 1), MOST_LANES) }
}

const STRIP = ['cancelled', 'completed', 'paused', 'running', 'failed'] as const

/** The runs of many pipelines as one thin strip: when any ran, per state, the failed ones on top. */
export function stripOf(runs: Execution[], [from, to]: Window, width: number, now: number): { kind: Kind; left: number; width: number }[] {
  const x = (t: number) => ((Math.min(Math.max(t, from), to) - from) / (to - from)) * width
  return STRIP.flatMap((kind) => {
    const parts: { kind: Kind; left: number; width: number }[] = []
    for (const e of runs.filter((r) => kindOf(r) === kind).toSorted((a, b) => startOf(a) - startOf(b))) {
      const left = x(startOf(e))
      const right = Math.max(x(endOf(e, now)), left + 4)
      const open = parts.at(-1)
      if (open && left <= open.left + open.width + 1) open.width = Math.max(open.width, right - open.left)
      else parts.push({ kind, left, width: right - left })
    }
    return parts
  })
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
