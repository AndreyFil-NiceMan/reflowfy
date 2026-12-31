// The run timeline's arithmetic: the range in view, how far one may look, and how runs become
// bars, blocks, lanes and jobs over time. Nothing here draws or reads; times are epoch ms.
import type { Execution, Schedule } from '../api/types'
import { cronTimes } from './cron'
import { noJobs } from './noJobs'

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
export const DEFAULT_RANGE = { last: 6 * HOUR } satisfies Range

/** How much of a range that follows the clock lies ahead of it, for the scheduled runs. */
const AHEAD = 1 / 6
/** The closest zoom. */
export const SHORTEST = 2 * MIN
/** Zoomed in as far as it goes. */
export const isClosest = ([from, to]: Window) => to - from <= SHORTEST * 1.01
/** The furthest ahead a window may reach. */
const FURTHEST_AHEAD = 5 * DAY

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

/** The same range, but for what the arithmetic of a move rounds off. */
export const sameRange = (a: Range, b: Range) => ('last' in a ? 'last' in b && a.last === b.last : 'from' in b && Math.abs(a.from - b.from) < 1 && Math.abs(a.to - b.to) < 1)

/** The last time a Date can hold. */
export const LAST_DATE = 8.64e15

/** The range as the address keeps it (`?last=…`, `?from=…&to=…`), so Back returns to it. */
export function rangeFromSearch(q: URLSearchParams): Range {
  const last = Number(q.get('last'))
  if (last >= SHORTEST) return { last }
  const from = Number(q.get('from'))
  const to = Number(q.get('to'))
  return from > 0 && to <= LAST_DATE && to - from >= SHORTEST - 1 ? { from, to } : DEFAULT_RANGE
}

export function rangeToSearch(r: Range): Record<string, string> {
  if ('last' in r) return r.last === DEFAULT_RANGE.last ? {} : { last: String(r.last) }
  return { from: String(Math.round(r.from)), to: String(Math.round(r.to)) }
}

// ---- The axis ----------------------------------------------------------------------------------

const STEPS = [10_000, 30_000, MIN, 2 * MIN, 5 * MIN, 10 * MIN, 15 * MIN, 30 * MIN, HOUR, 2 * HOUR, 3 * HOUR, 6 * HOUR, 12 * HOUR, DAY, 2 * DAY, 5 * DAY, 10 * DAY, 30 * DAY]

/** The round step that cuts `span` into at most `most` parts. */
export const stepFor = (span: number, most: number) => STEPS.find((s) => span / s <= most) ?? Math.ceil(span / most / (30 * DAY)) * 30 * DAY

/** `t` down to a whole step of the reader's own clock. */
export function floorTo(t: number, step: number): number {
  const offset = new Date(t).getTimezoneOffset() * MIN
  const local = Math.floor((t - offset) / step) * step
  if (step <= HOUR) return local + offset
  // The clock may have been changed since then: that midnight has an offset of its own.
  const d = new Date(local)
  return new Date(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate(), d.getUTCHours(), d.getUTCMinutes(), d.getUTCSeconds(), d.getUTCMilliseconds()).getTime()
}

/** The step after the one that begins at `t`: a day the clock is changed on is not 24 hours long. */
export const nextStep = (t: number, step: number) => (step <= HOUR ? t + step : floorTo(t + step * 1.5, step))

export function ticks([from, to]: Window, step: number): number[] {
  const out: number[] = []
  for (let t = floorTo(from, step); t < to; t = nextStep(t, step)) if (t >= from) out.push(t)
  return out
}

// ---- Runs in a window ----------------------------------------------------------------------------

/** The times of a run, whether Postgres or the history holds it. */
type Times = Pick<Execution, 'created_at'> & Partial<Pick<Execution, 'started_at' | 'completed_at'>> & { idle_periods?: Pick<Execution['idle_periods'][number], 'ended_at' | 'reopened_at'>[] }

/** When a run began: its first move to running. One that has not begun, or whose row is from before
 * that was kept, counts from its creation. */
export const startedAt = (e: Times) => e.started_at ?? e.created_at

/** The times of each run, read from their text once: a move of the range asks for them many times over. */
const read = new WeakMap<Times, { began: string; start: number; completed: string | null | undefined; end: number; periods: Times['idle_periods']; idle: Window[] }>()
function timesOf(e: Times) {
  let t = read.get(e)
  const began = startedAt(e)
  if (t?.began !== began || t.completed !== e.completed_at || t.periods !== e.idle_periods) {
    t = {
      began,
      start: Date.parse(began),
      completed: e.completed_at,
      end: e.completed_at ? Date.parse(e.completed_at) : NaN,
      periods: e.idle_periods,
      idle: (e.idle_periods ?? []).map((p) => [Date.parse(p.ended_at), Date.parse(p.reopened_at)]),
    }
    read.set(e, t)
  }
  return t
}
export const startOf = (e: Times) => timesOf(e).start
/** An open run lasts until now. This computer's clock may be behind the manager's: never before it began. */
export const endOf = (e: Times, now: number) => {
  const { start, completed, end } = timesOf(e)
  return completed ? end : Math.max(now, start)
}
/** The times the run was at work: one, and one more for each retry that opened it again after it ended. */
export function partsOf(e: Times, now: number): Window[] {
  const { idle } = timesOf(e)
  const starts = [startOf(e), ...idle.map(([, reopened]) => reopened)]
  const ends = [...idle.map(([ended]) => ended), endOf(e, now)]
  // This computer's clock may be behind the manager's.
  return starts.map((start, i) => [start, Math.max(start, ends[i])])
}
/** How long the run was at work, from its start. The time it lay ended before a retry is not part of it. */
export const lengthOf = (e: Times, now: number) => partsOf(e, now).reduce((sum, [start, end]) => sum + end - start, 0)
/** When a retry last opened it again. */
export const reopenedAt = (e: Execution) => timesOf(e).idle.at(-1)?.[1] ?? null
export const isIn = (e: Execution, [from, to]: Window, now: number) => partsOf(e, now).some(([start, end]) => start <= to && end >= from)

interface Part {
  e: Execution
  start: number
  end: number
  last: boolean
  /** Which of its parts: 0 is the first run, then each retry. */
  nth: number
}
const partsOfAll = (runs: Execution[], now: number): Part[] => runs.flatMap((e) => partsOf(e, now).map(([start, end], nth, all) => ({ e, start, end, last: nth === all.length - 1, nth })))

/** The state a run is drawn as: one that is planning is under way, and one that got through all its
 * jobs with only some of them failed is partly failed. One that completed with no jobs is empty. */
export type Kind = 'completed' | 'empty' | 'running' | 'partial' | 'failed' | 'paused' | 'cancelled'
export const KINDS: Kind[] = ['completed', 'empty', 'running', 'partial', 'failed', 'paused', 'cancelled']
export function kindOf(e: Execution): Kind {
  if (e.state === 'pending') return 'running'
  if (e.state === 'completed' && noJobs(e) === 'none') return 'empty'
  const partly = e.state === 'failed' && e.jobs.failed > 0 && finished(e) > 0 && finished(e) + e.jobs.failed >= e.total_jobs
  return partly ? 'partial' : e.state
}

export interface Standing {
  kind: Kind
  /** Of the whole run. */
  total: number
  done: number
  failed: number
}
/** How the run stood when its `nth` part ended: the last, or one of which that was not kept, as it is now. */
export function stoodAt(e: Execution, nth: number): Standing {
  const { state, total_jobs, jobs_completed, jobs_failed } = e.idle_periods[nth] ?? NOT_KEPT
  if (state === null || total_jobs === null || jobs_completed === null || jobs_failed === null)
    // Of a plan that failed, the row counts no jobs.
    return { kind: kindOf(e), total: Math.max(e.total_jobs, Object.values(e.jobs).reduce((a, b) => a + b, 0)), done: finished(e), failed: e.jobs.failed }
  const jobs = { ...e.jobs, completed: jobs_completed, deduplicated: 0, failed: jobs_failed }
  return { kind: kindOf({ ...e, state, total_jobs, jobs }), total: total_jobs, done: jobs_completed, failed: jobs_failed }
}
const NOT_KEPT = { state: null, total_jobs: null, jobs_completed: null, jobs_failed: null }

/** The first run, or a retry: when it ran, the jobs it ran, and how those ended. */
export interface Go {
  start: number
  end: number
  jobs: number
  completed: number
  failed: number
  /** How the whole run stood after it. */
  stood: Standing
  /** What was retried; null: the first run. */
  asked: Execution['idle_periods'][number] | null
}
/** The first run and each retry of a run that was retried after it ended. None where the server did
 * not keep what a retry ran. */
export function goesOf(e: Execution, now: number): Go[] {
  const retries = e.idle_periods
  if (retries.length === 0 || retries.some((r) => r.state === null)) return []
  return partsOf(e, now).map(([start, end], nth) => {
    const stood = stoodAt(e, nth)
    if (nth === 0) return { start, end, jobs: stood.total, completed: stood.done, failed: stood.failed, stood, asked: null }
    const asked = retries[nth - 1]
    const before = stoodAt(e, nth - 1)
    // The jobs that hold failed records are new ones.
    const jobs = asked.jobs_requeued! + asked.jobs_running! + Math.max(0, stood.total - before.total)
    // The failed jobs it did not run stay failed.
    const failed = Math.max(0, stood.failed - (before.failed - asked.jobs_requeued!))
    return { start, end, jobs, completed: Math.max(0, stood.done - before.done), failed, stood, asked }
  })
}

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
  const inside = partsOf(e, now).reduce((sum, [start, end]) => sum + Math.max(0, Math.min(end, to) - Math.max(start, from)), 0)
  const share = inside / Math.max(lengthOf(e, now), 1)
  const whole = startOf(e) >= from && endOf(e, now) <= to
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
  const buckets: Bucket[] = []
  for (let t = first; t < to; t = nextStep(t, step)) buckets.push({ at: t, done: 0, failed: 0 })
  for (const { e, start, end, last } of partsOfAll(runs, now)) {
    const length = Math.max(lengthOf(e, now), 1)
    const instant = last && lengthOf(e, now) === 0
    // One before too: a longer day leaves the count of steps one ahead.
    for (let i = Math.max(0, Math.floor((start - first) / step) - 1); i < buckets.length && buckets[i].at < end + 1; i++) {
      const until = buckets[i + 1]?.at ?? nextStep(buckets[i].at, step)
      if (until <= start) continue
      const share = instant ? 1 : Math.max(0, Math.min(end, until) - Math.max(start, buckets[i].at)) / length
      buckets[i].done += finished(e) * share
      buckets[i].failed += e.jobs.failed * share
      if (end === start) break
    }
  }
  return buckets
}

const PACE = 5

/** Jobs a minute over the last five, or over as many as it has been at work: a run says when it
 * first started, not when it was resumed or retried, so five idle minutes stand for that. */
function recentRate(perMinute: number[], running: number): number {
  const recent = perMinute.slice(-PACE)
  const finished = recent.reduce((a, b) => a + b, 0)
  const idle = recent.findIndex((n) => n > 0)
  const before = perMinute.slice(0, perMinute.length - recent.length + idle).slice(-PACE)
  // A few jobs after a gap may as well be a slow run.
  const back = finished >= PACE && before.length === PACE && before.every((n) => n === 0)
  return finished / Math.min(back ? recent.length - idle : recent.length, running) || 0
}

/** When a running run ends if it goes on as it does: null while nothing says how fast that is. */
export function finishAt(e: Execution, now: number): number | null {
  const done = finished(e) + e.jobs.failed
  if (e.state !== 'running' || !e.plan_complete || done === 0) return null
  const running = Math.max(lengthOf(e, now) / MIN, 1 / 60)
  const perMinute = e.stats_read ? recentRate(e.rate_history, running) : 0
  // Nothing finished in the half hour the counts go back: it was paused, or has just been retried.
  if (e.stats_read && perMinute === 0 && running > 30) return null
  const average = done / running
  return now + (Math.max(0, e.total_jobs - done) / (perMinute || average)) * MIN
}

// ---- Rows of the timeline --------------------------------------------------------------------------

/** One bar: a run, one part of a run that was retried after it ended, or several runs too short to
 * be told apart at this zoom. */
export interface Item {
  runs: Execution[]
  /** The time it stands for. */
  from: number
  to: number
  /** It ends where its run does, or is at now: not a part from before a retry. */
  last: boolean
  /** For each of `runs`, how it stood at the end of the time the bar stands for. */
  stood: Standing[]
  /** Which part of its only run it is: 0 is the first run, then each retry. Null: several of them. */
  nth: number | null
  left: number
  width: number
  lane: number
}

const MOST_LANES = 4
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
  // A run is in order by its start, but the part after a retry comes later than runs in between.
  const parts = partsOfAll(runs, now)
    .filter((p) => p.start <= to && p.end >= from)
    .toSorted((a, b) => a.start - b.start)
  const short = (p: Part) => (!p.last || Boolean(p.e.completed_at)) && x(p.end) - x(p.start) < NARROW
  const crowded = parts.filter(short).length > width / 10

  const cells: { parts: Part[]; at: number | null }[] = []
  for (const p of parts) {
    const at = short(p) ? floorTo(p.start, cell) : null
    const open = cells.at(-1)
    if (open && at !== null && open.at === at) open.parts.push(p)
    else cells.push({ parts: [p], at })
  }
  const drawn = cells.flatMap((c) => (crowded || c.parts.length > fit ? [c.parts] : c.parts.map((p) => [p])))

  const lanes: { until: number; bars: (Omit<Item, 'width' | 'lane'> & { right: number; least: number })[] }[] = []
  for (const pieces of drawn) {
    // Of a run with several parts here, the last one.
    const latest = new Map(pieces.map((p) => [p.e, p.nth]))
    const together = [...latest.keys()]
    const stood = [...latest].map(([e, nth]) => stoodAt(e, nth))
    const { start } = pieces[0]
    const until = Math.max(...pieces.map((p) => p.end))
    let lane = lanes.find((l) => l.until <= start)
    if (!lane) lanes.push((lane = { until, bars: [] }))
    lane.until = until
    const least = together.length > 1 ? LEAST_BLOCK : LEAST
    const before = lane.bars.at(-1)
    const left = Math.max(x(start), before ? before.right + GAP : 0)
    lane.bars.push({ runs: together, from: start, to: until, last: pieces.some((p) => p.last), stood, nth: pieces.length === 1 ? pieces[0].nth : null, left, right: Math.max(x(until), left + least), least })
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
  const items = lanes.flatMap(({ bars }, n) => bars.map(({ right, least: _, ...b }) => ({ ...b, width: right - b.left, lane: Math.min(n, MOST_LANES - 1) })))
  return { items: items.toSorted((a, b) => a.from - b.from), lanes: Math.min(Math.max(lanes.length, 1), MOST_LANES) }
}

const STRIP = ['empty', 'cancelled', 'completed', 'paused', 'running', 'partial', 'failed'] as const

/** The runs of many pipelines as one thin strip: when any ran, per state, the failed ones on top. */
export function stripOf(runs: Execution[], [from, to]: Window, width: number, now: number): { kind: Kind; left: number; width: number }[] {
  const x = (t: number) => ((Math.min(Math.max(t, from), to) - from) / (to - from)) * width
  return STRIP.flatMap((kind) => {
    const parts: { kind: Kind; left: number; width: number }[] = []
    const inView = partsOfAll(runs, now).filter((p) => stoodAt(p.e, p.nth).kind === kind && p.start <= to && p.end >= from)
    for (const p of inView.toSorted((a, b) => a.start - b.start)) {
      const left = x(p.start)
      const right = Math.max(x(p.end), left + 4)
      const open = parts.at(-1)
      if (open && left <= open.left + open.width + 1) open.width = Math.max(open.width, right - open.left)
      else parts.push({ kind, left, width: right - left })
    }
    return parts
  })
}

/** When a schedule fires in the window: worked out from its cron, or, for a cron only the manager
 * can read, the next times it named. */
export function firesIn(s: Schedule, [from, to]: Window, now: number): number[] {
  const next = Date.parse(s.next_run_at)
  if (s.paused || !s.enabled || Number.isNaN(next)) return []
  const inView = (t: number) => t >= Math.max(from, now) && t <= to
  const times = cronTimes(s.cron, s.timezone, Math.max(from, now, next), to)
  // The next run can be off the cron: a schedule that moved to another time zone keeps its old
  // time once, when that comes first.
  if (times) return inView(next) && times[0] !== next ? [next, ...times] : times
  const named = s.upcoming_runs?.length ? s.upcoming_runs.map((t) => Date.parse(t)) : [next]
  return named.filter(inView)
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
