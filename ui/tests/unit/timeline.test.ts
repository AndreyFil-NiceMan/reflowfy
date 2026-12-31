import { afterEach, describe, expect, it } from 'vitest'
import { EXECUTIONS, SCHEDULES } from '../../src/api/mockData'
import type { Execution, IdlePeriod, Schedule } from '../../src/api/types'
import {
  DAY,
  DEFAULT_RANGE,
  HOUR,
  MIN,
  SHORTEST,
  clampWindow,
  finishAt,
  firesIn,
  floorTo,
  goesOf,
  groupTimes,
  isIn,
  jobsIn,
  kindOf,
  jobsOverTime,
  layOut,
  lengthOf,
  reopenedAt,
  stoodAt,
  rangeFromSearch,
  rangeToSearch,
  startOf,
  startedAt,
  stepFor,
  stripOf,
  successRate,
  ticks,
  totalsOf,
  windowOf,
  zoomed,
} from '../../src/lib/timeline'

const NOW = Date.parse('2026-12-17T12:00:00Z')
const iso = (t: number) => new Date(t).toISOString()
/** A retry from before its counts were kept, unless `over` says them. */
const lay = (ended: number, reopened: number, over: Partial<IdlePeriod> = {}): IdlePeriod => ({
  ended_at: iso(ended),
  reopened_at: iso(reopened),
  state: null,
  total_jobs: null,
  jobs_completed: null,
  jobs_failed: null,
  jobs_running: null,
  jobs_requeued: null,
  records_requeued: null,
  error_type: null,
  ...over,
})
const NO_JOBS = { pending: 0, dispatched: 0, running: 0, completed: 0, failed: 0, deduplicated: 0, cancelled: 0 }

const run = (from: number, to: number | null, over: Partial<Execution> = {}): Execution => ({
  ...EXECUTIONS[0],
  execution_id: `r${from}`,
  state: to === null ? 'running' : 'completed',
  created_at: iso(from),
  started_at: iso(from),
  completed_at: to === null ? null : iso(to),
  plan_complete: true,
  stats_read: false,
  rate_history: [],
  total_jobs: 100,
  jobs: { ...NO_JOBS, completed: 100 },
  records_out: 1000,
  ...over,
})
const schedule = (over: Partial<Schedule>): Schedule => ({ ...SCHEDULES[0], enabled: true, paused: false, next_run_at: iso(NOW + 5 * MIN), upcoming_runs: undefined, ...over })

describe('the range', () => {
  it('follows the clock with room for what is scheduled, or stands still', () => {
    expect(windowOf({ last: 6 * HOUR }, NOW)).toEqual([NOW - 6 * HOUR, NOW + HOUR])
    expect(windowOf({ from: 1, to: 2 }, NOW)).toEqual([1, 2])
  })

  it('stays within what can be shown', () => {
    expect(clampWindow([NOW - 30 * HOUR, NOW - 28 * HOUR], NOW, DAY)).toEqual([NOW - DAY, NOW - 22 * HOUR])
    expect(clampWindow([NOW + 9 * HOUR, NOW + 10 * HOUR], NOW, DAY)).toEqual([NOW + 3 * HOUR, NOW + 4 * HOUR])
    const [a, b] = clampWindow([NOW - 1000, NOW], NOW, DAY)
    expect(b - a).toBe(SHORTEST)
    expect(clampWindow([-Infinity, Infinity], NOW, 30 * DAY)).toEqual([NOW - 30 * DAY, NOW + 5 * DAY])
  })

  it('zooms around a point that stays where it is', () => {
    expect(zoomed([0, 100], 0.5, 20)).toEqual([10, 60])
    expect(zoomed([10, 60], 2, 20)).toEqual([0, 100])
  })

  it('goes through the address and back', () => {
    for (const range of [DEFAULT_RANGE, { last: DAY }, { from: NOW - HOUR, to: NOW }]) expect(rangeFromSearch(new URLSearchParams(rangeToSearch(range)))).toEqual(range)
    expect(rangeToSearch(DEFAULT_RANGE)).toEqual({})
    for (const bad of ['last=x', 'last=5', 'from=9&to=3', 'from=abc', 'last=-1', 'from=1e20&to=2e20']) expect(rangeFromSearch(new URLSearchParams(bad))).toEqual(DEFAULT_RANGE)
  })
})

describe('the axis', () => {
  it('cuts a span into round steps of the reader’s clock', () => {
    expect(stepFor(6 * HOUR, 8)).toBe(HOUR)
    expect(stepFor(100 * DAY, 12)).toBe(10 * DAY)
    expect(stepFor(400 * DAY, 3)).toBe(150 * DAY)
    expect(ticks([NOW - 90 * MIN, NOW], HOUR).map((t) => new Date(t).getMinutes())).toEqual([0])
    const midnight = floorTo(NOW, DAY)
    expect(new Date(midnight).getHours()).toBe(0)
  })

  it('never has more parts than fit, however long the range', () => {
    for (const span of [90, 180, 365, 2000]) expect(ticks([NOW - span * DAY, NOW], stepFor(span * DAY, 12)).length).toBeLessThanOrEqual(13)
  })

  describe('over a change of the clock', () => {
    const { TZ } = process.env
    afterEach(() => {
      if (TZ === undefined) delete process.env.TZ
      else process.env.TZ = TZ
    })

    it.each([
      ['America/New_York', '2026-11-01'],
      ['Europe/Berlin', '2026-10-25'],
      ['Europe/Berlin', '2026-03-29'],
    ])('keeps to round times and whole days: %s, %s', (zone, day) => {
      process.env.TZ = zone
      const change = Date.parse(`${day}T12:00:00Z`)
      const view: [number, number] = [change - 3 * DAY, change + 3 * DAY]
      const days = ticks(view, DAY)
      expect(days.map((t) => new Date(t).getHours())).toEqual([0, 0, 0, 0, 0, 0])
      expect(new Set(days.map((t) => new Date(t).getDate())).size).toBe(6)
      expect(ticks(view, 6 * HOUR).every((t) => new Date(t).getHours() % 6 === 0)).toBe(true)
      // Each run is in the bucket of its own day.
      const buckets = jobsOverTime(days.map((t) => run(t, t)), view, DAY, NOW)
      expect(buckets.map((b) => b.done)).toEqual([0, 100, 100, 100, 100, 100, 100])
    })
  })
})

describe('jobs in a window', () => {
  const e = run(NOW - 2 * HOUR, NOW - HOUR, { jobs: { ...NO_JOBS, completed: 60, deduplicated: 20, failed: 20 } })

  it('counts a run whole inside it, and by its share across an edge', () => {
    expect(jobsIn(e, [NOW - 3 * HOUR, NOW], NOW)).toEqual({ done: 80, failed: 20, records: 1000 })
    expect(jobsIn(e, [NOW - 90 * MIN, NOW], NOW)).toEqual({ done: 40, failed: 10, records: 500 })
    expect(jobsIn(e, [NOW - 30 * MIN, NOW], NOW)).toEqual({ done: 0, failed: 0, records: 0 })
    const total = totalsOf([e, run(NOW - HOUR, NOW)], [NOW - 3 * HOUR, NOW], NOW)
    expect(total).toEqual({ done: 180, failed: 20, records: 2000 })
    expect(successRate(total)).toBe(0.9)
    expect(successRate({ done: 0, failed: 0, records: 0 })).toBeNull()
  })

  it('spreads a run over the buckets it ran in, and loses none of its jobs', () => {
    const buckets = jobsOverTime([e, run(NOW - 30 * MIN, NOW - 30 * MIN)], [NOW - 3 * HOUR, NOW], 30 * MIN, NOW)
    expect(buckets.map((b) => b.done)).toEqual([0, 0, 40, 40, 0, 100])
    expect(buckets.map((b) => b.failed)).toEqual([0, 0, 10, 10, 0, 0])
  })
})

describe('kindOf', () => {
  const ended = (state: Execution['state'], jobs: Partial<Execution['jobs']>) => kindOf(run(NOW - HOUR, NOW, { state, total_jobs: 1000, jobs: { ...NO_JOBS, ...jobs } }))

  it('is partly failed when all jobs ended and some went well', () => {
    expect(ended('failed', { completed: 996, failed: 4 })).toBe('partial')
    expect(ended('failed', { deduplicated: 1, failed: 999 })).toBe('partial')
  })

  it('is failed when no job went well, none failed, or some never ran', () => {
    expect(ended('failed', { failed: 1000 })).toBe('failed')
    expect(ended('failed', { completed: 1000 })).toBe('failed')
    expect(ended('failed', { completed: 500, failed: 4, cancelled: 496 })).toBe('failed')
  })

  it('is empty when it completed with no jobs, and only then', () => {
    const none = { total_jobs: 0, jobs: NO_JOBS }
    expect(kindOf(run(NOW - HOUR, NOW, none))).toBe('empty')
    expect(kindOf(run(NOW - HOUR, NOW, { ...none, state: 'failed', plan_complete: false }))).toBe('failed')
    expect(kindOf(run(NOW - HOUR, null, { ...none, plan_complete: false }))).toBe('running')
  })

  it('is the state of any other run', () => {
    expect(ended('running', { completed: 996, failed: 4 })).toBe('running')
    expect(ended('pending', {})).toBe('running')
  })
})

describe('a run retried a day after it ended', () => {
  // Ten minutes, a day of nothing, then five more.
  const first = NOW - DAY - 15 * MIN
  const again = NOW - 5 * MIN
  const retried = (to: number | null, over: Partial<Execution> = {}) => run(first, to, { idle_periods: [lay(first + 10 * MIN, again)], ...over })
  const view: [number, number] = [NOW - 2 * DAY, NOW]

  it('took the time it was at work, not the day between', () => {
    expect(lengthOf(retried(NOW), NOW)).toBe(15 * MIN)
    expect(lengthOf(retried(null), NOW + MIN)).toBe(16 * MIN)
    // It waited a minute before it began.
    expect(lengthOf(retried(NOW, { started_at: iso(first + MIN) }), NOW)).toBe(14 * MIN)
    // A clock behind the manager's.
    expect(lengthOf(retried(null), again - HOUR)).toBe(10 * MIN)
    expect(reopenedAt(retried(NOW))).toBe(again)
    expect(reopenedAt(run(first, NOW))).toBeNull()
  })

  it('has a bar for each time it ran, and leaves the lane free between them', () => {
    const between = run(NOW - 12 * HOUR, NOW - 6 * HOUR)
    const { items, lanes } = layOut([retried(null), between], view, 4800, NOW)
    expect(lanes).toBe(1)
    expect(items.map((i) => [i.runs[0].execution_id, i.from, i.to, i.last])).toEqual([
      [`r${first}`, first, first + 10 * MIN, false],
      [between.execution_id, NOW - 12 * HOUR, NOW - 6 * HOUR, true],
      [`r${first}`, again, NOW, true],
    ])
    expect(items[0].width).toBeLessThan(20)
    // Only the part in view is drawn.
    expect(layOut([retried(null)], [NOW - HOUR, NOW], 600, NOW).items).toHaveLength(1)
  })

  it('is one run where its parts are too close to be told apart', () => {
    const soon = run(NOW - DAY, NOW - DAY + 4000, { idle_periods: [lay(NOW - DAY + 1000, NOW - DAY + 3000)] })
    const others = Array.from({ length: 5 }, (_, i) => run(NOW - DAY + 10_000 + i, NOW - DAY + 11_000))
    expect(layOut([soon, ...others], view, 600, NOW).items.map((i) => i.runs.length)).toEqual([6])
  })

  it('is not in a range that lies between its parts', () => {
    expect(isIn(retried(NOW), [NOW - 5 * HOUR, NOW - 4 * HOUR], NOW)).toBe(false)
    expect(isIn(retried(NOW), [NOW - HOUR, NOW], NOW)).toBe(true)
    expect(isIn(retried(NOW), [first, first + MIN], NOW)).toBe(true)
  })

  it('finished its jobs while it ran', () => {
    expect(jobsIn(retried(NOW), [NOW - 5 * HOUR, NOW - 4 * HOUR], NOW).done).toBe(0)
    expect(jobsIn(retried(NOW), [NOW - HOUR, NOW], NOW).done).toBe(33)
    const buckets = jobsOverTime([retried(NOW)], view, HOUR, NOW).filter((b) => b.done > 0)
    expect(buckets.map((b) => Math.round(b.done))).toEqual([67, 33])
  })

  it('is two marks in the strip of a closed folder', () => {
    expect(stripOf([retried(NOW)], view, 600, NOW)).toHaveLength(2)
  })

  /** Retried when it had ended so, with this put in the queue. */
  const found = (ended: number, reopened: number, state: IdlePeriod['state'], total_jobs: number, jobs_completed: number, jobs_failed: number, jobs_requeued: number, records_requeued = 0) =>
    lay(ended, reopened, { state, total_jobs, jobs_completed, jobs_failed, jobs_running: 0, jobs_requeued, records_requeued })

  it('says what the first run and each retry ran, and how that ended', () => {
    const e = run(first, NOW, {
      state: 'failed',
      total_jobs: 206,
      jobs: { ...NO_JOBS, completed: 194, failed: 12 },
      // 5 of the 12 failed jobs, then 6 new jobs with failed records and one failed job.
      idle_periods: [found(first + 10 * MIN, first + HOUR, 'failed', 200, 188, 12, 5), found(first + 2 * HOUR, again, 'failed', 200, 191, 9, 1, 20)],
    })
    const told = (x: Execution) => goesOf(x, NOW).map((g) => [g.jobs, g.completed, g.failed])
    expect(goesOf(e, NOW).map((g) => [g.start, g.end])).toEqual([[first, first + 10 * MIN], [first + HOUR, first + 2 * HOUR], [again, NOW]])
    expect(told(e)).toEqual([[200, 188, 12], [5, 3, 2], [7, 3, 4]])
    // Still running: what has ended so far.
    expect(told({ ...e, state: 'running', completed_at: null, jobs: { ...NO_JOBS, completed: 192, failed: 8 } }).at(-1)).toEqual([7, 1, 0])
    // Cancelled with 5 still running: they end while the 2 failed ones run again.
    const cancelled = found(first + MIN, again, 'cancelled', 100, 10, 2, 2)
    expect(told({ ...e, total_jobs: 100, jobs: { ...NO_JOBS, completed: 16, failed: 1, cancelled: 83 }, idle_periods: [{ ...cancelled, jobs_running: 5 }] })).toEqual([[100, 10, 2], [7, 6, 1]])
    // The row of a plan that failed counts no jobs but the new one.
    expect(told({ ...e, total_jobs: 1, jobs: { ...NO_JOBS, completed: 8 }, idle_periods: [found(first + MIN, again, 'failed', 7, 7, 0, 0, 1)] }).at(-1)).toEqual([1, 1, 0])
    const well = { ...e, state: 'completed' as const, jobs: { ...NO_JOBS, completed: 206 } }
    expect(stripOf([well], view, 600, NOW).map((s) => s.kind)).toEqual(['completed', 'partial', 'partial'])
  })

  it('stood after the first run as that ended', () => {
    const stood = (...how: Parameters<typeof found> extends [number, number, ...infer Rest] ? Rest : never) => stoodAt(run(first, NOW, { idle_periods: [found(first + MIN, again, ...how)] }), 0)
    expect(stood('failed', 3, 0, 3, 3).kind).toBe('failed')
    expect(stood('failed', 7, 4, 3, 3)).toEqual({ kind: 'partial', total: 7, done: 4, failed: 3 })
    // Not all of its jobs ran: it failed as a whole.
    expect(stood('failed', 100, 4, 3, 3).kind).toBe('failed')
    expect(stood('completed', 7, 7, 0, 0, 1).kind).toBe('completed')
    expect(stood('cancelled', 100, 5, 0, 0, 1).kind).toBe('cancelled')
    // Retried before that was kept: drawn as the run is now, and nothing is made up.
    expect(stoodAt(retried(NOW), 0).kind).toBe(kindOf(retried(NOW)))
    expect(goesOf(retried(NOW), NOW)).toEqual([])
    expect(goesOf(run(first, NOW), NOW)).toEqual([])
  })

  it('is drawn in a block, or as one bar for several of its parts, as it stood then', () => {
    const nights = Array.from({ length: 12 }, (_, n) => run(first + n * MIN, NOW, { idle_periods: [found(first + (n + 1) * MIN, again + n * 1000, 'failed', 9, 6, 3, 3)] }))
    const kinds = (runs: Execution[], v: [number, number], width: number) => layOut(runs, v, width, NOW).items.map((i) => [i.runs.length, i.nth, ...new Set(i.stood.map((s) => s.kind))])
    expect(kinds(nights, [first - HOUR, first + 5 * HOUR], 60)).toEqual([[12, null, 'partial']])
    // Too close to tell its parts apart: the last of them says how it is.
    const often = run(first, first + 9 * MIN, { idle_periods: [1, 3, 5, 7].map((n) => found(first + n * MIN, first + (n + 1) * MIN, 'failed', 9, n, 9 - n, 2)) })
    expect(kinds([often], [NOW - 30 * DAY, NOW], 40)).toEqual([[1, null, 'completed']])
  })

  it('is expected to finish by the time it was at work', () => {
    expect(finishAt(retried(null, { jobs: { ...NO_JOBS, completed: 50 } }), NOW)).toBe(NOW + 15 * MIN)
  })
})

describe('finishAt', () => {
  const half = (over: Partial<Execution> = {}) => run(NOW - 10 * MIN, null, { jobs: { ...NO_JOBS, completed: 50 }, ...over })

  it('goes on at the recent rate, else at the average', () => {
    expect(finishAt(half(), NOW)).toBe(NOW + 10 * MIN)
    expect(finishAt(half({ stats_read: true, rate_history: [0, 0, 25, 25, 25, 25, 25] }), NOW)).toBe(NOW + 2 * MIN)
    expect(finishAt(half({ stats_read: true, rate_history: [0, 0] }), NOW)).toBe(NOW + 10 * MIN)
  })

  /** The half hour that `/stats` gives, ending in these minutes. */
  const minutes = (...last: number[]) => ({ stats_read: true, rate_history: [...Array(30 - last.length).fill(0), ...last] })

  it('counts only the minutes a young run has had', () => {
    const young = run(NOW - 1.5 * MIN, null, { jobs: { ...NO_JOBS, completed: 30 }, total_jobs: 90, ...minutes(10, 20) })
    expect(finishAt(young, NOW)).toBe(NOW + 3 * MIN)
  })

  it('counts from when a run came back, after a pause or for a retry', () => {
    const old = (over: Partial<Execution>) => run(NOW - 5 * HOUR, null, { jobs: { ...NO_JOBS, completed: 60 }, ...over })
    expect(finishAt(old(minutes(20, 20)), NOW)).toBe(NOW + 2 * MIN)
    // One job after a gap: as well a slow run.
    expect(finishAt(old(minutes(1)), NOW)).toBe(NOW + 200 * MIN)
    // None yet: nothing says how fast it goes now.
    expect(finishAt(old(minutes()), NOW)).toBeNull()
  })

  it('says nothing of a run that is paused, planning, or has finished no job', () => {
    for (const over of [{ state: 'paused' }, { plan_complete: false }, { jobs: NO_JOBS }] as Partial<Execution>[]) expect(finishAt(half(over), NOW)).toBeNull()
  })
})

describe('layOut', () => {
  const view: [number, number] = [NOW - 6 * HOUR, NOW]

  it('gives runs that overlap lanes of their own', () => {
    const { items, lanes } = layOut([run(NOW - 5 * HOUR, NOW - 3 * HOUR), run(NOW - 4 * HOUR, NOW - 2 * HOUR), run(NOW - 2 * HOUR, null)], view, 600, NOW)
    expect(items.map((i) => i.lane)).toEqual([0, 1, 0])
    expect(lanes).toBe(2)
    expect(items[0]).toMatchObject({ left: 100, width: 200 })
    expect(items[2].left + items[2].width).toBe(600)
  })

  it('puts short runs beside each other together, and never a running one', () => {
    const each = Array.from({ length: 6 }, (_, i) => run(NOW - 60 * MIN + i * MIN, NOW - 60 * MIN + i * MIN + 1000))
    const { items } = layOut([...each, run(NOW - 1000, null)], view, 600, NOW)
    expect(items.map((i) => i.runs.length)).toEqual([6, 1])
    // Wide enough to click, and still not past now.
    expect(items[1]).toMatchObject({ left: 593, width: 7 })
  })

  const ends = (i: { left: number; width: number }) => i.left + i.width

  it.each([
    ['an hour ago', NOW - HOUR, 20_000],
    ['just now', NOW - 50_000, 20_000],
    ['at the start of the range', NOW - 6 * HOUR, 20_000],
    ['on both sides of a step of the axis', NOW - 2 * HOUR - 20_000, 20_000],
  ])('shows each of a few short runs, none under another: %s', (_, first, apart) => {
    const three = [0, 1, 2].map((n) => run(first + n * apart, first + n * apart + 2000, { state: n === 1 ? 'completed' : 'failed' }))
    for (const width of [600, 1100]) {
      const { items, lanes } = layOut(three, view, width, NOW)
      expect(items.map((i) => i.runs.map((e) => e.state))).toEqual([['failed'], ['completed'], ['failed']])
      expect(lanes).toBe(1)
      expect(items[1].left).toBeGreaterThan(ends(items[0]))
      expect(items[2].left).toBeGreaterThan(ends(items[1]))
      expect(items[0].left).toBeGreaterThanOrEqual(0)
      expect(ends(items[2])).toBeLessThanOrEqual(width)
    }
  })

  it('keeps a long run and the short ones around it apart', () => {
    const runs = [run(NOW - 3 * HOUR, NOW - 3 * HOUR + 1000), run(NOW - 3 * HOUR + 2000, NOW - 2 * HOUR), run(NOW - 2 * HOUR + 1000, NOW - 2 * HOUR + 2000)]
    const { items } = layOut(runs, view, 600, NOW)
    expect(items).toHaveLength(3)
    expect(items[1].left).toBeGreaterThan(ends(items[0]))
    expect(items[2].left).toBeGreaterThan(ends(items[1]))
    expect(ends(items[1])).toBeCloseTo(400, 0)
  })

  it('has at most four lanes', () => {
    const { items, lanes } = layOut(Array.from({ length: 9 }, (_, i) => run(NOW - 5 * HOUR + i, null)), view, 600, NOW)
    expect(lanes).toBe(4)
    expect(Math.max(...items.map((i) => i.lane))).toBe(3)
  })
})

describe('stripOf', () => {
  it('joins the runs of a state that touch, and draws the failed ones last', () => {
    const runs = [run(NOW - 5 * HOUR, NOW - 4 * HOUR, { state: 'failed' }), run(NOW - 6 * HOUR, NOW - 3 * HOUR), run(NOW - 4 * HOUR, NOW - 2 * HOUR), run(NOW - HOUR, NOW - HOUR + 1000)]
    expect(stripOf(runs, [NOW - 6 * HOUR, NOW], 600, NOW)).toEqual([
      { kind: 'completed', left: 0, width: 400 },
      { kind: 'completed', left: 500, width: 4 },
      { kind: 'failed', left: 100, width: 100 },
    ])
  })
})

describe('firesIn', () => {
  const day: [number, number] = [NOW - DAY, NOW + DAY]

  it('works out a cron, however far ahead', () => {
    expect(firesIn(schedule({ cron: '*/5 * * * *' }), day, NOW)).toHaveLength(12 * 24)
    expect(firesIn(schedule({ cron: '* * * * *' }), [NOW, NOW + 10 * MIN], NOW)).toHaveLength(6)
    expect(firesIn(schedule({ cron: '5 * * * *' }), day, NOW)).toHaveLength(24)
    expect(firesIn(schedule({ cron: '5 12 * * *', timezone: 'UTC' }), [NOW, NOW + 3 * DAY], NOW)).toHaveLength(3)
    expect(firesIn(schedule({ cron: '5 * * * *' }), [NOW + 2 * HOUR, NOW + 4 * HOUR], NOW)[0]).toBe(NOW + 2 * HOUR + 5 * MIN)
  })

  it('shows the next run of a schedule that moved to another time zone, still at its old time', () => {
    // 06:00 in UTC until the upgrade, in Israel (04:00 UTC) from then on.
    const moved = schedule({ cron: '0 6 * * *', timezone: 'Asia/Jerusalem', next_run_at: '2026-12-18T06:00:00Z' })
    expect(firesIn(moved, [NOW, NOW + 2 * DAY], NOW).map((t) => new Date(t).toISOString())).toEqual(['2026-12-18T06:00:00.000Z', '2026-12-19T04:00:00.000Z'])
    expect(firesIn(moved, [NOW + DAY, NOW + 2 * DAY], NOW)).toHaveLength(1)
  })

  it('goes on past the twenty times the manager names', () => {
    const upcoming_runs = Array.from({ length: 20 }, (_, i) => iso(NOW + (i + 1) * 2 * MIN))
    // A Thursday noon to Friday noon, and a weekend with none.
    const s = schedule({ cron: '*/2 * * * 1-5', next_run_at: upcoming_runs[0], upcoming_runs })
    expect(firesIn(s, day, NOW)).toHaveLength(30 * 24)
    expect(firesIn(s, [NOW + 2 * DAY, NOW + 3 * DAY], NOW)).toEqual([])
  })

  it('takes the times the manager named for a cron only it can read', () => {
    const named = [NOW + HOUR, NOW + 2 * HOUR, NOW + 3 * DAY].map(iso)
    for (const cron of ['0 9 * * 5#2', '0 0 l * *', '0 0 15w * *', 'odd']) {
      expect(firesIn(schedule({ cron, upcoming_runs: named }), day, NOW)).toEqual([NOW + HOUR, NOW + 2 * HOUR])
      expect(firesIn(schedule({ cron }), day, NOW)).toEqual([NOW + 5 * MIN])
    }
  })

  it('is none while the schedule is paused, gone from the code, or has no next time', () => {
    for (const over of [{ paused: true }, { enabled: false }, { next_run_at: '' }]) expect(firesIn(schedule(over), day, NOW)).toEqual([])
  })

  it('groups times that would touch', () => {
    const times = Array.from({ length: 24 }, (_, i) => NOW + i * 5 * MIN)
    const groups = groupTimes(times, [NOW, NOW + 24 * HOUR], 600)
    expect(groups.flat()).toEqual(times)
    expect(groups.length).toBeLessThan(5)
    expect(groupTimes(times, [NOW, NOW + 2 * HOUR], 900)).toHaveLength(24)
  })
})

describe('the times of a run', () => {
  it('count from its first move to running, or from its creation while there is none', () => {
    const e = run(NOW - 20 * MIN, NOW - 9 * MIN, { started_at: iso(NOW - 10 * MIN) })
    expect([startedAt(e), startOf(e), lengthOf(e, NOW)]).toEqual([iso(NOW - 10 * MIN), NOW - 10 * MIN, MIN])
    const waiting = run(NOW - 20 * MIN, null, { state: 'pending', started_at: null })
    expect([startedAt(waiting), lengthOf(waiting, NOW)]).toEqual([iso(NOW - 20 * MIN), 20 * MIN])
    // By a clock that is behind the manager's.
    expect(lengthOf(run(NOW + MIN, null), NOW)).toBe(0)
  })
})
