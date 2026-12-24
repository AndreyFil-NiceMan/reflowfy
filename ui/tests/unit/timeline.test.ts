import { describe, expect, it } from 'vitest'
import { EXECUTIONS, SCHEDULES } from '../../src/api/mockData'
import { without } from '../../src/api/runs'
import type { ErrorRow } from '../../src/api/analytics'
import type { Execution, Schedule } from '../../src/api/types'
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
  groupTimes,
  jobsIn,
  jobsOverTime,
  layOut,
  rangeFromSearch,
  rangeToSearch,
  stepFor,
  successRate,
  ticks,
  totalsOf,
  windowOf,
  zoomed,
} from '../../src/lib/timeline'

const NOW = Date.parse('2026-12-17T12:00:00Z')
const iso = (t: number) => new Date(t).toISOString()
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
    for (const bad of ['last=x', 'last=5', 'from=9&to=3', 'from=abc', 'last=-1']) expect(rangeFromSearch(new URLSearchParams(bad))).toEqual(DEFAULT_RANGE)
  })
})

describe('the axis', () => {
  it('cuts a span into round steps of the reader’s clock', () => {
    expect(stepFor(6 * HOUR, 8)).toBe(HOUR)
    expect(stepFor(400 * DAY, 3)).toBe(5 * DAY)
    expect(ticks([NOW - 90 * MIN, NOW], HOUR).map((t) => new Date(t).getMinutes())).toEqual([0])
    const midnight = floorTo(NOW, DAY)
    expect(new Date(midnight).getHours()).toBe(0)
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

describe('finishAt', () => {
  const half = (over: Partial<Execution> = {}) => run(NOW - 10 * MIN, null, { jobs: { ...NO_JOBS, completed: 50 }, ...over })

  it('goes on at the recent rate, else at the average', () => {
    expect(finishAt(half(), NOW)).toBe(NOW + 10 * MIN)
    expect(finishAt(half({ stats_read: true, rate_history: [0, 0, 25, 25, 25, 25, 25] }), NOW)).toBe(NOW + 2 * MIN)
    expect(finishAt(half({ stats_read: true, rate_history: [0, 0] }), NOW)).toBe(NOW + 10 * MIN)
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

  it('has at most four lanes', () => {
    const { items, lanes } = layOut(Array.from({ length: 9 }, (_, i) => run(NOW - 5 * HOUR + i, null)), view, 600, NOW)
    expect(lanes).toBe(4)
    expect(Math.max(...items.map((i) => i.lane))).toBe(3)
  })
})

describe('firesIn', () => {
  const day: [number, number] = [NOW - DAY, NOW + DAY]

  it('works out an even cron, however far ahead', () => {
    expect(firesIn(schedule({ cron: '*/5 * * * *' }), day, NOW)).toHaveLength(12 * 24)
    expect(firesIn(schedule({ cron: '* * * * *' }), [NOW, NOW + 10 * MIN], NOW)).toHaveLength(6)
    expect(firesIn(schedule({ cron: '5 * * * *' }), day, NOW)).toHaveLength(24)
    expect(firesIn(schedule({ cron: '5 12 * * *' }), [NOW, NOW + 3 * DAY], NOW)).toHaveLength(3)
    expect(firesIn(schedule({ cron: '5 * * * *' }), [NOW + 2 * HOUR, NOW + 4 * HOUR], NOW)[0]).toBe(NOW + 2 * HOUR + 5 * MIN)
  })

  it('takes the times the manager named for any other', () => {
    const named = [NOW + HOUR, NOW + 2 * HOUR, NOW + 3 * DAY].map(iso)
    for (const cron of ['*/7 * * * *', '0 9 * * 1-5', '0 */2 * * *', '5,10 * * * *', 'odd']) {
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

describe('errors of a window in the past', () => {
  const row = (error_type: string, failed_jobs: number, last: number): ErrorRow => ({
    error_type,
    message: 'x',
    failures: failed_jobs,
    failed_jobs,
    pipelines: ['a'],
    affected_runs: 1,
    first_seen: iso(NOW - 5 * HOUR),
    last_seen: iso(last),
    sample: null,
    series: [],
    retried: false,
  })

  it('are those since its start without those since its end', () => {
    const to = NOW - HOUR
    const rows = without([row('A', 10, NOW), row('B', 4, NOW), row('C', 2, NOW - 2 * HOUR)], [row('A', 3, NOW), row('B', 4, NOW)], to)
    expect(rows.map((r) => [r.error_type, r.failed_jobs])).toEqual([
      ['A', 7],
      ['C', 2],
    ])
    expect(rows[0].last_seen).toBe(iso(to))
    expect(rows[1].last_seen).toBe(iso(NOW - 2 * HOUR))
  })
})
