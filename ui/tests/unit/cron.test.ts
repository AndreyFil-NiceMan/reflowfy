import { afterEach, describe, expect, it, vi } from 'vitest'
import { cronTimes } from '../../src/lib/cron'

const from = Date.parse('2026-12-17T12:00:00Z') // a Thursday
const until = (days: number) => from + days * 86_400_000
/** The next times, as "17 12:00". */
const next = (cron: string, days = 5) => cronTimes(cron, from, until(days))?.map((t) => new Date(t).toISOString().slice(8, 16).replace('T', ' '))

describe('cronTimes', () => {
  // The answers are croniter's, the library the manager's scheduler uses.
  it.each([
    ['0 12 * * *', 1, ['17 12:00', '18 12:00']],
    ['5,10 9-10 * * *', 1, ['18 09:05', '18 09:10', '18 10:05', '18 10:10']],
    ['50/4 13 * * *', 1, ['17 13:50', '17 13:54', '17 13:58']],
    ['0 */8 * * *', 1, ['17 16:00', '18 00:00', '18 08:00']],
    ['0 9 * * 1-5', 5, ['18 09:00', '21 09:00', '22 09:00']],
    ['0 9 * * sat-mon', 5, ['19 09:00', '20 09:00', '21 09:00']],
    ['0 9 * DEC Sun', 5, ['20 09:00']],
    ['0 9 * * 7', 5, ['20 09:00']],
    ['0 9 * jan *', 5, []],
    ['@daily', 2, ['18 00:00', '19 00:00']],
    // A day of the month or a weekday, where both are given; "*/6" gives days, "*" and "?" do not.
    ['0 0 21 * fri', 5, ['18 00:00', '21 00:00']],
    ['0 0 */6 * fri', 5, ['18 00:00', '19 00:00']],
    ['0 0 ? * fri', 5, ['18 00:00']],
  ])('%s', (cron, days, times) => {
    expect(next(cron, days)).toEqual(times)
  })

  it('reads none of the rarer signs, nor what is no cron', () => {
    for (const cron of ['0 0 l * *', '0 0 15w * *', '0 0 * * 5#2', '61 * * * *', '* * * *', '0 0 1 * * *', '*/0 * * * *', '5-x * * * *', '1-2-3 * * * *', '']) expect(cronTimes(cron, from, until(1))).toBeNull()
  })
})

describe("the demo's schedules", () => {
  const { TZ } = process.env
  afterEach(() => {
    if (TZ === undefined) delete process.env.TZ
    else process.env.TZ = TZ
  })

  it('fire in UTC, wherever the browser is', async () => {
    process.env.TZ = 'Asia/Kolkata'
    vi.resetModules()
    const { NOW, SCHEDULES } = await import('../../src/api/mockData')
    for (const s of SCHEDULES) expect(Date.parse(s.next_run_at)).toBe(cronTimes(s.cron, NOW + 1, NOW + 2 * 86_400_000)?.[0])
    expect(SCHEDULES.filter((s) => !s.paused).every((s) => s.upcoming_runs?.length === 5)).toBe(true)
  })
})
