import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { ago, clock, countdown, cronText, dayClock, dayWord, duration, fullTime, isIdOf, num, pct, plural, rate, short, shortId, stepModeLabel, triggerLabel } from '../../src/lib/format'

const NOON = new Date(2026, 11, 17, 12, 0, 0)

describe('numbers', () => {
  it('groups thousands and shortens large numbers', () => {
    expect(num(1234567)).toBe('1,234,567')
    expect(short(9999)).toBe('9,999')
    expect(short(12_500)).toBe('12.5k')
    expect(short(-3_200_000)).toBe('-3.2m')
  })

  it('takes a percentage to one decimal, 0 of nothing', () => {
    expect(pct(1, 3)).toBe(33.3)
    expect(pct(5, 0)).toBe(0)
    expect(pct(5, -1)).toBe(0)
  })

  it('shortens an id to eight characters', () => {
    expect(shortId('0123456789abcdef')).toBe('01234567')
  })

  it('keeps of an id the part that tells runs apart, and finds the run by it', () => {
    // As pipeline_scheduler.py and dlq_scheduler.py make them.
    expect(shortId('sched-every-minute-1a2b3c4d')).toBe('1a2b3c4d')
    expect(shortId('sched-sched-9f8e7d6c')).toBe('9f8e7d6c')
    expect(shortId('dlq-0a1b2c3d4e5f')).toBe('0a1b2c3d')
    for (const text of ['1a2b', '1a2b3c4d', 'sched-every', 'sched-every-minute-1a2b3c4d']) expect(isIdOf('sched-Every-minute-1a2b3c4d', text), text).toBe(true)
    expect(isIdOf('sched-every-minute-1a2b3c4d', '2b3c')).toBe(false)
  })

  it('counts one of a thing without the s', () => {
    expect([plural(1, 'job'), plural(0, 'job'), plural(1200, 'job')]).toEqual(['1 job', '0 jobs', '1,200 jobs'])
    expect([plural(1, 'retry', 'retries'), plural(2, 'retry', 'retries')]).toEqual(['1 retry', '2 retries'])
  })
})

describe('times', () => {
  beforeEach(() => {
    vi.useFakeTimers()
    vi.setSystemTime(NOON)
  })
  afterEach(() => vi.useRealTimers())

  const at = (days: number, h = 9, m = 5) => {
    const d = new Date(NOON)
    d.setDate(d.getDate() + days)
    d.setHours(h, m, 0, 0)
    return d.toISOString()
  }

  it('reads a clock time with two digits', () => {
    expect(clock(at(0, 7, 3))).toBe('07:03')
    expect(clock(new Date(NOON).getTime())).toBe('12:00')
  })

  it('names today, yesterday and tomorrow, and the date otherwise', () => {
    expect(dayClock(at(0))).toBe('Today 09:05')
    expect(dayClock(at(-1))).toBe('Yesterday 09:05')
    expect(dayClock(at(1))).toBe('Tomorrow 09:05')
    expect(dayClock(at(-5))).toBe(`${new Date(at(-5)).toLocaleDateString('en-GB', { day: 'numeric', month: 'short' })} 09:05`)
  })

  it('names the year when it is not this one', () => {
    expect(dayClock(new Date(2027, 11, 31, 19, 0).toISOString())).toBe('31 Dec 2027 19:00')
    expect(dayClock(new Date(2025, 11, 31, 19, 0).toISOString())).toBe('31 Dec 2025 19:00')
    expect(dayWord(new Date(2027, 11, 31, 19, 0).toISOString())).toBe('31 Dec 2027')
  })

  it('leaves the day word out for today', () => {
    expect(dayWord(at(0))).toBe('')
    expect(dayWord(at(-1))).toBe('Yesterday')
  })

  it('writes a full time, a dash for none', () => {
    expect(fullTime(null)).toBe('—')
    expect(fullTime(at(0))).toContain('2026')
  })

  it('reads a duration at the scale it has', () => {
    expect(duration(250)).toBe('250 ms')
    expect(duration(42_000)).toBe('42s')
    expect(duration(125_000)).toBe('2m 05s')
    expect(duration(3_900_000)).toBe('1h 05m')
  })

  it('says how long ago, or how long until', () => {
    const now = NOON.getTime()
    const before = (s: number) => new Date(now - s * 1000).toISOString()
    expect(ago(null, now)).toBe('—')
    expect(ago(before(0.2), now)).toBe('1s ago')
    expect(ago(before(30), now)).toBe('30s ago')
    expect(ago(before(600), now)).toBe('10 min ago')
    expect(ago(before(3600), now)).toBe('1 h ago')
    expect(ago(before(5400), now)).toBe('1 h 30 min ago')
    expect(ago(before(4 * 3600 + 600), now)).toBe('4 h ago')
    expect(ago(before(3 * 86400), now)).toBe('3 d ago')
    expect(ago(new Date(now + 120_000).toISOString(), now)).toBe('in 2 min')
  })

  it('counts down to a time, never below zero', () => {
    const now = NOON.getTime()
    const after = (s: number) => new Date(now + s * 1000).toISOString()
    expect(countdown(after(-5), now)).toBe('0s')
    expect(countdown(after(42), now)).toBe('42s')
    expect(countdown(after(600), now)).toBe('10 min')
    expect(countdown(after(3600 + 5 * 60), now)).toBe('1 h 05')
  })
})

describe('rate', () => {
  it('is rounded down, so 100% means that nothing failed', () => {
    expect(rate(null)).toBe('—')
    expect(rate(1)).toBe('100%')
    expect(rate(29_999 / 30_000)).toBe('99.9%')
    expect(rate(0.9996)).toBe('99.9%')
    // Products that come out just under their number.
    for (let n = 0; n <= 1000; n++) expect(rate(n / 1000)).toBe(`${n / 10}%`)
  })
})

describe('cronText', () => {
  it('reads the common shapes and returns the rest as written', () => {
    expect(cronText('*/15 * * * *', 'UTC')).toBe('every 15 min')
    expect(cronText('5 * * * *', 'UTC')).toBe('hourly at :05')
    expect(cronText('* * * * *', 'UTC')).toBe('every minute')
    expect(cronText('30 2 * * *', 'Asia/Jerusalem')).toBe('daily at 02:30 Asia/Jerusalem')
    expect(cronText('30 2 * * 1-5', 'UTC')).toBe('weekdays at 02:30 UTC')
    expect(cronText('0 6 * * 1', 'UTC')).toBe('Mondays at 06:00 UTC')
    expect(cronText('0 6 * * 7', 'UTC')).toBe('Sundays at 06:00 UTC')
    expect(cronText('0 0 1 * *', 'UTC')).toBe('monthly on day 1 at 00:00 UTC')
    expect(cronText('*/30 * * * *', 'UTC')).toBe('every 30 min')
    // The minutes start again each hour, so these steps are uneven.
    for (const other of ['*/45 * * * *', '*/7 * * * *', '*/60 * * * *', '*/0 * * * *']) expect(cronText(other, 'UTC')).toBe(`${other} UTC`)
    for (const other of ['0 1-5 * * 1', '0 6 1 1 *', '0 6 1 * 1', '*/5 * * * 1', '0,30 * * * *', '0 6 * * MON', '*/15 8 * * *', 'x']) expect(cronText(other, 'UTC')).toBe(`${other} UTC`)
  })
})

describe('labels', () => {
  it('names every trigger the manager writes, and the API for a row that says none', () => {
    expect(['api', 'schedule', 'dlq', 'pipeline_start', 'run_pipeline', null].map(triggerLabel)).toEqual([
      'Manual / API',
      'Schedule',
      'DLQ',
      'Started by a job',
      'Chained by a hook',
      'Manual / API',
    ])
  })

  it('names how a step ran', () => {
    expect(['sync', 'batch', 'async', 'per_record', 'validate', 'skipped', 'route'].map(stepModeLabel)).toEqual([
      'batch',
      'batch',
      'async batch',
      'per record',
      'record_type check',
      'not applied',
      'route',
    ])
  })
})
