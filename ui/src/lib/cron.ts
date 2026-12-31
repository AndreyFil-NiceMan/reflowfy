// When a cron fires, as the manager's scheduler (croniter) reads it: five fields, on
// the clock of the pipeline's time zone (`next_run_after` in pipeline_scheduler.py). The manager names only the next 20 times of a schedule, which may end before the range in view does.

import { offsetIn } from './day'

const MIN = 60_000
const DAY = 24 * 60 * MIN

const MONTHS = ['jan', 'feb', 'mar', 'apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec']
const WEEKDAYS = ['sun', 'mon', 'tue', 'wed', 'thu', 'fri', 'sat']

interface Field {
  low: number
  high: number
  names?: string[]
}
const FIELDS: Field[] = [
  { low: 0, high: 59 },
  { low: 0, high: 23 },
  { low: 1, high: 31 },
  { low: 1, high: 12, names: MONTHS },
  { low: 0, high: 6, names: WEEKDAYS },
]

const ALIASES: Record<string, string> = {
  '@midnight': '0 0 * * *',
  '@hourly': '0 * * * *',
  '@daily': '0 0 * * *',
  '@weekly': '0 0 * * 0',
  '@monthly': '0 0 1 * *',
  '@yearly': '0 0 1 1 *',
  '@annually': '0 0 1 1 *',
}

/** The numbers a field stands for; null: not one this reads. */
function numbersOf(text: string, field: Field): Set<number> | null {
  const { low, high, names } = field
  const value = (s: string): number | null => {
    if (names?.includes(s)) return names.indexOf(s) + low
    if (!/^\d+$/.test(s)) return null
    // Sunday is 0 and 7.
    const n = names === WEEKDAYS && s === '7' ? 0 : Number(s)
    return n >= low && n <= high ? n : null
  }
  const out = new Set<number>()
  for (const part of text.split(',')) {
    const [, range, by] = /^([^/]+)(?:\/(\d+))?$/.exec(part) ?? []
    const step = Number(by ?? 1)
    if (!range || step < 1) return null
    const [first, last, ...more] = range === '*' ? [String(low), String(high)] : range.split('-')
    const from = value(first)
    // "10/5" goes on to the end of the field.
    const to = last !== undefined ? value(last) : by ? high : from
    if (from === null || to === null || more.length) return null
    if (last === undefined && !by) out.add(from)
    // "fri-mon" goes round the end of the field, and "mon-mon" is all of it.
    else if (from < to) for (let n = from; n <= to; n += step) out.add(n)
    else if (from === to) for (let n = low; n <= high; n += step) out.add(n)
    else {
      let n = from
      for (; n <= high; n += step) out.add(n)
      // Past the end croniter starts a step one further than an even count would.
      for (n = n > high + 1 ? low + n - high : low; n <= to; n += step) out.add(n)
    }
  }
  return out
}

/** The moments at which a clock shows a time (ms as if the clock were UTC) on a day it changes: two
 * when the hour comes twice, and the moment of the change when it skips the time (`caughtUp`) or none. */
function momentsAt(shown: number, offset: (at: number) => number, caughtUp: boolean): number[] {
  const [before, after] = [shown - offset(shown - DAY), shown - offset(shown + DAY)]
  const real = [...new Set([before, after])].filter((at) => at + offset(at) === shown)
  if (real.length || !caughtUp) return real.sort((a, b) => a - b)
  let [low, high] = [after, before]
  while (high - low > MIN) {
    const middle = low + Math.floor((high - low) / 2 / MIN) * MIN
    if (offset(middle) === offset(high)) high = middle
    else low = middle
  }
  return [high]
}

/** The times from `from` to `to` (epoch ms) at which `cron` fires on that zone's clock, oldest first;
 * null for a cron with croniter's rarer signs (`L`, `W`, `#`), and for a zone the browser does not know. */
export function cronTimes(cron: string, zone: string, from: number, to: number): number[] | null {
  const text = cron.trim().toLowerCase()
  const parts = (ALIASES[text] ?? text).split(/\s+/).map((p) => (p === '?' ? '*' : p))
  if (parts.length !== 5) return null
  const read = parts.map((p, i) => numbersOf(p, FIELDS[i]))
  const offset = offsetIn(zone)
  if (read.includes(null) || !offset) return null
  const [minutes, hours, days, months, weekdays] = read as Set<number>[]
  // A day of the month and a weekday, both given: either one will do. "*/2" gives days, "*" none.
  const open = (all: Set<number>, field: number, other: number) =>
    parts[field].split(',').includes('*') || (all.size === FIELDS[field].high - FIELDS[field].low + 1 && parts[other].includes('*'))
  const either = !open(days, 2, 4) && !open(weekdays, 4, 2)
  const dayFits = (d: Date) => {
    const [day, weekday] = [days.has(d.getUTCDate()), weekdays.has(d.getUTCDay())]
    return months.has(d.getUTCMonth() + 1) && (either ? day || weekday : day && weekday)
  }
  const out = new Set<number>()
  const inOrder = (all: Set<number>) => [...all].sort((a, b) => a - b)
  const [everyHour, everyMinute] = [inOrder(hours), inOrder(minutes)]
  // The night the clock goes back, a cron that names its hours fires at the first of the two alone.
  // And one that runs every hour does not make up for the hour that is skipped.
  const inBoth = parts[1].startsWith('*')
  for (let day = Math.floor(from / DAY) * DAY - DAY; day <= to + DAY; day += DAY) {
    if (!dayFits(new Date(day))) continue
    const [ahead, later] = [offset(day - DAY), offset(day + 2 * DAY)]
    for (const h of everyHour)
      for (const m of everyMinute) {
        const shown = day + (h * 60 + m) * MIN
        const moments = ahead === later ? [shown - ahead] : momentsAt(shown, offset, hours.size < 24)
        for (const t of inBoth ? moments : moments.slice(0, 1)) if (t >= from && t <= to) out.add(t)
      }
  }
  return inOrder(out)
}
