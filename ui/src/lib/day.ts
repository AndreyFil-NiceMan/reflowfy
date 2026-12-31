// A day as a parameter holds it, YYYY-MM-DD with no time and no zone, and a moment, which the
// reader sees on their own clock and the API gets with its zone.

/** The day a text names, at the reader's midnight; null for anything else, 2026-02-30 too. */
export function dayOf(text: string): Date | null {
  const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(text)
  if (!m) return null
  const d = new Date(Number(m[1]), Number(m[2]) - 1, Number(m[3]))
  return dayText(d) === text ? d : null
}

/** A date's own day where the reader is: toISOString would give the day before, east of London. */
export const dayText = (d: Date) => `${String(d.getFullYear()).padStart(4, '0')}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`

const two = (n: number) => String(n).padStart(2, '0')
const timeText = (h: number, m: number, s: number) => [h, m, s].map(two).join(':')

/** A moment on the reader's clock, as its field shows it: 2026-12-27 17:30:00. */
export const momentText = (d: Date) => `${dayText(d)} ${timeText(d.getHours(), d.getMinutes(), d.getSeconds())}`

/** As the API takes a moment, its zone given: 2026-12-27T15:30:00Z, +02:00, or with a fraction. */
const SENT = /^\d{4}-\d{2}-\d{2}T([01]\d|2[0-3]):[0-5]\d:[0-5]\d(\.\d{1,9})?(Z|[+-](0\d|1[0-4]):[0-5]\d)$/
export const isSent = (text: string) => SENT.test(text) && dayOf(text.slice(0, 10)) !== null

/** The day and the time a text names on the reader's clock, each by itself: the day may stand alone
 * or before half a time, and the two together may be an hour that the clocks skip. The seconds may be left out. */
export function partsOf(text: string): { day: Date | null; time: string } {
  const own = isSent(text) ? momentText(new Date(text)) : text
  const time = /^ (\d{2}:\d{2}(?::\d{2})?)$/.exec(own.slice(10))
  return { day: dayOf(own.slice(0, 10)), time: (time && timeOf(time[1])) ?? '' }
}

/** That time of that day; where the clocks skip it, as much later as they skip. */
export function atTime(day: Date, time: string): Date {
  const [h, m, s] = time.split(':').map(Number)
  return new Date(day.getFullYear(), day.getMonth(), day.getDate(), h, m, s)
}

/** The moment a text names, as it is sent or on the reader's clock. Null for anything else, and for
 * an hour that the clocks skip there. */
export function momentOf(text: string): Date | null {
  if (isSent(text)) return new Date(text)
  const { day, time } = partsOf(text)
  const moment = day && time ? atTime(day, time) : null
  return moment && momentText(moment) === `${dayText(day!)} ${time}` ? moment : null
}

/** A moment as its field holds it: on the reader's clock, but as it is sent in the second of two
 * hours that the clocks repeat, which their own text would take for the first. */
export function fieldText(d: Date): string {
  const text = momentText(d)
  const back = momentOf(text)
  return back && Math.floor(back.getTime() / 1000) === Math.floor(d.getTime() / 1000) ? text : `${d.toISOString().slice(0, 19)}Z`
}

/** What is sent for a moment: a text that has its zone as it is, the reader's clock in UTC. */
export const sentText = (text: string) => (isSent(text) ? text : momentOf(text)!.toISOString().replace('.000Z', 'Z'))

/** A time as typed, whole: 9 is 09:00:00, 1730 is 17:30:00. Null when it is none. */
export function timeOf(text: string): string | null {
  const m = /^(\d{1,2})(?::?(\d{2})(?::?(\d{2}))?)?$/.exec(text.trim())
  const [h, min, s] = [m?.[1], m?.[2], m?.[3]].map((x) => Number(x ?? 0))
  return m && h < 24 && min < 60 && s < 60 ? timeText(h, min, s) : null
}

/** The reader's zone at that moment: UTC+2, UTC-3:30. */
export function zoneText(d: Date): string {
  const min = -d.getTimezoneOffset()
  const [h, m] = [Math.floor(Math.abs(min) / 60), Math.abs(min) % 60]
  return min === 0 ? 'UTC' : `UTC${min < 0 ? '-' : '+'}${h}${m ? `:${two(m)}` : ''}`
}

/** How far a zone's clock is ahead of UTC at a moment, both in ms. Null for a zone that this
 * browser does not know. */
export function offsetIn(zone: string): ((at: number) => number) | null {
  let clock: Intl.DateTimeFormat
  try {
    clock = new Intl.DateTimeFormat('en-US', { timeZone: zone, timeZoneName: 'longOffset' })
  } catch {
    return null
  }
  return (at) => {
    const name = clock.formatToParts(at).find((p) => p.type === 'timeZoneName')!.value
    const [, sign, h, m] = /^GMT([+-])(\d\d):(\d\d)/.exec(name) ?? ['', '+', 0, 0]
    return (sign === '-' ? -1 : 1) * (Number(h) * 60 + Number(m)) * 60_000
  }
}

/** What a pipeline's hooks get for a sent moment: on its own clock, written as its text_format says
 * (reflowfy/core/moments.py writes it so). Null for one it refuses, and for a zone that this browser
 * does not know. */
export function writtenIn(sent: string, zone: string, format?: string): string | null {
  let parts: Record<string, string>
  try {
    const clock = new Intl.DateTimeFormat('en-US', {
      timeZone: zone,
      hourCycle: 'h23',
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      timeZoneName: 'longOffset',
    })
    parts = Object.fromEntries(clock.formatToParts(new Date(sent)).map((p) => [p.type, p.value]))
  } catch {
    return null
  }
  const offset = parts.timeZoneName.slice('GMT'.length) || '+00:00'
  const inSeconds = offset.length > '+02:00'.length
  const year = parts.year.padStart(4, '0')
  if (year.length > 4) return null
  const fraction = /\.\d+/.exec(sent)?.[0] ?? ''
  if (!format) {
    if (inSeconds) return null
    return `${year}-${parts.month}-${parts.day}T${parts.hour}:${parts.minute}:${parts.second}${fraction}${zone === 'UTC' ? 'Z' : offset}`
  }
  const codes: Record<string, string> = {
    '%Y': year,
    '%m': parts.month,
    '%d': parts.day,
    '%H': parts.hour,
    '%M': parts.minute,
    '%S': parts.second,
    '%f': fraction.slice(1, 7).padEnd(6, '0'),
    '%z': offset.replace(':', ''),
    '%%': '%',
  }
  if (inSeconds && format.match(/%./g)!.includes('%z')) return null
  return format.replace(/%./g, (code) => codes[code])
}
