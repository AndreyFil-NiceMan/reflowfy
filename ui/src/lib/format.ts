import type { Trigger } from '../api/types'

const nf = new Intl.NumberFormat('en-GB')
const compact = new Intl.NumberFormat('en-GB', { notation: 'compact', maximumFractionDigits: 1 })

export const num = (n: number) => nf.format(n)
export const short = (n: number) => (Math.abs(n) < 10_000 ? nf.format(n) : compact.format(n))

/** A count with its noun: "1 job", "1,200 jobs". `many` is the noun's plural when it is not just an s. */
export const plural = (n: number, one: string, many = `${one}s`) => `${num(n)} ${n === 1 ? one : many}`

export function clock(iso: string | number): string {
  const d = new Date(iso)
  return `${String(d.getHours()).padStart(2, '0')}:${String(d.getMinutes()).padStart(2, '0')}`
}

export function dayClock(iso: string): string {
  const d = new Date(iso)
  const today = new Date()
  const y = new Date()
  y.setDate(today.getDate() - 1)
  const tomorrow = new Date()
  tomorrow.setDate(today.getDate() + 1)
  const same = (a: Date, b: Date) => a.toDateString() === b.toDateString()
  const day = same(d, today)
    ? 'Today'
    : same(d, y)
      ? 'Yesterday'
      : same(d, tomorrow)
        ? 'Tomorrow'
        : d.toLocaleDateString('en-GB', { day: 'numeric', month: 'short', year: d.getFullYear() === today.getFullYear() ? undefined : 'numeric' })
  return `${day} ${clock(iso)}`
}

/** The day word for a timestamp, empty for today (a column of times reads cleaner without it). */
export function dayWord(iso: string): string {
  const full = dayClock(iso)
  return full.startsWith('Today') ? '' : full.slice(0, full.lastIndexOf(' '))
}

export function fullTime(iso: string | null): string {
  if (!iso) return '—'
  return new Date(iso).toLocaleString('en-GB', {
    day: 'numeric',
    month: 'short',
    year: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  })
}

export function duration(ms: number): string {
  if (ms < 1000) return `${Math.round(ms)} ms`
  const s = Math.round(ms / 1000)
  if (s < 60) return `${s}s`
  const m = Math.floor(s / 60)
  if (m < 60) return `${m}m ${String(s % 60).padStart(2, '0')}s`
  const h = Math.floor(m / 60)
  return `${h}h ${String(m % 60).padStart(2, '0')}m`
}

/** `now`, here and in `countdown`: the server's, as `serverNow` has it. The clock of this computer may be off. */
export function ago(iso: string | null, now: number): string {
  if (!iso) return '—'
  const diff = now - Date.parse(iso)
  const future = diff < 0
  const s = Math.abs(diff) / 1000
  let v: string
  if (s < 45) v = `${Math.max(1, Math.round(s))}s`
  else if (s < 3600) v = `${Math.round(s / 60)} min`
  else if (s < 86400) {
    const h = Math.floor(s / 3600)
    const m = Math.floor((s % 3600) / 60)
    v = h >= 3 || m === 0 ? `${h} h` : `${h} h ${m} min`
  }
  else v = `${Math.round(s / 86400)} d`
  return future ? `in ${v}` : `${v} ago`
}

export function countdown(iso: string, now: number): string {
  const s = Math.max(0, Math.round((Date.parse(iso) - now) / 1000))
  if (s < 60) return `${s}s`
  const m = Math.floor(s / 60)
  if (m < 60) return `${m} min`
  const h = Math.floor(m / 60)
  if (h >= 48) return `${Math.floor(h / 24)} d ${h % 24} h`
  return `${h} h ${String(m % 60).padStart(2, '0')}`
}

/** The eight characters that tell one id from the next. A schedule's run is `sched-<its name>-<8 hex>`
 * and the DLQ's `dlq-<12 hex>`: how those begin is the same for every one of them. */
export function shortId(id: string): string {
  return (/^sched-.*-([0-9a-f]{8})$/.exec(id) ?? /^dlq-([0-9a-f]{8})/.exec(id))?.[1] ?? id.slice(0, 8)
}

/** The schedule that started a run, as the run's id names it (its odd characters are dashes there);
 * null for any other run. */
export const scheduleOf = (id: string): string | null => /^sched-(.+)-[0-9a-f]{8}$/.exec(id)?.[1] ?? null

/** Does `text` (lower case) begin the id, whole or as `shortId` shows it? */
export const isIdOf = (id: string, text: string) => id.toLowerCase().startsWith(text) || shortId(id).toLowerCase().startsWith(text)

export function pct(part: number, whole: number): number {
  return whole <= 0 ? 0 : Math.round((part / whole) * 1000) / 10
}

/** A rate of `/analytics/*` (0 to 1); a dash when nothing ran. Rounded down, so 100% means all of them. */
export function rate(value: number | null): string {
  // The little added is for a product that comes out just under its number (0.57 * 100 is 56.999…).
  return value === null ? '—' : `${Math.floor(value * 1000 + 1e-9) / 10}%`
}

const DAYS = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday']

/** The common cron shapes in words; any other as written, with its time zone. */
export function cronText(cron: string, zone: string): string {
  const [m, h, day, month, weekday, ...rest] = cron.trim().split(/\s+/)
  const written = `${cron} ${zone}`
  const number = (x: string) => /^\d+$/.test(x)
  if (weekday === undefined || rest.length || month !== '*') return written
  const everyDay = day === '*' && weekday === '*'
  if (h === '*') {
    if (!everyDay) return written
    if (m === '*' || m === '*/1') return 'every minute'
    if (/^\*\/\d+$/.test(m)) {
      // The minutes start again each hour: */45 is at :00 and :45, not every 45.
      const step = Number(m.slice(2))
      return step < 60 && 60 % step === 0 ? `every ${step} min` : written
    }
    return number(m) ? `hourly at :${m.padStart(2, '0')}` : written
  }
  if (!number(m) || !number(h)) return written
  const at = `at ${h.padStart(2, '0')}:${m.padStart(2, '0')} ${zone}`
  if (everyDay) return `daily ${at}`
  if (day === '*' && weekday === '1-5') return `weekdays ${at}`
  if (day === '*' && number(weekday) && Number(weekday) <= 7) return `${DAYS[Number(weekday) % 7]}s ${at}`
  if (weekday === '*' && number(day)) return `monthly on day ${day} ${at}`
  return written
}

export const TRIGGER_LABEL: Record<Trigger, string> = {
  api: 'Manual / API',
  schedule: 'Schedule',
  dlq: 'DLQ',
  pipeline_start: 'Started by a job',
  run_pipeline: 'Chained by a hook',
}

/** What started a run, as a list row says it (the execution page says it in a sentence). Rows
 * from before it was kept hold none. */
export const triggerLabel = (t: string | null): string => TRIGGER_LABEL[t as Trigger] ?? TRIGGER_LABEL.api

/** How a step ran, from the worker's StepMode. */
export function stepModeLabel(mode: string): string {
  switch (mode) {
    case 'sync':
    case 'batch':
      return 'batch'
    case 'async':
      return 'async batch'
    case 'per_record':
      return 'per record'
    case 'validate':
      return 'record_type check'
    case 'skipped':
      return 'not applied'
    default:
      return mode
  }
}

/** Up to three names, or the first two and how many more there are. */
export const fewNames = (names: string[]) => (names.length > 3 ? `${names.slice(0, 2).join(', ')} and ${names.length - 2} more` : names.join(', '))
