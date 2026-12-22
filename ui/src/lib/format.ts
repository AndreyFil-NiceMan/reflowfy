const nf = new Intl.NumberFormat('en-GB')
const compact = new Intl.NumberFormat('en-GB', { notation: 'compact', maximumFractionDigits: 1 })

export const num = (n: number) => nf.format(n)
export const short = (n: number) => (Math.abs(n) < 10_000 ? nf.format(n) : compact.format(n))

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
        : d.toLocaleDateString('en-GB', { day: 'numeric', month: 'short' })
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

export function ago(iso: string | null, now = Date.now()): string {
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

export function countdown(iso: string, now = Date.now()): string {
  const s = Math.max(0, Math.round((Date.parse(iso) - now) / 1000))
  if (s < 60) return `${s}s`
  const m = Math.floor(s / 60)
  if (m < 60) return `${m} min`
  const h = Math.floor(m / 60)
  if (h >= 48) return `${Math.floor(h / 24)} d ${h % 24} h`
  return `${h} h ${String(m % 60).padStart(2, '0')}`
}

export const shortId = (id: string) => id.slice(0, 8)

export function pct(part: number, whole: number): number {
  return whole <= 0 ? 0 : Math.round((part / whole) * 1000) / 10
}

/** A rate of `/analytics/*` (0 to 1); a dash when nothing ran. Rounded down, so 100% means all of them. */
export function rate(value: number | null): string {
  return value === null ? '—' : `${Math.floor(Math.round(value * 10_000) / 10) / 10}%`
}

const DAYS = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday']

/** The common cron shapes in words; any other as written. The scheduler reads cron in UTC. */
export function cronText(cron: string): string {
  const [m, h, day, month, weekday, ...rest] = cron.trim().split(/\s+/)
  const number = (x: string) => /^\d+$/.test(x)
  if (weekday === undefined || rest.length || month !== '*') return cron
  const everyDay = day === '*' && weekday === '*'
  if (h === '*') {
    if (!everyDay) return cron
    if (m === '*' || m === '*/1') return 'every minute'
    if (/^\*\/\d+$/.test(m)) return `every ${m.slice(2)} min`
    return number(m) ? `hourly at :${m.padStart(2, '0')}` : cron
  }
  if (!number(m) || !number(h)) return cron
  const at = `at ${h.padStart(2, '0')}:${m.padStart(2, '0')} UTC`
  if (everyDay) return `daily ${at}`
  if (day === '*' && weekday === '1-5') return `weekdays ${at}`
  if (day === '*' && number(weekday) && Number(weekday) <= 7) return `${DAYS[Number(weekday) % 7]}s ${at}`
  if (weekday === '*' && number(day)) return `monthly on day ${day} ${at}`
  return cron
}

/**
 * Three-letter station codes, unique across the registry: the word initials first,
 * then letters from the name in order until a free code turns up.
 */
const codeCache = new Map<string, Map<string, string>>()
export function stationCodes(names: string[]): Map<string, string> {
  const key = names.join(',')
  const hit = codeCache.get(key)
  if (hit) return hit
  const used = new Set<string>()
  const out = new Map<string, string>()
  for (const name of [...names].sort((a, b) => a.localeCompare(b))) {
    const parts = name.split('_').filter(Boolean)
    const letters = parts.join('').toUpperCase()
    const initials = parts.map((w) => w[0].toUpperCase()).join('')
    const candidates: string[] = []
    if (initials.length >= 3) candidates.push(initials.slice(0, 3))
    const last = parts[parts.length - 1].toUpperCase()
    if (parts.length >= 2) {
      for (let j = 1; j < last.length; j++) candidates.push(initials.slice(0, 2) + last[j])
    }
    for (let a = 1; a < letters.length; a++)
      for (let b = a + 1; b < letters.length; b++) candidates.push(letters[0] + letters[a] + letters[b])
    const code = candidates.find((c) => !used.has(c)) ?? letters.slice(0, 3)
    used.add(code)
    out.set(name, code)
  }
  codeCache.set(key, out)
  return out
}

/** What started a run, as a list row says it (the execution page says it in a sentence). */
export function triggerLabel(t: string | null): string {
  switch (t) {
    case 'schedule':
      return 'Schedule'
    case 'dlq':
      return 'DLQ'
    case 'pipeline_start':
      return 'Started by a job'
    case 'run_pipeline':
      return 'Chained by a hook'
    default:
      return 'Manual / API'
  }
}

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
