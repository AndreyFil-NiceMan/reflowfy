import { useCallback, useEffect, useRef, useState, type FormEvent } from 'react'
import type { DateRange } from 'react-day-picker'
import { Calendar as CalendarIcon, ChevronDown, ChevronLeft, ChevronRight, Minus, Plus, Undo2 } from 'lucide-react'
import {
  DAY,
  DEFAULT_RANGE,
  MIN,
  QUICK,
  clampWindow,
  floorTo,
  isClosest,
  rangeFromSearch,
  rangeToSearch,
  sameRange,
  windowOf,
  zoomed,
  type Range,
  type Window,
} from '../lib/timeline'
import { useLevelKnown } from '../api/level'
import { useAddressParams } from '../lib/addressParams'
import { tooFarBack } from '../lib/range'
import { useNow } from './bits'
import { Tip } from './Tip'
import { Later } from './Later'
import { calendar } from './parts'
import { clock, dayClock, duration, plural } from '../lib/format'
import { InputGroup, InputGroupAddon, InputGroupInput } from '@/components/ui/input-group'
import { Button } from '@/components/ui/button'
import { FieldLabel } from '@/components/ui/field'
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover'

export interface TimeRange {
  range: Range
  window: Window
  following: boolean
  now: number
  reach: number
  /** `quiet`: one of many small steps (the wheel), which undo takes back together. */
  show: (w: Window, quiet?: boolean) => void
  follow: (last?: number) => void
  zoom: (factor: number, at?: number, quiet?: boolean) => void
  move: (part: number, quiet?: boolean) => void
  undo: () => void
  canUndo: boolean
}

const MOST_STEPS = 50

/** The range's own part of the address. The rest (an open run, its tab) is not its to read or change. */
const OWN = ['last', 'from', 'to']
const ownOf = (params: URLSearchParams) => new URLSearchParams([...params].filter(([k]) => OWN.includes(k))).toString()

/** How long a pixel of the range is, about, and at most how far the clock may stay behind. */
const pixelOf = (range: Range) => Math.min((windowOf(range, 0)[1] - windowOf(range, 0)[0]) / 1000, 30_000)

/** The range in view. The address holds it, so Back from a run returns to the same zoom. */
export function useTimeRange(reach: number): TimeRange {
  const [params, change] = useAddressParams()
  const [range, setRange] = useState(() => rangeFromSearch(params))
  const [past, setPast] = useState<Range[]>([])
  const written = useRef(ownOf(params))
  const quietAt = useRef(0)

  // The address changed under the page (the sidebar's Overview link): it wins.
  const search = ownOf(params)
  useEffect(() => {
    if (search === written.current) return
    written.current = search
    setRange(rangeFromSearch(new URLSearchParams(search)))
    setPast([])
  }, [search])
  // Written once the wheel rests: a browser refuses hundreds of address changes in a row.
  useEffect(() => {
    let t = 0
    const write = () => {
      const next = new URLSearchParams(rangeToSearch(range))
      if (next.toString() === written.current) return
      const wrote = change((all) => {
        for (const k of OWN) all.delete(k)
        for (const [k, v] of next) all.set(k, v)
      })
      if (wrote) written.current = next.toString()
      // On the way to another page, which the reader may still call off.
      else t = window.setTimeout(write, 300)
    }
    t = window.setTimeout(write, 300)
    return () => window.clearTimeout(t)
  }, [range, change])

  // Every bar moves with the clock, so it goes on only when that is seen.
  const now = useNow(5000, pixelOf(range))
  const following = 'last' in range && range.last <= reach + DAY / 24
  // At the edge of what is kept it moves with the clock, a minute at a time: each place is read anew.
  const window_: Window = 'from' in range ? clampWindow([range.from, range.to], floorTo(now, MIN), reach) : windowOf(following ? range : DEFAULT_RANGE, now)
  // What the page shows, in words too: the address may ask for days that are no longer kept.
  const shown: Range = 'from' in range ? { from: window_[0], to: window_[1] } : following ? range : DEFAULT_RANGE
  const latest = useRef({ range: shown, window: window_, now, reach })
  useEffect(() => {
    latest.current = { range: shown, window: window_, now, reach }
  })

  const go = useCallback((next: Range, quiet = false) => {
    // At the edge of what can be shown, or as close as it gets: there is no step to take back.
    if (sameRange(next, latest.current.range)) return
    const t = Date.now()
    if (!quiet || t - quietAt.current > 800) {
      const { range: before } = latest.current
      setPast((all) => [...all, before].slice(-MOST_STEPS))
    }
    if (quiet) quietAt.current = t
    latest.current.range = next
    latest.current.window = windowOf(next, latest.current.now)
    setRange(next)
  }, [])
  const show = useCallback(
    (w: Window, quiet?: boolean) => {
      const [from, to] = clampWindow(w, floorTo(latest.current.now, MIN), latest.current.reach)
      go({ from, to }, quiet)
    },
    [go],
  )
  const zoom = useCallback(
    (factor: number, at?: number, quiet?: boolean) => {
      const { window: w, range: r, now: t } = latest.current
      show(zoomed(w, factor, at ?? ('last' in r ? t : (w[0] + w[1]) / 2)), quiet)
    },
    [show],
  )
  const move = useCallback(
    (part: number, quiet?: boolean) => {
      const [from, to] = latest.current.window
      const by = (to - from) * part
      show([from + by, to + by], quiet)
    },
    [show],
  )
  const follow = useCallback((last = DEFAULT_RANGE.last) => go({ last }), [go])
  const undo = useCallback(() => {
    const before = past.at(-1)
    if (!before) return
    setRange(before)
    setPast(past.slice(0, -1))
  }, [past])

  return { range: shown, window: window_, following: 'last' in shown, now, reach, show, follow, zoom, move, undo, canUndo: past.length > 0 }
}

const sameDay = (a: number, b: number) => new Date(a).toDateString() === new Date(b).toDateString()

/** The range in words: "Last 6 hours", "Today 02:10 to 03:40". */
export function rangeText(range: Range): string {
  if ('last' in range) return QUICK.find((q) => q.last === range.last)?.label ?? `Last ${duration(range.last)}`
  const iso = (t: number) => new Date(t).toISOString()
  return `${dayClock(iso(range.from))} to ${sameDay(range.from, range.to) ? clock(range.to) : dayClock(iso(range.to))}`
}

const sameMonth = (a: number, b: number) => new Date(a).getMonth() === new Date(b).getMonth() && new Date(a).getFullYear() === new Date(b).getFullYear()

/** The day at a time of its own, as the reader's clock has it. */
function atTime(day: Date, time: string): number {
  const [h, m] = time.split(':').map(Number)
  return new Date(day.getFullYear(), day.getMonth(), day.getDate(), h, m).getTime()
}
const dayText = (d: Date) => d.toLocaleDateString('en-GB', { weekday: 'short', day: 'numeric', month: 'short' })

function RangeMenu({ time, history, onClose }: { time: TimeRange; history: boolean; onClose: () => void }) {
  const [earliest, latest] = clampWindow([-Infinity, Infinity], time.now, time.reach)
  const [days, setDays] = useState<DateRange>(() => ({ from: new Date(time.window[0]), to: new Date(time.window[1]) }))
  const [from, setFrom] = useState(() => clock(time.window[0]))
  const [to, setTo] = useState(() => clock(time.window[1]))
  const [error, setError] = useState<string | null>(null)
  const reach = Math.round(time.reach / DAY)
  const known = useLevelKnown()
  const kept = !known ? 'How far back the history goes is still being read.' : history ? `History is kept for ${plural(reach, 'day')}.` : 'The last 24 hours can be shown. More needs ClickHouse history.'
  const first = days.from
  const last = days.to ?? days.from
  const apply = (e: FormEvent) => {
    e.preventDefault()
    if (!first || !last) return
    const a = atTime(first, from)
    // A last minute is meant whole: until 23:59 is until midnight.
    const b = atTime(last, to) + (to === '23:59' ? MIN : 0)
    if (!(b > a)) return setError('“To” must be after “From”.')
    if (b < time.now - time.reach) return setError(`That is too long ago. ${kept}`)
    if (a >= latest) return setError(`That is too far ahead. Scheduled runs are shown until ${dayClock(new Date(latest).toISOString())}.`)
    // Cut to what can be shown, not moved into it.
    time.show([Math.max(a, earliest), Math.min(b, latest)])
    onClose()
  }
  return (
    <div className="flex">
      <div className="w-44 border-r p-3">
        <h2 className="px-2.5 py-1.5 text-xs font-medium text-muted-foreground">Quick ranges</h2>
        <ul>
          {QUICK.map((q) => {
            const ok = q.last <= time.reach + DAY / 24
            return (
              <li key={q.last}>
                <Button
                  variant="ghost"
                  className="w-full justify-start font-normal aria-pressed:bg-main-soft aria-pressed:font-medium aria-pressed:text-link"
                  aria-pressed={'last' in time.range && time.range.last === q.last}
                  disabled={!ok}
                  title={ok ? undefined : tooFarBack(history, reach)}
                  onClick={() => {
                    time.follow(q.last)
                    onClose()
                  }}
                >
                  {q.label}
                </Button>
              </li>
            )
          })}
        </ul>
      </div>
      <form onSubmit={apply} className="flex flex-col">
        <Later
          of={calendar}
          waiting={<div className={sameMonth(earliest, latest) ? 'h-70 w-60' : 'h-70 w-117'} />}
          with={{
            mode: 'range',
            className: 'mx-auto p-3 [--cell-size:--spacing(8)]',
            'aria-label': 'Days',
            resetOnSelect: true,
            showOutsideDays: false,
            weekStartsOn: 1,
            numberOfMonths: sameMonth(earliest, latest) ? 1 : 2,
            defaultMonth: new Date(time.window[0]),
            startMonth: new Date(earliest),
            endMonth: new Date(latest),
            disabled: { before: new Date(earliest), after: new Date(latest) },
            selected: days,
            onSelect: (next: DateRange | undefined) => {
              setDays(next ?? { from: undefined })
              // Days picked are whole days until a time is typed.
              setFrom('00:00')
              setTo('23:59')
              setError(null)
            },
          }}
        />
        <div className="grid grid-cols-2 gap-3 border-t p-3 *:min-w-0">
          <TimeField label="From" day={first} value={from} onChange={setFrom} />
          <TimeField label="To" day={last} value={to} onChange={setTo} />
        </div>
        <div className="flex items-center justify-between gap-4 border-t p-3">
          <p className={`max-w-64 text-xs ${error ? 'text-destructive' : 'text-muted-foreground'}`} role={error ? 'alert' : undefined}>
            {error ?? kept}
          </p>
          <Button type="submit" disabled={!first}>
            Apply
          </Button>
        </div>
      </form>
    </div>
  )
}

/** One end of the range: its day, and the time of that day. */
function TimeField({ label, day, value, onChange }: { label: string; day: Date | undefined; value: string; onChange: (v: string) => void }) {
  return (
    <div className="grid gap-1.5">
      <FieldLabel htmlFor={`range-${label}`}>{label}</FieldLabel>
      <InputGroup>
        <InputGroupAddon>
          <CalendarIcon aria-hidden="true" />
          <span className="num">{day ? dayText(day) : 'Pick a day'}</span>
        </InputGroupAddon>
        <InputGroupInput id={`range-${label}`} size={5} className="num min-w-0 text-right" value={value} inputMode="numeric" placeholder="00:00" pattern="([01]?[0-9]|2[0-3]):[0-5][0-9]" title="Hours and minutes, such as 14:30" required onChange={(e) => onChange(e.target.value)} />
      </InputGroup>
    </div>
  )
}

export function TimeRangeBar({ time, history }: { time: TimeRange; history: boolean }) {
  const [open, setOpen] = useState(false)
  const [from, to] = time.window
  const [earliest, latest] = clampWindow([-Infinity, Infinity], time.now, time.reach)
  const atStart = from <= earliest + MIN
  const atEnd = to >= latest - MIN
  return (
    <div className="ml-auto flex items-center gap-2" data-guide="range">
      <div className="flex *:rounded-none *:not-first:border-l-0 *:first:rounded-l-lg *:last:rounded-r-lg">
        <Tip text="Move back in time">
          <Button type="button" variant="outline" size="icon" aria-label="Move back in time" disabled={atStart} onClick={() => time.move(-0.5)}>
            <ChevronLeft aria-hidden="true" />
          </Button>
        </Tip>
        <Popover open={open} onOpenChange={setOpen}>
          <PopoverTrigger render={<Button variant="outline" className="range-button" />}>
            <CalendarIcon aria-hidden="true" />
            <span className="num">{rangeText(time.range)}</span>
            <ChevronDown aria-hidden="true" />
          </PopoverTrigger>
          <PopoverContent aria-label="Time range" align="end" className="w-auto p-0">
            <RangeMenu time={time} history={history} onClose={() => setOpen(false)} />
          </PopoverContent>
        </Popover>
        <Tip text="Move forward in time">
          <Button type="button" variant="outline" size="icon" aria-label="Move forward in time" disabled={atEnd} onClick={() => time.move(0.5)}>
            <ChevronRight aria-hidden="true" />
          </Button>
        </Tip>
      </div>
      <div className="flex *:rounded-none *:not-first:border-l-0 *:first:rounded-l-lg *:last:rounded-r-lg">
        <Tip text="Zoom out">
          <Button type="button" variant="outline" size="icon" aria-label="Zoom out" disabled={atStart && atEnd} onClick={() => time.zoom(2)}>
            <Minus aria-hidden="true" />
          </Button>
        </Tip>
        <Tip text="Zoom in">
          <Button type="button" variant="outline" size="icon" aria-label="Zoom in" disabled={isClosest(time.window)} onClick={() => time.zoom(0.5)}>
            <Plus aria-hidden="true" />
          </Button>
        </Tip>
        <Tip text="Back to the previous range">
          <Button type="button" variant="outline" size="icon" aria-label="Back to the previous range" disabled={!time.canUndo} onClick={time.undo}>
            <Undo2 aria-hidden="true" />
          </Button>
        </Tip>
      </div>
      <Button type="button" className="aria-pressed:text-foreground" variant="outline" aria-pressed={time.following} onClick={() => !time.following && time.follow()}>
        <i className={`size-2 rounded-full ${time.following ? 'bg-run' : 'bg-idle'}`} aria-hidden="true" />
        {time.following ? 'Live' : 'Back to live'}
      </Button>
    </div>
  )
}
