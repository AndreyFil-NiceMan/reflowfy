import { useCallback, useEffect, useRef, useState, type FormEvent } from 'react'
import { useSearchParams } from 'react-router-dom'
import { ChevronDown, ChevronLeft, ChevronRight, Clock3, Minus, Plus, Undo2 } from 'lucide-react'
import {
  DAY,
  DEFAULT_RANGE,
  MIN,
  QUICK,
  SHORTEST,
  clampWindow,
  rangeFromSearch,
  rangeToSearch,
  windowOf,
  zoomed,
  type Range,
  type Window,
} from '../lib/timeline'
import { Tip } from './controls'
import { clock, dayClock, duration } from '../lib/format'
import { Input } from '@/components/ui/input'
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

/** The range in view. The address holds it, so Back from a run returns to the same zoom. */
export function useTimeRange(now: number, reach: number): TimeRange {
  const [params, setParams] = useSearchParams()
  const [range, setRange] = useState(() => rangeFromSearch(params))
  const [past, setPast] = useState<Range[]>([])
  const written = useRef(params.toString())
  const quietAt = useRef(0)

  // The address changed under the page (the sidebar's Overview link): it wins.
  const search = params.toString()
  useEffect(() => {
    if (search === written.current) return
    written.current = search
    setRange(rangeFromSearch(new URLSearchParams(search)))
    setPast([])
  }, [search])
  // Written once the wheel rests: a browser refuses hundreds of address changes in a row.
  useEffect(() => {
    const t = window.setTimeout(() => {
      const next = new URLSearchParams(rangeToSearch(range))
      if (next.toString() === written.current) return
      written.current = next.toString()
      setParams(next, { replace: true })
    }, 300)
    return () => window.clearTimeout(t)
  }, [range, setParams])

  const following = 'last' in range && range.last <= reach + DAY / 24
  const shown: Range = 'last' in range && !following ? DEFAULT_RANGE : range
  const window_: Window = 'last' in shown ? windowOf(shown, now) : clampWindow([shown.from, shown.to], now, reach)
  const latest = useRef({ range: shown, window: window_, now, reach })
  useEffect(() => {
    latest.current = { range: shown, window: window_, now, reach }
  })

  const go = useCallback((next: Range, quiet = false) => {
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
      const [from, to] = clampWindow(w, latest.current.now, latest.current.reach)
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
  const follow = useCallback((last = (DEFAULT_RANGE as { last: number }).last) => go({ last }), [go])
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

const NEEDS_HISTORY = 'Older than Postgres keeps finished runs: needs ClickHouse history'

/** `datetime-local` speaks the reader's own time, without a zone. */
const local = (t: number) => new Date(t - new Date(t).getTimezoneOffset() * MIN).toISOString().slice(0, 16)

function RangeMenu({ time, history, onClose }: { time: TimeRange; history: boolean; onClose: () => void }) {
  const [from, setFrom] = useState(() => local(time.window[0]))
  const [to, setTo] = useState(() => local(time.window[1]))
  const [error, setError] = useState<string | null>(null)
  const days = Math.round(time.reach / DAY)
  const kept = history ? `History is kept for ${days} days.` : 'The last 24 hours can be shown. More needs ClickHouse history.'
  const apply = (e: FormEvent) => {
    e.preventDefault()
    const a = new Date(from).getTime()
    const b = new Date(to).getTime()
    if (!(b > a)) return setError('“To” must be after “From”.')
    if (b < time.now - time.reach) return setError(`That is too long ago. ${kept}`)
    time.show([a, b])
    onClose()
  }
  return (
    <div className="grid grid-cols-[170px_220px] gap-6">
      <div>
        <h2 className="mb-2 text-xs font-medium text-muted-foreground">Quick ranges</h2>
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
                  title={ok ? undefined : history ? `This deployment keeps ${days} days of history` : NEEDS_HISTORY}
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
      <form onSubmit={apply} className="grid content-start gap-3">
        <h2 className="mb-2 text-xs font-medium text-muted-foreground">Exact range</h2>
        <FieldLabel className="grid gap-1.5">
          From
          <Input type="datetime-local" value={from} required onChange={(e) => setFrom(e.target.value)} />
        </FieldLabel>
        <FieldLabel className="grid gap-1.5">
          To
          <Input type="datetime-local" value={to} required onChange={(e) => setTo(e.target.value)} />
        </FieldLabel>
        <Button type="submit">Apply</Button>
        <p className={`text-xs ${error ? 'text-destructive' : 'text-muted-foreground'}`} role={error ? 'alert' : undefined}>
          {error ?? kept}
        </p>
      </form>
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
    <div className="flex items-center gap-2" data-guide="range">
      <div className="flex *:rounded-none *:not-first:border-l-0 *:first:rounded-l-lg *:last:rounded-r-lg">
        <Tip text="Move back in time">
          <Button type="button" variant="outline" size="icon" aria-label="Move back in time" disabled={atStart} onClick={() => time.move(-0.5)}>
            <ChevronLeft aria-hidden="true" />
          </Button>
        </Tip>
        <Popover open={open} onOpenChange={setOpen}>
          <PopoverTrigger render={<Button variant="outline" className="range-button" />}>
            <Clock3 aria-hidden="true" />
            <span className="num">{rangeText(time.range)}</span>
            <ChevronDown aria-hidden="true" />
          </PopoverTrigger>
          <PopoverContent aria-label="Time range" align="start" className="w-auto p-4">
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
          <Button type="button" variant="outline" size="icon" aria-label="Zoom in" disabled={to - from <= SHORTEST * 1.01} onClick={() => time.zoom(0.5)}>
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
