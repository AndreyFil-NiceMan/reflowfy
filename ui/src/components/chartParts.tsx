// What the Overview's two charts share: their axis, their tip and how it words a run.
import { useLayoutEffect, useRef, useState, type ReactNode } from 'react'
import type { Execution } from '../api/types'
import { clock, dayClock, duration, num, short, triggerLabel } from '../lib/format'
import { jobCount, noJobs } from '../lib/noJobs'
import { DAY, HOUR, MIN, finishAt, lengthOf, reopenedAt, type Go, type Item, startOf, stepFor, ticks, type Window } from '../lib/timeline'

export const at = (t: number) => {
  const text = dayClock(new Date(t).toISOString())
  return text.startsWith('Today') ? clock(t) : text
}

/** A length of time without its empty parts: "6 hours", "2 days". */
export function spanText(ms: number): string {
  const parts: [number, string][] = [
    [DAY, 'day'],
    [HOUR, 'hour'],
    [MIN, 'minute'],
  ]
  const [unit, word] = parts.find(([u]) => ms >= u * 0.999) ?? [1000, 'second']
  const n = Math.round((ms / unit) * 10) / 10
  return `${n} ${word}${n === 1 ? '' : 's'}`
}

/** The width of an element, followed; a page with no layout (a test) gets a plausible one. */
export function useWidth() {
  const ref = useRef<HTMLDivElement>(null)
  const [width, setWidth] = useState(900)
  useLayoutEffect(() => {
    const el = ref.current
    if (!el) return
    const read = () => el.clientWidth > 0 && setWidth(el.clientWidth)
    read()
    const seen = new ResizeObserver(read)
    seen.observe(el)
    return () => seen.disconnect()
  }, [])
  return [ref, width] as const
}

/** The round times of an axis; the parent is as wide as the window. With `now`, those under its “Now” label are left out. */
export function Ticks({ view, width, now }: { view: Window; width: number; now?: number }) {
  const [from, to] = view
  const x = (t: number) => ((t - from) / (to - from)) * width
  const step = stepFor(to - from, width / 88)
  const label = now !== undefined && now > from && now < to ? x(now) : null
  return ticks(view, step).map((t) => {
    const midnight = clock(t) === '00:00'
    if (x(t) < 22 || x(t) > width - 22 || (label !== null && Math.abs(x(t) - label) < 44)) return null
    return (
      <span key={t} className={`rt-tick num${midnight && step < DAY ? ' is-day' : ''}`} style={{ left: x(t) }}>
        {midnight ? new Date(t).toLocaleDateString('en-GB', { day: 'numeric', month: 'short' }) : clock(t)}
      </span>
    )
  })
}

const TIP_WIDTH = 290

/** What the pointer is over, beside it. */
export function ChartTip({ x, y, children }: { x: number; y: number; children: ReactNode }) {
  const below = y < window.innerHeight * 0.6
  return (
    <div className="rt-tip" aria-hidden="true" style={{ left: Math.max(8, Math.min(window.innerWidth - TIP_WIDTH - 8, x + 14)), ...(below ? { top: y + 18 } : { bottom: window.innerHeight - y + 14 }) }}>
      {children}
    </div>
  )
}

type Fact = [name: string, value: ReactNode]
export const bad = (n: number) => <span className="fail">{num(Math.round(n))}</span>

export function Facts({ of }: { of: (Fact | false)[] }) {
  return (
    <dl className="rt-facts">
      {of.map(
        (f) =>
          f && (
            <div key={f[0]}>
              <dt>{f[0]}</dt>
              <dd className="num">{f[1]}</dd>
            </div>
          ),
      )}
    </dl>
  )
}

/** What the hover says of one bar of a run that has several. */
export function goFacts(e: Execution, goes: Go[], nth: number, now: number): (Fact | false)[] {
  const go = goes[nth]
  const first = nth === 0
  const open = nth === goes.length - 1 && !e.completed_at
  return [
    [first ? 'First run' : 'Retried', at(go.start)],
    goes.length > 2 && !first && ['Retry', `${nth} of ${goes.length - 1}`],
    [open ? 'Running for' : 'Took', duration(go.end - go.start)],
    [first ? 'Jobs' : 'Jobs run again', num(go.jobs)],
    ['Completed', num(go.completed)],
    go.failed > 0 && [first ? 'Failed' : 'Failed again', bad(go.failed)],
    // The rest of the run, which this retry did not run: why its bar may be red.
    go.stood.failed > go.failed && ['Not retried', bad(go.stood.failed - go.failed)],
    e.completed_at !== null && ['Whole run took', duration(lengthOf(e, now))],
  ]
}

/** What it says of one bar for several parts of a run, when the run went on after them. */
export const partsFacts = ({ from, to, stood: [{ total, done, failed }] }: Item): (Fact | false)[] => [
  ['From', at(from)],
  ['To', at(to)],
  ['Jobs', `${num(done + failed)} of ${num(total)}`],
  failed > 0 && ['Failed jobs', bad(failed)],
]

/** What the hover and the side panel both say of a run. */
export function runFacts(e: Execution, now: number): (Fact | false)[] {
  const end = finishAt(e, now)
  const retried = reopenedAt(e)
  return [
    ['Started', `${at(startOf(e))}, ${triggerLabel(e.triggered_by).toLowerCase()}`],
    [e.completed_at ? 'Took' : 'Running for', duration(lengthOf(e, now))],
    retried !== null && ['Retried', at(retried)],
    ['Jobs', noJobs(e) ? jobCount(e) : `${num(e.jobs.completed + e.jobs.deduplicated + e.jobs.failed)} of ${num(e.total_jobs)}`],
    e.jobs.failed > 0 && ['Failed jobs', bad(e.jobs.failed)],
    e.records_known && ['Records out', short(e.records_out)],
    end !== null && ['Done at about', at(end)],
  ]
}
