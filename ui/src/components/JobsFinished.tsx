import { useState, type ReactNode } from 'react'
import type { Counted, Told } from '../api/runs'
import { clock, num, rate, short } from '../lib/format'
import { DAY, floorTo, nextStep, stepFor, successRate, type Bucket, type Totals, type Window } from '../lib/timeline'
import { ChartTip, Facts, Ticks, at, bad, spanText, useWidth } from './chartParts'
import { DayNotRead } from './DayNotRead'
import { rangeText, type TimeRange } from './TimeRangeBar'
import { Card, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { Skeleton } from '@/components/ui/skeleton'

const PEAK = 104

/** The jobs every pipeline finished in the range: how many, how well, and when. */
export function JobsFinished({ counted: { data: counted, counting, error }, time }: { counted: Told<Counted>; time: TimeRange }) {
  const { window: view, now } = time
  const [from, to] = view
  const [track, width] = useWidth()
  const [over, setOver] = useState<{ bucket: Bar; x: number; y: number } | null>(null)

  const x = (t: number) => ((t - from) / (to - from)) * width
  const total = counted?.total
  const before = counted?.before
  const compare = before && before.done + before.failed > 0 ? before : null

  const step = Math.max(counted?.step ?? 0, stepFor(to - from, Math.min(90, width / 9)))
  const buckets = (counted ? gathered(counted, step) : []).filter((b) => b.at < to && b.end > from)
  // The parts of a newly picked range that the last count did not reach: not known yet, which is not zero.
  const end = Math.min(to, now)
  const unknown: { side: string; at: Window }[] = []
  if (counting) {
    const [first, last] = counted?.window ?? [end, end]
    if (from < first) unknown.push({ side: 'before', at: [from, Math.min(first, end)] })
    if (last < end) unknown.push({ side: 'after', at: [Math.max(last, from), end] })
  }
  // No count yet is a placeholder, and none to be had a dash: never a number of the page's own.
  const figure = (say: (t: Totals) => ReactNode) => (total ? say(total) : error ? '—' : <Skeleton className="mt-1 h-6 w-16" />)
  const peak = Math.max(1, ...buckets.map((b) => b.done + b.failed))

  return (
    <Card render={<section />} aria-labelledby="h-jobs" data-guide="jobs">
      <CardHeader>
        <CardTitle><h2 id="h-jobs">Jobs finished</h2></CardTitle>
        <CardDescription className="num">{rangeText(time.range).toLowerCase()}, all pipelines</CardDescription>
      </CardHeader>
      <DayNotRead what="The jobs of this range" error={error} again={counted !== null} />
      <div className="jobs-body" aria-busy={counting}>
        <dl className="jobs-facts num">
          <div>
            <dt>Finished</dt>
            <dd>{figure((t) => num(t.done + t.failed))}</dd>
            {counted && compare && <dd>{compared(counted.total, compare, counted.window[1] - counted.window[0])}</dd>}
          </div>
          <div>
            <dt>Succeeded</dt>
            <dd>{figure((t) => rate(successRate(t)))}</dd>
            {compare && <dd>was {rate(successRate(compare))}</dd>}
          </div>
          <div>
            <dt>Failed</dt>
            <dd className={total?.failed ? 'fail' : undefined}>{figure((t) => num(t.failed))}</dd>
            {compare && <dd>was {num(compare.failed)}</dd>}
          </div>
          <div>
            <dt>Records out</dt>
            <dd>{figure((t) => short(t.records))}</dd>
            {compare && <dd>was {short(compare.records)}</dd>}
          </div>
        </dl>
        <div className="jobs-chart">
          <span className="jobs-peak num">
            {unknown.length > 0 ? 'counting…' : counted && `peak ${num(Math.round(peak))} per ${spanText(step).replace(/^1 /, '')}`}
          </span>
          <div className="jobs-bars" ref={track} style={{ height: PEAK }}>
            {unknown.map(({ side, at: [a, b] }) => (
              <div key={side} className="jobs-unknown" style={{ left: x(a), width: x(b) - x(a) }} />
            ))}
            {buckets.map((b) => {
              const jobs = b.done + b.failed
              const left = Math.max(0, x(b.at))
              const right = Math.min(width, x(Math.min(b.end, Math.max(now, b.at + 1))))
              if (jobs < 0.05 || right <= 0) return null
              return (
                <div
                  key={b.at}
                  className="jobs-bar"
                  style={{ left: left + 0.5, width: Math.max(1, right - left - 1), height: Math.max(2, (jobs / peak) * PEAK) }}
                  onPointerMove={(e) => setOver({ bucket: b, x: e.clientX, y: e.clientY })}
                  onPointerLeave={() => setOver(null)}
                >
                  {b.failed >= 0.5 && <i style={{ height: Math.max(2, (b.failed / peak) * PEAK) }} />}
                </div>
              )
            })}
          </div>
          <div className="jobs-axis" aria-hidden="true">
            <Ticks view={view} width={width} />
          </div>
        </div>
      </div>
      {over && (
        <ChartTip x={over.x} y={over.y}>
          <b>
            {at(over.bucket.at)} – {(step >= DAY ? at : clock)(over.bucket.end)}
          </b>
          <Facts of={[['Jobs finished', num(Math.round(over.bucket.done + over.bucket.failed))], ['Failed', over.bucket.failed >= 0.5 ? bad(over.bucket.failed) : '0']]} />
          {counted?.spread && <p className="muted">A run's jobs are spread evenly over the time it took.</p>}
        </ChartTip>
      )}
    </Card>
  )
}

interface Bar extends Bucket {
  end: number
}

/** Buckets put together into longer steps of the reader's clock, or as far off it as the buckets
 * are: the history's hours begin at half past in India, and no bar may cut one. */
function gathered({ buckets, step: counted }: Counted, step: number): Bar[] {
  const out = new Map<number, Bar>()
  for (const h of buckets) {
    const off = h.at - floorTo(h.at, counted)
    const start = floorTo(h.at - off, step)
    const b = out.get(start) ?? { at: start + off, end: nextStep(start, step) + off, done: 0, failed: 0 }
    out.set(start, { ...b, done: b.done + h.done, failed: b.failed + h.failed })
  }
  return [...out.values()]
}

function compared(total: Totals, before: Totals, past: number): string {
  const change = Math.round(((total.done + total.failed) / (before.done + before.failed)) * 100 - 100)
  const period = spanText(past)
  return change === 0 ? `same as the ${period} before` : `${num(Math.abs(change))}% ${change > 0 ? 'more' : 'less'} than the ${period} before`
}
