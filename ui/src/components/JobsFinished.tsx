import { useState } from 'react'
import type { Counted } from '../api/runs'
import type { Execution } from '../api/types'
import { clock, num, rate, short } from '../lib/format'
import { DAY, MIN, floorTo, isIn, jobsOverTime, nextStep, stepFor, successRate, totalsOf, type Bucket, type Totals, type Window } from '../lib/timeline'
import { ChartTip, Facts, Ticks, at, bad, spanText, useWidth } from './chartParts'
import { rangeText, type TimeRange } from './TimeRangeBar'
import { Card, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'

const PEAK = 104

/** The jobs every pipeline finished in the range: how many, how well, and when. */
export function JobsFinished({
  runs,
  since,
  counted,
  counting,
  time,
}: {
  runs: Execution[]
  /** Every run created since then is in `runs`. */
  since: number
  counted: Counted | null
  /** The range is still being counted: `counted` is of the one before. */
  counting: boolean
  time: TimeRange
}) {
  const { window: view, now } = time
  const [from, to] = view
  const [track, width] = useWidth()
  const [over, setOver] = useState<{ bucket: Bucket; x: number; y: number } | null>(null)

  const x = (t: number) => ((t - from) / (to - from)) * width
  const past = Math.min(to, now) - from
  const total = counted?.total ?? totalsOf(runs, view, now)
  const before = counted ? counted.before : past > 0 && since <= from - past + MIN && from - past >= now - time.reach ? totalsOf(runs, [from - past, from], now) : null
  const compare = before && before.done + before.failed > 0 ? before : null

  const least = stepFor(to - from, Math.min(90, width / 9))
  const step = counted ? Math.max(counted.step, least) : least
  const buckets = counted ? gathered(counted.buckets, step).filter((b) => b.at < to && nextStep(b.at, step) > from) : jobsOverTime(runs.filter((e) => isIn(e, view, now)), view, step, now)
  // The parts of a newly picked range that the last count did not reach: not known yet, which is not zero.
  const end = Math.min(to, now)
  const unknown: { side: string; at: Window }[] = []
  if (counting && counted) {
    const [first, last] = counted.window
    if (from < first) unknown.push({ side: 'before', at: [from, Math.min(first, end)] })
    if (last < end) unknown.push({ side: 'after', at: [Math.max(last, from), end] })
  }
  const peak = Math.max(1, ...buckets.map((b) => b.done + b.failed))

  return (
    <Card render={<section />} aria-labelledby="h-jobs" data-guide="jobs">
      <CardHeader>
        <CardTitle><h2 id="h-jobs">Jobs finished</h2></CardTitle>
        <CardDescription className="num">{rangeText(time.range).toLowerCase()}, all pipelines</CardDescription>
      </CardHeader>
      <div className="jobs-body" aria-busy={counting}>
        <dl className="jobs-facts num">
          <div>
            <dt>Finished</dt>
            <dd>{num(total.done + total.failed)}</dd>
            {compare && <dd>{compared(total, compare, counted ? counted.window[1] - counted.window[0] : past)}</dd>}
          </div>
          <div>
            <dt>Succeeded</dt>
            <dd>{rate(successRate(total))}</dd>
            {compare && <dd>was {rate(successRate(compare))}</dd>}
          </div>
          <div>
            <dt>Failed{counted?.attempts && ' attempts'}</dt>
            <dd className={total.failed ? 'fail' : undefined}>{num(total.failed)}</dd>
            {compare && <dd>was {num(compare.failed)}</dd>}
          </div>
          <div>
            <dt>Records out</dt>
            <dd>{short(total.records)}</dd>
            {compare && <dd>was {short(compare.records)}</dd>}
          </div>
        </dl>
        <div className="jobs-chart">
          <span className="jobs-peak num">
            {unknown.length > 0 ? 'counting…' : `peak ${num(Math.round(peak))} per ${spanText(step).replace(/^1 /, '')}`}
          </span>
          <div className="jobs-bars" ref={track} style={{ height: PEAK }}>
            {unknown.map(({ side, at: [a, b] }) => (
              <div key={side} className="jobs-unknown" style={{ left: x(a), width: x(b) - x(a) }} />
            ))}
            {buckets.map((b) => {
              const jobs = b.done + b.failed
              const left = Math.max(0, x(b.at))
              const right = Math.min(width, x(Math.min(nextStep(b.at, step), Math.max(now, b.at + 1))))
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
            {at(over.bucket.at)} – {(step >= DAY ? at : clock)(nextStep(over.bucket.at, step))}
          </b>
          <Facts of={[['Jobs finished', num(Math.round(over.bucket.done + over.bucket.failed))], ['Failed', over.bucket.failed >= 0.5 ? bad(over.bucket.failed) : '0']]} />
          {!counted && <p className="muted">A run's jobs are spread evenly over the time it took.</p>}
        </ChartTip>
      )}
    </Card>
  )
}

/** Buckets put together into longer steps. */
function gathered(parts: Bucket[], step: number): Bucket[] {
  const out = new Map<number, Bucket>()
  for (const h of parts) {
    const start = floorTo(h.at, step)
    const b = out.get(start) ?? { at: start, done: 0, failed: 0 }
    out.set(start, { at: start, done: b.done + h.done, failed: b.failed + h.failed })
  }
  return [...out.values()]
}

function compared(total: Totals, before: Totals, past: number): string {
  const change = Math.round(((total.done + total.failed) / (before.done + before.failed)) * 100 - 100)
  const period = spanText(past)
  return change === 0 ? `same as the ${period} before` : `${num(Math.abs(change))}% ${change > 0 ? 'more' : 'less'} than the ${period} before`
}
