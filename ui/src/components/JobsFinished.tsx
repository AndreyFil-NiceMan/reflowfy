import { useState } from 'react'
import type { Counted } from '../api/runs'
import type { Execution } from '../api/types'
import { clock, num, rate, short } from '../lib/format'
import { DAY, MIN, isIn, jobsOverTime, stepFor, successRate, totalsOf, type Bucket, type Totals } from '../lib/timeline'
import { Facts, Ticks, Tip, at, bad, spanText, useWidth } from './RunTimeline'
import { rangeText, type TimeRange } from './TimeRangeBar'
import { Card, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'

const PEAK = 104

/** The jobs every pipeline finished in the range: how many, how well, and when. */
export function JobsFinished({
  runs,
  since,
  counted,
  time,
}: {
  runs: Execution[]
  /** Every run created since then is in `runs`. */
  since: number
  counted: Counted | null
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
  const buckets = counted ? gathered(counted.buckets, step) : jobsOverTime(runs.filter((e) => isIn(e, view, now)), view, step, now)
  const peak = Math.max(1, ...buckets.map((b) => b.done + b.failed))

  return (
    <Card render={<section />} aria-labelledby="h-jobs" data-guide="jobs">
      <CardHeader>
        <CardTitle><h2 id="h-jobs">Jobs finished</h2></CardTitle>
        <CardDescription className="num">{rangeText(time.range).toLowerCase()}, all pipelines</CardDescription>
      </CardHeader>
      <div className="jobs-body">
        <dl className="jobs-facts num">
          <div>
            <dt>Finished</dt>
            <dd>{num(total.done + total.failed)}</dd>
            {compare && <dd>{compared(total, compare, past)}</dd>}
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
            peak {num(Math.round(peak))} per {spanText(step).replace(/^1 /, '')}
          </span>
          <div className="jobs-bars" ref={track} style={{ height: PEAK }}>
            {buckets.map((b) => {
              const jobs = b.done + b.failed
              const left = Math.max(0, x(b.at))
              const right = Math.min(width, x(Math.min(b.at + step, Math.max(now, b.at + 1))))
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
            <Ticks view={view} width={width} now={now} />
          </div>
        </div>
      </div>
      {over && (
        <Tip x={over.x} y={over.y}>
          <b>
            {at(over.bucket.at)} – {step >= DAY ? at(over.bucket.at + step) : clock(over.bucket.at + step)}
          </b>
          <Facts of={[['Jobs finished', num(Math.round(over.bucket.done + over.bucket.failed))], ['Failed', over.bucket.failed >= 0.5 ? bad(over.bucket.failed) : '0']]} />
          {!counted && <p className="muted">A run's jobs are spread evenly over the time it took.</p>}
        </Tip>
      )}
    </Card>
  )
}

/** Buckets put together into longer steps. */
function gathered(parts: Bucket[], step: number): Bucket[] {
  const out = new Map<number, Bucket>()
  for (const h of parts) {
    const offset = new Date(h.at).getTimezoneOffset() * MIN
    const start = Math.floor((h.at - offset) / step) * step + offset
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
