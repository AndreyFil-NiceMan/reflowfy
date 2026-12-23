import { useState } from 'react'
import type { ThroughputBucket } from '../api/types'
import { clock, num } from '../lib/format'

/** The first round number the bars fit under, whose half is a whole number of jobs too. */
function axisTop(max: number): number {
  for (let unit = 1; ; unit *= 10) for (const step of [2, 4, 10]) if (max <= step * unit) return step * unit
}

/** Jobs finished over time, a bar per bucket. How long a bucket is comes from the data: hours from
 * the manager, 10 minutes from the runs in hand. */
export function ThroughputChart({ data, incident }: { data: ThroughputBucket[]; incident: { at: string; label: string } | null }) {
  const [hover, setHover] = useState<number | null>(null)
  const W = 720
  const H = 220
  const pad = { l: 40, r: 8, t: 22, b: 24 }
  const iw = W - pad.l - pad.r
  const ih = H - pad.t - pad.b
  const max = Math.max(0, ...data.map((d) => d.completed + d.failed))
  const top = axisTop(max)
  const bw = iw / Math.max(1, data.length)
  const bucketMs = data.length > 1 ? Date.parse(data[1].at) - Date.parse(data[0].at) : 3_600_000
  const per = bucketMs === 3_600_000 ? 'hour' : `${Math.round(bucketMs / 60_000)} minutes`
  const hours = Math.round((bucketMs * data.length) / 3_600_000)
  const y = (v: number) => pad.t + ih - (v / top) * ih
  const ticks = [0, top / 2, top]
  const onsetIdx = incident ? data.findIndex((d) => Date.parse(d.at) >= Date.parse(incident.at)) : -1
  const h = hover !== null ? data[hover] : null

  return (
    <div style={{ position: 'relative' }}>
      <svg className="chart" viewBox={`0 0 ${W} ${H}`} role="img" aria-label={`Jobs finished per ${per} over the last ${hours === 1 ? 'hour' : `${hours} hours`}. Peak ${num(max)}.${incident ? ` ${incident.label} at ${clock(incident.at)}.` : ''}`}>
        <defs>
          <pattern id="hatch-fail" width="5" height="5" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
            <rect width="5" height="5" fill="var(--surface)" />
            <rect width="2" height="5" fill="var(--fail)" />
          </pattern>
        </defs>
        {ticks.map((t) => (
          <g key={t}>
            <line className="gridline" x1={pad.l} x2={W - pad.r} y1={y(t)} y2={y(t)} />
            <text x={pad.l - 8} y={y(t) + 4} textAnchor="end">
              {num(t)}
            </text>
          </g>
        ))}
        {data.map((d, i) => {
          const x = pad.l + i * bw + 1
          const w = Math.max(1, bw - 2)
          return (
            <g key={d.at}>
              <rect className="bar-ok" x={x} width={w} y={y(d.completed)} height={pad.t + ih - y(d.completed)} opacity={hover === null || hover === i ? 1 : 0.55} />
              {d.failed > 0 && (
                <rect className="bar-fail" x={x} width={w} y={y(d.completed + d.failed)} height={y(d.completed) - y(d.completed + d.failed)} />
              )}
              {i % 6 === 0 && (
                <text x={x + w / 2} y={H - 6} textAnchor="middle">
                  {clock(d.at)}
                </text>
              )}
              <rect
                className="hover-col"
                x={pad.l + i * bw}
                width={bw}
                y={pad.t}
                height={ih}
                onMouseEnter={() => setHover(i)}
                onMouseLeave={() => setHover(null)}
              />
            </g>
          )
        })}
        {onsetIdx >= 0 && incident && (
          <g>
            <line className="onset" x1={pad.l + onsetIdx * bw} x2={pad.l + onsetIdx * bw} y1={pad.t - 6} y2={pad.t + ih} />
            <text className="onset-label" x={pad.l + onsetIdx * bw - 6} y={pad.t - 10} textAnchor="end">
              {clock(incident.at)} {incident.label}
            </text>
          </g>
        )}
      </svg>
      <div className="legend" style={{ marginTop: 8 }}>
        <span>
          <i style={{ background: 'var(--main-text)' }} /> Jobs finished
        </span>
        <span>
          <i style={{ background: 'var(--hatch-fail)' }} /> Jobs failed
        </span>
        <span className="dim" style={{ marginLeft: 'auto' }} aria-live="polite">
          {h ? `${clock(h.at)}–${clock(Date.parse(h.at) + bucketMs)}: ${num(h.completed)} finished, ${num(h.failed)} failed` : `Per ${per}, all pipelines`}
        </span>
      </div>
    </div>
  )
}
