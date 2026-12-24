import { useEffect, useLayoutEffect, useMemo, useRef, useState, type CSSProperties, type KeyboardEvent, type PointerEvent, type ReactNode } from 'react'
import { Link } from 'react-router-dom'
import type { Counted } from '../api/runs'
import type { Execution, Pipeline, Schedule } from '../api/types'
import { clock, countdown, dayClock, duration, num, rate, short, triggerLabel } from '../lib/format'
import { jobCount, noJobs } from '../lib/noJobs'
import {
  DAY,
  HOUR,
  KINDS,
  MIN,
  NOTHING,
  endOf,
  finishAt,
  firesIn,
  groupTimes,
  isIn,
  jobsIn,
  jobsOverTime,
  kindOf,
  layOut,
  startOf,
  stepFor,
  successRate,
  ticks,
  totalsOf,
  type Bucket,
  type Item,
  type Totals,
  type Window,
} from '../lib/timeline'
import { StateBadge } from './bits'
import type { TimeRange } from './TimeRangeBar'
import { Card, CardAction, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Kbd } from '@/components/ui/kbd'

/** The kinds of bar the legend switches off and on. */
const BARS = [...KINDS, 'scheduled'] as const
type Bar = (typeof BARS)[number]
const LABEL: Record<Bar, string> = {
  completed: 'Completed',
  running: 'Running',
  failed: 'Failed',
  paused: 'Paused',
  cancelled: 'Cancelled',
  scheduled: 'Scheduled',
}

const LANE = 22
const BAR_TOP = 9
const PEAK = 66

/** What the pointer is over. */
type Over =
  | { kind: 'runs'; runs: Execution[] }
  | { kind: 'fires'; pipeline: string; fires: Fire[] }
  | { kind: 'bucket'; bucket: Bucket; step: number }

interface Fire {
  at: number
  schedule: string
}

interface Row {
  name: string
  folder: string
  items: Item[]
  lanes: number
  fires: Fire[][]
  totals: Totals
}

const at = (t: number) => {
  const text = dayClock(new Date(t).toISOString())
  return text.startsWith('Today') ? clock(t) : text
}
const seconds = (t: number) => `${clock(t)}:${String(new Date(t).getSeconds()).padStart(2, '0')}`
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
const plural = (n: number, word: string) => `${num(n)} ${word}${n === 1 ? '' : 's'}`

/** The width of an element, followed; a page with no layout (a test) gets a plausible one. */
function useWidth() {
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

/** Every run in the range on one axis, a row per pipeline, under the jobs they finished. Drag,
 * Ctrl + scroll and the keys change the range, which the page holds. */
export function RunTimeline({
  runs,
  since,
  counted,
  note,
  pipelines,
  schedules,
  time,
  selected,
  look,
  onOpen,
}: {
  runs: Execution[]
  /** Every run created since then is in `runs`. */
  since: number
  counted: Counted | null
  note?: ReactNode
  pipelines: Pipeline[]
  schedules: Schedule[]
  time: TimeRange
  selected: string | null
  /** Pipelines to bring forward; the other rows fade. */
  look: string[] | null
  onOpen: (e: Execution) => void
}) {
  const { window: view, now } = time
  const [from, to] = view
  const [axis, width] = useWidth()
  const [hidden, setHidden] = useState<ReadonlySet<Bar>>(new Set())
  const [filter, setFilter] = useState('')
  const [over, setOver] = useState<Over | null>(null)

  const x = (t: number) => ((t - from) / (to - from)) * width
  const span = to - from
  const nowIn = now > from && now < to

  // Oldest first: bars are laid out in the order they started.
  const sorted = useMemo(() => runs.toSorted((a, b) => startOf(a) - startOf(b)), [runs])
  const wanted = filter.trim().toLowerCase()
  const catalog = useMemo(() => new Map(pipelines.map((p) => [p.name, p])), [pipelines])
  const named = (name: string) => !wanted || name.toLowerCase().includes(wanted) || (catalog.get(name)?.folder ?? '').toLowerCase().includes(wanted)

  const known = sorted.filter((e) => named(e.pipeline_name))
  const inView = known.filter((e) => isIn(e, view, now))
  const shown = inView.filter((e) => !hidden.has(kindOf(e)))
  const count: Record<Bar, number> = { completed: 0, running: 0, failed: 0, paused: 0, cancelled: 0, scheduled: 0 }
  for (const e of inView) count[kindOf(e)]++
  const fires = new Map<string, Fire[]>()
  for (const s of schedules) {
    if (!named(s.pipeline_name)) continue
    const times = firesIn(s, view, now).map((t) => ({ at: t, schedule: s.schedule_name }))
    count.scheduled += times.length
    if (times.length) fires.set(s.pipeline_name, [...(fires.get(s.pipeline_name) ?? []), ...times])
  }

  // The server's counts are of every run: they stand only while nothing is filtered out.
  const all = !wanted && !KINDS.some((k) => hidden.has(k))
  const whole = all ? counted : null
  const total = whole?.total ?? totalsOf(shown, view, now)
  const past = Math.min(to, now) - from
  const before =
    whole?.before ??
    (!counted && past > 0 && since <= from - past + MIN && from - past >= now - time.reach
      ? totalsOf(known.filter((e) => !hidden.has(kindOf(e))), [from - past, from], now)
      : null)

  const byPipeline = new Map<string, Execution[]>()
  for (const e of shown) {
    const mine = byPipeline.get(e.pipeline_name)
    if (mine) mine.push(e)
    else byPipeline.set(e.pipeline_name, [e])
  }
  const names = new Set([...byPipeline.keys(), ...(hidden.has('scheduled') ? [] : fires.keys())])
  const active = (name: string) => (byPipeline.get(name) ?? []).some((e) => !e.completed_at)
  const rows: Row[] = [...names]
    .map((name) => {
      const mine = byPipeline.get(name) ?? []
      const due = hidden.has('scheduled') ? [] : (fires.get(name) ?? []).toSorted((a, b) => a.at - b.at)
      const groups = groupTimes(due.map((f) => f.at), view, width)
      let taken = 0
      return {
        name,
        folder: catalog.get(name)?.folder ?? '',
        ...layOut(mine, view, width, now),
        fires: groups.map((g) => due.slice(taken, (taken += g.length))),
        totals: whole?.pipelines.get(name) ?? totalsOf(mine, view, now),
      }
    })
    .sort((a, b) => Number(b.totals.failed > 0) - Number(a.totals.failed > 0) || Number(active(b.name)) - Number(active(a.name)) || a.name.localeCompare(b.name))

  const tick = stepFor(span, width / 88)
  const grid = ticks(view, tick)
  const step = whole ? Math.max(whole.step, stepFor(span, Math.min(90, width / 9))) : stepFor(span, Math.min(90, width / 9))
  const buckets = whole ? gathered(whole.buckets, step) : jobsOverTime(shown, view, step, now)
  const peak = Math.max(1, ...buckets.map((b) => b.done + b.failed))

  // ---- pointer, wheel and keys ----
  const plot = useRef<HTMLDivElement>(null)
  const [pointer, setPointer] = useState<{ x: number; clientX: number; clientY: number } | null>(null)
  const [drag, setDrag] = useState<{ x: number; at: number; on: boolean } | null>(null)
  const dragged = useRef(false)

  const spot = (clientX: number) => {
    const box = axis.current!.getBoundingClientRect()
    const px = Math.min(Math.max(clientX - box.left, 0), box.width)
    return { x: px, at: from + (px / (box.width || 1)) * span, inside: clientX >= box.left && clientX <= box.right }
  }
  const latest = useRef({ spot, time })
  useEffect(() => {
    latest.current = { spot, time }
  })
  // React's own wheel listener is passive, so it could not keep the page from zooming.
  useEffect(() => {
    const el = plot.current
    if (!el) return
    const wheel = (e: globalThis.WheelEvent) => {
      const { spot: where, time: t } = latest.current
      if (e.ctrlKey || e.metaKey) {
        e.preventDefault()
        t.zoom(Math.exp(Math.max(-60, Math.min(60, e.deltaY)) * 0.004), where(e.clientX).at, true)
      } else if (e.shiftKey || Math.abs(e.deltaX) > Math.abs(e.deltaY)) {
        e.preventDefault()
        t.move((e.deltaX || e.deltaY) * 0.0008, true)
      }
    }
    el.addEventListener('wheel', wheel, { passive: false })
    return () => el.removeEventListener('wheel', wheel)
  }, [])

  const down = (e: PointerEvent) => {
    dragged.current = false
    const p = spot(e.clientX)
    if (e.button !== 0 || !p.inside || (e.target as Element).closest('input, a')) return
    setDrag({ x: p.x, at: p.at, on: false })
  }
  const moved = (e: PointerEvent) => {
    const p = spot(e.clientX)
    if (drag && !drag.on && Math.abs(p.x - drag.x) > 5) {
      plot.current?.setPointerCapture?.(e.pointerId)
      setDrag({ ...drag, on: true })
      setOver(null)
    }
    setPointer(p.inside || drag ? { x: p.x, clientX: e.clientX, clientY: e.clientY } : null)
  }
  const up = (e: PointerEvent) => {
    if (drag?.on) {
      dragged.current = true
      const end = spot(e.clientX)
      if (Math.abs(end.x - drag.x) > 5) time.show([Math.min(end.at, drag.at), Math.max(end.at, drag.at)])
    }
    setDrag(null)
  }
  const keys = (e: KeyboardEvent) => {
    if (e.key === 'Escape' && drag) return setDrag(null)
    if (e.ctrlKey || e.metaKey || e.altKey || (e.target as Element).closest('input')) return
    const does: Record<string, () => void> = {
      '+': () => time.zoom(0.5),
      '=': () => time.zoom(0.5),
      '-': () => time.zoom(2),
      ArrowLeft: () => time.move(-0.25),
      ArrowRight: () => time.move(0.25),
      '0': () => time.follow(),
    }
    if (!does[e.key]) return
    e.preventDefault()
    does[e.key]()
  }

  const zoomTo = (a: number, b: number) => {
    const margin = Math.max((b - a) * 0.08, MIN / 2)
    time.show([a - margin, b + margin])
  }
  const pointed = (o: Over) => ({ onPointerEnter: () => !drag?.on && setOver(o), onPointerLeave: () => setOver(null) })
  const place = (left: number, w: number, lane = 0): CSSProperties => ({ left, width: w, top: BAR_TOP + lane * LANE })
  const lines = grid.map((t) => <i key={t} className="rt-line" style={{ left: x(t) }} />)
  const fine = (t: number) => (span < HOUR ? seconds(t) : at(t))

  return (
    <Card className="rt pb-0" render={<section />} aria-labelledby="h-timeline" data-guide="timeline">
      <CardHeader>
        <CardTitle><h2 id="h-timeline">Timeline</h2></CardTitle>
        <CardDescription className="num">
          {plural(shown.length, 'run')} · {spanText(span)} in view{note && <> · {note}</>}
        </CardDescription>
        <CardAction className="rt-legend" role="group" aria-label="Show runs by state">
          {BARS.map((k) => (
            <button
              key={k}
              type="button"
              aria-pressed={!hidden.has(k)}
              title={hidden.has(k) ? `Show ${LABEL[k].toLowerCase()} runs` : `Hide ${LABEL[k].toLowerCase()} runs`}
              onClick={() => {
                const next = new Set(hidden)
                if (!next.delete(k)) next.add(k)
                setHidden(next)
              }}
            >
              <i className={`rt-${k}`} aria-hidden="true" />
              {LABEL[k]} <span className="num">{num(count[k])}</span>
            </button>
          ))}
        </CardAction>
      </CardHeader>

      {/* The plot takes the keys once it is clicked, and from any bar in it that has the focus. The
          buttons of the range bar do the same. */}
      <div
        ref={plot}
        className={`rt-plot${drag?.on ? ' is-dragging' : ''}`}
        tabIndex={-1}
        role="group"
        aria-label="Run timeline. Plus and minus zoom, left and right arrows move, 0 goes back to live."
        onPointerDown={down}
        onPointerMove={moved}
        onPointerUp={up}
        onPointerCancel={() => setDrag(null)}
        onPointerLeave={() => !drag?.on && setPointer(null)}
        onClickCapture={(e) => {
          // The click that ends a drag is not a click on the bar under it.
          if (!dragged.current) return
          dragged.current = false
          e.stopPropagation()
        }}
        onDoubleClick={(e) => {
          const p = spot(e.clientX)
          if (p.inside && !(e.target as Element).closest('button, input, a')) time.zoom(2, p.at)
        }}
        onKeyDown={keys}
      >
        <div className="rt-row rt-axis">
          <div className="rt-name">
            <Input type="search" placeholder="Filter pipelines" aria-label="Filter pipelines" value={filter} onChange={(e) => setFilter(e.target.value)} />
          </div>
          <div className="rt-track" ref={axis}>
            {grid.map((t) => {
              const midnight = clock(t) === '00:00'
              if (x(t) < 22 || x(t) > width - 22 || (nowIn && Math.abs(x(t) - x(now)) < 44)) return null
              return (
                <span key={t} className={`rt-tick num${midnight && tick < DAY ? ' is-day' : ''}`} style={{ left: x(t) }}>
                  {midnight ? new Date(t).toLocaleDateString('en-GB', { day: 'numeric', month: 'short' }) : clock(t)}
                </span>
              )
            })}
            {nowIn && (
              <span className="rt-flag is-now" style={{ left: x(now) }}>
                Now
              </span>
            )}
          </div>
          <div className="rt-end">
            <span>Failed</span>
            <span>Success</span>
          </div>
        </div>

        <div className="rt-row rt-jobs">
          <div className="rt-name">
            <span>Jobs finished</span>
            <b className="num">{num(total.done + total.failed)}</b>
            <span className="num dim">{short(total.records)} records out</span>
            {before && before.done + before.failed > 0 && <span className="num dim">{compared(total, before, past)}</span>}
          </div>
          <div className="rt-track">
            {lines}
            <span className="rt-peak num">
              peak {num(Math.round(peak))} per {spanText(step).replace(/^1 /, '')}
            </span>
            {buckets.map((b) => {
              const jobs = b.done + b.failed
              const left = Math.max(0, x(b.at))
              const right = Math.min(width, x(Math.min(b.at + step, Math.max(now, b.at + 1))))
              if (jobs < 0.05 || right <= 0) return null
              return (
                <div key={b.at} className="rt-bucket" style={{ left: left + 0.5, width: Math.max(1, right - left - 1), height: Math.max(2, (jobs / peak) * PEAK) }} {...pointed({ kind: 'bucket', bucket: b, step })}>
                  {b.failed >= 0.5 && <i style={{ height: Math.max(2, (b.failed / peak) * PEAK) }} />}
                </div>
              )
            })}
          </div>
          <div className="rt-end">
            <span>Succeeded</span>
            <b className="num">{rate(successRate(total))}</b>
            <span className={total.failed ? 'fail num' : 'muted num'}>{num(total.failed)} failed{whole?.attempts && ' attempts'}</span>
            {before && successRate(before) !== null && <span className="num dim">was {rate(successRate(before))}</span>}
          </div>
        </div>

        {rows.map((r) => (
          <div key={r.name} className={`rt-row${look && !look.includes(r.name) ? ' is-dim' : ''}`} data-pipeline={r.name}>
            <div className="rt-name">
              <Link to={`/pipelines/${r.name}`} title={r.name}>
                {r.name}
                {r.folder && <small> {r.folder}/</small>}
              </Link>
            </div>
            <div className="rt-track" style={{ height: 14 + r.lanes * LANE }}>
              {lines}
              {nowIn &&
                r.items.map((i) => {
                  const end = i.runs.length === 1 ? finishAt(i.runs[0], now) : null
                  if (end === null || end - now < 20_000) return null
                  const left = x(now)
                  const cut = x(end) > width
                  const w = Math.min(x(end), width) - left
                  return (
                    <span key={i.runs[0].execution_id} className={`rt-eta num${cut ? ' is-cut' : ''}`} style={place(left, w, i.lane)} aria-hidden="true">
                      {w > 66 && `${cut ? 'until' : 'done'} ${at(end)}`}
                    </span>
                  )
                })}
              {r.items.map((i) =>
                i.runs.length > 1 ? (
                  <Many key={i.runs[0].execution_id} item={i} now={now} style={place(i.left, i.width, i.lane)} pointed={pointed} zoomTo={zoomTo} />
                ) : (
                  <One key={i.runs[0].execution_id} e={i.runs[0]} item={i} now={now} on={selected === i.runs[0].execution_id} style={place(i.left, i.width, i.lane)} pointed={pointed} onOpen={onOpen} />
                ),
              )}
              {r.fires.map((f) => {
                const last = f[f.length - 1].at
                const w = f.length > 1 ? Math.max(x(last) - x(f[0].at) + 8, 12) : 10
                return (
                  <button
                    key={f[0].at}
                    type="button"
                    className="rt-bar rt-scheduled is-many num"
                    style={place(x(f[0].at), w)}
                    aria-label={`${r.name}: ${f.length > 1 ? `${f.length} scheduled runs from` : 'scheduled at'} ${at(f[0].at)}`}
                    onClick={() => (f.length > 1 ? zoomTo(f[0].at, last) : undefined)}
                    {...pointed({ kind: 'fires', pipeline: r.name, fires: f })}
                  >
                    {f.length > 1 && w > 20 && num(f.length)}
                  </button>
                )
              })}
            </div>
            <div className="rt-end">
              <span className="fail num">{r.totals.failed > 0 && num(r.totals.failed)}</span>
              <span className={r.totals.failed > 0 ? 'num' : 'muted num'}>{rate(successRate(r.totals))}</span>
            </div>
          </div>
        ))}
        {rows.length === 0 && (
          <p className="empty">No run in this range{wanted || hidden.size > 0 ? ' matches the filters' : ''}. Zoom out or go back to live.</p>
        )}

        <div className="rt-over" aria-hidden="true">
          {now < to && <div className="rt-future" style={{ left: Math.max(0, x(now)) }} />}
          {nowIn && <div className="rt-now" style={{ left: x(now) }} />}
          {pointer && !drag?.on && <div className="rt-cross" style={{ left: pointer.x }} />}
          {pointer && drag?.on && <div className="rt-brush" style={{ left: Math.min(pointer.x, drag.x), width: Math.abs(pointer.x - drag.x) }} />}
        </div>
        {pointer && (
          <div className="rt-over is-axis" aria-hidden="true">
            {drag?.on ? (
              <Flag at={(pointer.x + drag.x) / 2} width={width}>
                {fine(from + (Math.min(pointer.x, drag.x) / width) * span)} – {fine(from + (Math.max(pointer.x, drag.x) / width) * span)}
              </Flag>
            ) : (
              <Flag at={pointer.x} width={width}>
                {fine(from + (pointer.x / width) * span)}
              </Flag>
            )}
          </div>
        )}
      </div>

      <p className="rt-foot">
        <span>
          <Kbd>Drag</Kbd> across the timeline to zoom in
        </span>
        <span>
          <Kbd>Ctrl</Kbd> + <Kbd>scroll</Kbd> zoom at the pointer
        </span>
        <span>
          <Kbd>Shift</Kbd> + <Kbd>scroll</Kbd> move in time
        </span>
        <span>
          <Kbd>Double-click</Kbd> zoom out
        </span>
      </p>
      {over && pointer && !drag?.on && (
        <Tip x={pointer.clientX} y={pointer.clientY}>
          <Told over={over} now={now} view={view} />
        </Tip>
      )}
    </Card>
  )
}

/** Hours put together into steps of whole hours. */
function gathered(hours: Bucket[], step: number): Bucket[] {
  const out = new Map<number, Bucket>()
  for (const h of hours) {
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

type Pointed = (o: Over) => { onPointerEnter: () => void; onPointerLeave: () => void }

function One({ e, item, now, on, style, pointed, onOpen }: { e: Execution; item: Item; now: number; on: boolean; style: CSSProperties; pointed: Pointed; onOpen: (e: Execution) => void }) {
  const kind = kindOf(e)
  const done = e.jobs.completed + e.jobs.deduplicated + e.jobs.failed
  const counts = !e.completed_at && !noJobs(e) && e.total_jobs > 0
  const label = `${e.pipeline_name}: ${e.state === 'pending' ? 'Planning' : LABEL[kind]}, started ${at(startOf(e))}, ${duration(endOf(e, now) - startOf(e))}, ${jobCount(e)}${e.jobs.failed ? `, ${num(e.jobs.failed)} failed` : ''}`
  return (
    <button type="button" className={`rt-bar rt-${kind}${on ? ' is-on' : ''}`} style={style} aria-label={label} aria-pressed={on} data-run={e.execution_id} onClick={() => onOpen(e)} {...pointed({ kind: 'runs', runs: [e] })}>
      {counts && item.width > 96 && <span className="num">{`${num(done)} / ${num(e.total_jobs)}`}</span>}
      {counts && item.width > 46 && item.width <= 96 && <span className="num">{`${Math.floor((done / e.total_jobs) * 100)}%`}</span>}
      {e.jobs.failed > 0 && kind !== 'failed' && <u aria-hidden="true" />}
    </button>
  )
}

function Many({ item, now, style, pointed, zoomTo }: { item: Item; now: number; style: CSSProperties; pointed: Pointed; zoomTo: (a: number, b: number) => void }) {
  const failed = item.runs.filter((e) => e.state === 'failed').length
  const first = item.runs[0]
  return (
    <button
      type="button"
      className={`rt-bar ${failed === item.runs.length ? 'rt-failed' : 'rt-completed'} is-many num`}
      style={style}
      aria-label={`${first.pipeline_name}: ${item.runs.length} runs from ${at(startOf(first))}, ${failed} failed. Zoom in on them`}
      onClick={() => zoomTo(startOf(first), Math.max(...item.runs.map((e) => endOf(e, now))))}
      {...pointed({ kind: 'runs', runs: item.runs })}
    >
      {item.width > 18 && num(item.runs.length)}
      {failed > 0 && failed < item.runs.length && <u aria-hidden="true" />}
    </button>
  )
}

/** A time on the axis, kept inside it. */
function Flag({ at: px, width, children }: { at: number; width: number; children: ReactNode }) {
  const ref = useRef<HTMLSpanElement>(null)
  const [half, setHalf] = useState(24)
  useLayoutEffect(() => {
    if (ref.current?.offsetWidth) setHalf(ref.current.offsetWidth / 2 + 2)
  }, [children])
  return (
    <span ref={ref} className="rt-flag num" style={{ left: Math.min(Math.max(px, half), width - half) }}>
      {children}
    </span>
  )
}

const TIP_WIDTH = 290

function Tip({ x, y, children }: { x: number; y: number; children: ReactNode }) {
  const below = y < window.innerHeight * 0.6
  return (
    <div className="rt-tip" aria-hidden="true" style={{ left: Math.max(8, Math.min(window.innerWidth - TIP_WIDTH - 8, x + 14)), ...(below ? { top: y + 18 } : { bottom: window.innerHeight - y + 14 }) }}>
      {children}
    </div>
  )
}

type Fact = [name: string, value: ReactNode]
const bad = (n: number) => <span className="fail">{num(Math.round(n))}</span>

function Facts({ of }: { of: (Fact | false)[] }) {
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

function Told({ over, now, view }: { over: Over; now: number; view: Window }) {
  if (over.kind === 'bucket') {
    const { bucket: b, step } = over
    return (
      <>
        <b>
          {at(b.at)} – {step >= DAY ? at(b.at + step) : clock(b.at + step)}
        </b>
        <Facts of={[['Jobs finished', num(Math.round(b.done + b.failed))], ['Failed', b.failed >= 0.5 ? bad(b.failed) : '0']]} />
        <p className="dim">A run's jobs are spread evenly over the time it took.</p>
      </>
    )
  }
  if (over.kind === 'fires') {
    const { fires } = over
    const first = fires[0].at
    const starts = `${at(first)}, in ${countdown(new Date(first).toISOString(), now)}`
    const which = [...new Set(fires.map((f) => f.schedule))].join(', ')
    return (
      <>
        <b>{over.pipeline}</b>
        <Facts of={fires.length > 1 ? [['Scheduled runs', num(fires.length)], ['First', starts], ['Last', at(fires[fires.length - 1].at)], ['Schedule', which]] : [['Scheduled', starts], ['Schedule', which]]} />
      </>
    )
  }
  const [e] = over.runs
  if (over.runs.length > 1) {
    const total = over.runs.reduce((sum, r) => {
      const t = jobsIn(r, view, now)
      return { ...sum, done: sum.done + t.done, failed: sum.failed + t.failed }
    }, NOTHING)
    const failed = over.runs.filter((r) => r.state === 'failed').length
    return (
      <>
        <b>{e.pipeline_name}</b>
        <Facts
          of={[
            ['Runs', num(over.runs.length)],
            failed > 0 && ['Failed runs', bad(failed)],
            ['Jobs finished', num(total.done + total.failed)],
            ['From', at(startOf(e))],
            ['To', at(Math.max(...over.runs.map((r) => endOf(r, now))))],
          ]}
        />
        <p className="dim">Click to zoom in on them</p>
      </>
    )
  }
  return (
    <>
      <div className="rt-tip-head">
        <b>{e.pipeline_name}</b>
        <StateBadge state={e.state} />
      </div>
      <Facts of={runFacts(e, now)} />
    </>
  )
}

/** What the hover and the side panel both say of a run. */
export function runFacts(e: Execution, now: number): (Fact | false)[] {
  const end = finishAt(e, now)
  return [
    ['Started', `${at(startOf(e))}, ${triggerLabel(e.triggered_by).toLowerCase()}`],
    [e.completed_at ? 'Took' : 'Running for', duration(endOf(e, now) - startOf(e))],
    ['Jobs', noJobs(e) ? jobCount(e) : `${num(e.jobs.completed + e.jobs.deduplicated + e.jobs.failed)} of ${num(e.total_jobs)}`],
    e.jobs.failed > 0 && ['Failed jobs', bad(e.jobs.failed)],
    e.records_known && ['Records out', short(e.records_out)],
    end !== null && ['Done at about', at(end)],
  ]
}

export { Facts }
