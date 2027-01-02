import { Fragment, createContext, memo, useCallback, useContext, useEffect, useLayoutEffect, useMemo, useRef, useState, type CSSProperties, type KeyboardEvent, type PointerEvent, type ReactNode, type RefObject } from 'react'
import { Link, useNavigate } from 'react-router-dom'
import { ChevronsDownUp, ChevronsUpDown } from 'lucide-react'
import type { Counted, Told } from '../api/runs'
import { useSettled } from '../lib/settled'
import type { Execution, Pipeline, Schedule } from '../api/types'
import { clock, countdown, duration, num, plural, rate } from '../lib/format'
import { jobCount, noJobs } from '../lib/noJobs'
import {
  HOUR,
  KINDS,
  MIN,
  NOTHING,
  added,
  finishAt,
  firesIn,
  goesOf,
  groupTimes,
  isClosest,
  isIn,
  jobsIn,
  kindOf,
  layOut,
  lengthOf,
  startOf,
  stripOf,
  stepFor,
  successRate,
  ticks,
  totalsOf,
  type Item,
  type Kind,
  type Totals,
  type Window,
} from '../lib/timeline'
import { StateBadge, stateLabel, useNow, useTicking } from './bits'
import { FolderToggle, useFolders } from './folders'
import { ChartTip, Facts, Ticks, at, bad, goFacts, partsFacts, runFacts, spanText, useWidth } from './chartParts'
import { Tip } from './Tip'
import type { TimeRange } from './TimeRangeBar'
import { Button } from '@/components/ui/button'
import { Card, CardAction, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Kbd } from '@/components/ui/kbd'

/** The kinds of bar the legend switches off and on. */
const BARS = [...KINDS, 'scheduled'] as const
type Bar = (typeof BARS)[number]
const barLabel = (bar: Bar) => (bar === 'scheduled' ? 'Scheduled' : stateLabel(bar))

const LANE = 22
const BAR_TOP = 9

/** What the pointer is over. */
type Over =
  | { kind: 'runs'; item: Item }
  | { kind: 'fires'; pipeline: string; fires: Fire[] }

interface Fire {
  at: number
  schedule: string
}

interface Row {
  name: string
  folder: string
  runs: Execution[]
  fires: Fire[]
  /** As the server counted them; null: it has not yet. */
  totals: Totals | null
  /** Whether jobs failed in the range. */
  failing: boolean
  active: boolean
  /** All its runs in the range had no jobs. */
  empty: boolean
}

/** The pipelines of a folder, or one that is in none. */
interface Group {
  folder: string
  rows: Row[]
}

/** Failing first, then running, then by name. */
const byNeed = (name: string, rows: Row[]) => [rows.some((r) => r.failing), rows.some((r) => r.active), name] as const
const inOrder = (a: ReturnType<typeof byNeed>, b: ReturnType<typeof byNeed>) => Number(b[0]) - Number(a[0]) || Number(b[1]) - Number(a[1]) || a[2].localeCompare(b[2])

const seconds = (t: number) => `${clock(t)}:${String(new Date(t).getSeconds()).padStart(2, '0')}`
/** Every run in the range on one axis, a row per pipeline under the folder of its file. Drag,
 * Ctrl + scroll and the keys change the range, which the page holds. */
export function RunTimeline({
  runs,
  counted: { data: counted, counting },
  note,
  pipelines,
  schedules,
  time,
  selected,
  look,
  onOpen,
}: {
  runs: Execution[]
  counted: Told<Counted>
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
  const { isClosed: closed, toggle, setAll } = useFolders('overview', 'open')

  const span = to - from
  const window = `${from} ${to}`
  const moving = useSettled(window) !== window

  // Oldest first: bars are laid out in the order they started.
  const sorted = useMemo(() => runs.toSorted((a, b) => startOf(a) - startOf(b)), [runs])
  const wanted = filter.trim().toLowerCase()
  // Made anew only when the clock or the range moves: a row is drawn again when its fires are.
  const due = useMemo(() => schedules.map((s) => ({ pipeline: s.pipeline_name, fires: firesIn(s, [from, to], now).map((t): Fire => ({ at: t, schedule: s.schedule_name })) })), [schedules, from, to, now])
  const catalog = useMemo(() => new Map(pipelines.map((p) => [p.name, p])), [pipelines])
  const named = (name: string) => !wanted || name.toLowerCase().includes(wanted) || (catalog.get(name)?.folder ?? '').toLowerCase().includes(wanted)

  const known = sorted.filter((e) => named(e.pipeline_name))
  const inView = known.filter((e) => isIn(e, view, now))
  const shown = inView.filter((e) => !hidden.has(kindOf(e)))
  const count: Record<Bar, number> = { completed: 0, empty: 0, running: 0, partial: 0, failed: 0, paused: 0, cancelled: 0, scheduled: 0 }
  for (const e of inView) count[kindOf(e)]++
  const fires = new Map<string, Fire[]>()
  for (const s of due) {
    if (!named(s.pipeline)) continue
    count.scheduled += s.fires.length
    if (s.fires.length) fires.set(s.pipeline, [...(fires.get(s.pipeline) ?? []), ...s.fires])
  }

  // A row's numbers are of all its pipeline did in the range: the filters choose what is drawn.
  const byPipeline = new Map<string, Execution[]>()
  for (const e of inView) {
    const mine = byPipeline.get(e.pipeline_name)
    if (mine) mine.push(e)
    else byPipeline.set(e.pipeline_name, [e])
  }
  const names = new Set([...shown.map((e) => e.pipeline_name), ...(hidden.has('scheduled') ? [] : fires.keys())])
  const rows: Row[] = [...names].map((name) => {
    const all = byPipeline.get(name) ?? []
    const mine = all.filter((e) => !hidden.has(kindOf(e)))
    // The server names only the pipelines that finished a job.
    const totals = counted && (counted.pipelines.get(name) ?? NOTHING)
    return {
      name,
      folder: catalog.get(name)?.folder ?? '',
      runs: mine,
      fires: hidden.has('scheduled') ? [] : (fires.get(name) ?? []).toSorted((a, b) => a.at - b.at),
      totals,
      // By its runs until then, so the rows do not change places once it is counted.
      failing: (totals ?? totalsOf(all, view, now)).failed > 0,
      active: mine.some((e) => !e.completed_at),
      empty: all.length > 0 && all.every((e) => kindOf(e) === 'empty'),
    }
  })
  const byFolder = new Map<string, Group>()
  for (const row of rows.toSorted((a, b) => inOrder(byNeed(a.name, [a]), byNeed(b.name, [b])))) {
    const key = row.folder ? `${row.folder}/` : row.name
    const group = byFolder.get(key)
    if (group) group.rows.push(row)
    else byFolder.set(key, { folder: row.folder, rows: [row] })
  }
  const groups = [...byFolder].toSorted(([a, x], [b, y]) => inOrder(byNeed(a, x.rows), byNeed(b, y.rows))).map(([, g]) => g)
  const folders = groups.filter((g) => g.folder).map((g) => g.folder)
  // What a filter finds is shown, in a closed folder too.
  const isClosed = (folder: string) => !wanted && closed(folder)
  const allClosed = folders.every(closed)

  // The same functions at every render, for the rows are drawn again only when what they show changes.
  const navigate = useNavigate()
  const latest = useRef({ time, onOpen, navigate })
  useEffect(() => {
    latest.current = { time, onOpen, navigate }
  })
  const openRun = useCallback((e: Execution) => latest.current.onOpen(e), [])
  const zoomTo = useCallback((a: number, b: number) => {
    const margin = Math.max((b - a) * 0.08, MIN / 2)
    latest.current.time.show([a - margin, b + margin])
  }, [])
  // The list is cut by when a run was created, which is not when it began.
  const listRuns = useCallback((of: Execution[]) => {
    const created = of.map((e) => Date.parse(e.created_at))
    latest.current.navigate(`/executions?${new URLSearchParams({ pipeline: of[0].pipeline_name, range: `${Math.min(...created)}-${Math.max(...created) + 1}` })}`)
  }, [])

  return (
    <Card className="rt pb-0" render={<section />} aria-labelledby="h-timeline" data-counting={counting ? '' : undefined} data-guide="timeline">
      {/* The legend stays on one line; the note beside it wraps instead. */}
      <CardHeader className="has-data-[slot=card-action]:grid-cols-[minmax(150px,1fr)_minmax(0,max-content)]">
        <CardTitle><h2 id="h-timeline">Timeline</h2></CardTitle>
        <CardDescription className="num whitespace-normal">
          {plural(shown.length, 'run')} · {spanText(span)} in view{note && <> · {note}</>}
        </CardDescription>
        <CardAction className="rt-legend" role="group" aria-label="Show runs by state">
          {BARS.map((k) => (
            <button
              key={k}
              type="button"
              aria-pressed={!hidden.has(k)}
              title={hidden.has(k) ? `Show ${barLabel(k).toLowerCase()} runs` : `Hide ${barLabel(k).toLowerCase()} runs`}
              onClick={() => {
                const next = new Set(hidden)
                if (!next.delete(k)) next.add(k)
                setHidden(next)
              }}
            >
              <i className={`rt-${k}`} aria-hidden="true" />
              {barLabel(k)} <span className="num">{num(count[k])}</span>
            </button>
          ))}
        </CardAction>
      </CardHeader>

      <Plot time={time} axis={axis} width={width}>
        <div className="rt-row rt-axis">
          <div className="rt-name">
            <Input type="search" placeholder="Filter pipelines" aria-label="Filter pipelines" value={filter} onChange={(e) => setFilter(e.target.value)} />
            {folders.length > 1 && (
              <Tip text={allClosed ? 'Open all folders' : 'Close all folders'}>
                <Button variant="ghost" size="icon" aria-label={allClosed ? 'Open all folders' : 'Close all folders'} disabled={Boolean(wanted)} onClick={() => setAll(folders, !allClosed)}>
                  {allClosed ? <ChevronsUpDown aria-hidden="true" /> : <ChevronsDownUp aria-hidden="true" />}
                </Button>
              </Tip>
            )}
          </div>
          <div className="rt-track" ref={axis}>
            <Ticks view={view} width={width} now={now} />
            {now > from && now < to && (
              <span className="rt-flag is-now" style={{ left: ((now - from) / span) * width }}>
                Now
              </span>
            )}
          </div>
          <div className="rt-end">
            <span>Failed</span>
            <span>Success</span>
          </div>
        </div>

        {groups.map((g) => (
          <Fragment key={g.folder ? `${g.folder}/` : g.rows[0].name}>
            {g.folder && (
              <FolderRow group={g} closed={isClosed(g.folder)} fixed={Boolean(wanted)} dim={Boolean(look && !g.rows.some((r) => look.includes(r.name)))} view={view} width={width} now={now} onToggle={() => toggle(g.folder)} />
            )}
            {!isClosed(g.folder) &&
              g.rows.map((r) => (
                <PipelineRow key={r.name} {...r} dim={Boolean(look && !look.includes(r.name))} view={view} width={width} now={now} moving={moving} selected={r.runs.some((e) => e.execution_id === selected) ? selected : null} zoomTo={zoomTo} listRuns={listRuns} onOpen={openRun} />
              ))}
          </Fragment>
        ))}
        {rows.length === 0 && (
          <p className="empty">No run in this range{wanted || hidden.size > 0 ? ' matches the filters' : ''}. Zoom out or go back to live.</p>
        )}
      </Plot>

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
    </Card>
  )
}

/** What the bars tell the plot when the pointer is over one. */
const TellOver = createContext<(o: Over | null) => void>(() => undefined)

/** The plot and all the pointer does on it: the line under it, the range it draws, its tip, the
 * wheel and the keys. What the pointer does is state of this part alone, and the rows (`children`)
 * are made by its parent, so they are not drawn again at every move. */
function Plot({ time, axis, width, children }: { time: TimeRange; axis: RefObject<HTMLDivElement | null>; width: number; children: ReactNode }) {
  const { window: view, now } = time
  const [from, to] = view
  const span = to - from
  const x = (t: number) => ((t - from) / span) * width
  const [over, setOver] = useState<Over | null>(null)
  const plot = useRef<HTMLDivElement>(null)
  const [pointer, setPointer] = useState<{ x: number; clientX: number; clientY: number } | null>(null)
  const [drag, setDrag] = useState<{ x: number; at: number; on: boolean } | null>(null)
  const dragged = useRef(false)
  /** Whether the first of several quick clicks was on a bar. */
  const onBar = useRef(false)
  const focused = useRef<Element | null>(null)

  // The bar that had the focus may be gone at another zoom. The keys go on from the plot.
  useLayoutEffect(() => {
    if (!focused.current || focused.current.isConnected) return
    focused.current = null
    if (document.activeElement === document.body) plot.current!.focus({ preventScroll: true })
  })
  // Until it is a drag the plot does not hold the pointer, which may be let go anywhere.
  const pressed = drag !== null
  useEffect(() => {
    if (!pressed) return
    const end = () => setDrag(null)
    window.addEventListener('pointerup', end)
    return () => window.removeEventListener('pointerup', end)
  }, [pressed])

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
      plot.current?.setPointerCapture(e.pointerId)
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
  const fine = (t: number) => (span < HOUR ? seconds(t) : at(t))

  return (
    <TellOver value={setOver}>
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
          if (e.detail < 2) onBar.current = !dragged.current && (e.target as Element).closest('.rt-bar') !== null
          // The click that ends a drag is not a click on the bar under it. A double click on a bar is
          // one click: what lies there after the first may do something else.
          if (!dragged.current && !(e.detail > 1 && onBar.current)) return
          dragged.current = false
          e.stopPropagation()
        }}
        onDoubleClick={(e) => {
          const p = spot(e.clientX)
          if (p.inside && !onBar.current && !(e.target as Element).closest('button, input, a')) time.zoom(2, p.at)
        }}
        onKeyDown={keys}
        onFocus={(e) => (focused.current = e.target)}
        onBlur={() => (focused.current = null)}
      >
        {children}
        <div className="rt-over" aria-hidden="true">
          {now < to && <div className="rt-future" style={{ left: Math.max(0, x(now)) }} />}
          {now > from && now < to && <div className="rt-now" style={{ left: x(now) }} />}
          {pointer && !drag?.on && <div className="rt-cross" style={{ left: pointer.x }} />}
          {pointer && drag?.on && <div className="rt-brush" style={{ left: Math.min(pointer.x, drag.x), width: Math.abs(pointer.x - drag.x) }} />}
        </div>
        {pointer && (
          <div className="rt-over is-axis" aria-hidden="true">
            {drag?.on ? (
              <Flag at={(pointer.x + drag.x) / 2} width={width}>
                {`${fine(from + (Math.min(pointer.x, drag.x) / width) * span)} – ${fine(from + (Math.max(pointer.x, drag.x) / width) * span)}`}
              </Flag>
            ) : (
              <Flag at={pointer.x} width={width}>
                {fine(from + (pointer.x / width) * span)}
              </Flag>
            )}
          </div>
        )}
      </div>
      {over && pointer && !drag?.on && (
        <ChartTip x={pointer.clientX} y={pointer.clientY}>
          <Told over={over} view={view} />
        </ChartTip>
      )}
    </TellOver>
  )
}

/** Whether two arrays or plain objects hold the same things. */
const alike = (a: unknown, b: unknown): boolean => {
  if (Object.is(a, b)) return true
  if (typeof a !== 'object' || typeof b !== 'object' || !a || !b) return false
  const [mine, other] = [Object.entries(a), b as Record<string, unknown>]
  return mine.length === Object.keys(b).length && mine.every(([k, v]) => Object.is(v, other[k]))
}
/** The lists of a row are made anew at each render of the page, of the same runs. `a` is what was
 * last drawn, so a row left as it was catches up at the first render that does not hold it back. */
const sameRow = (a: DrawnRowProps, b: DrawnRowProps) =>
  (b.away && b.moving) || (Object.keys(a) as (keyof DrawnRowProps)[]).every((k) => k === 'away' || k === 'moving' || alike(a[k], b[k]))

interface DrawnRowProps extends Row {
  dim: boolean
  view: Window
  width: number
  now: number
  /** The run whose panel is open, when it is one of this row's. */
  selected: string | null
  zoomTo: (a: number, b: number) => void
  listRuns: (of: Execution[]) => void
  onOpen: (e: Execution) => void
  row: RefObject<HTMLDivElement | null>
  /** Far off the screen. */
  away: boolean
  /** The range has not stopped yet. */
  moving: boolean
}

/** The scheduled runs too close together to be told apart, as one. */
function firesTogether(fires: Fire[], view: Window, width: number): Fire[][] {
  let taken = 0
  return groupTimes(fires.map((f) => f.at), view, width).map((g) => fires.slice(taken, (taken += g.length)))
}

/** A row on the screen is drawn at every step of a zoom or a move. Most rows are far off it: they
 * are drawn once, where it stops. */
function PipelineRow(props: Omit<DrawnRowProps, 'row' | 'away'>) {
  const [row, away] = useAway()
  return <DrawnRow {...props} row={row} away={away} />
}

/** One pipeline's runs. An event about another's, every second while anything runs, leaves it as it is. */
const DrawnRow = memo(function DrawnRow({ name, folder, runs, fires, totals, empty, dim, view, width, now, selected, zoomTo, listRuns, onOpen, row }: DrawnRowProps) {
  const [from, to] = view
  const x = (t: number) => ((t - from) / (to - from)) * width
  const { items, lanes } = layOut(runs, view, width, now)
  const place = (left: number, w: number, lane = 0): CSSProperties => ({ left, width: w, top: BAR_TOP + lane * LANE })
  const pointed = usePointed()
  const height = 14 + lanes * LANE

  return (
    <div className={`rt-row${folder ? ' is-inside' : ''}${dim ? ' is-dim' : ''}`} data-pipeline={name} ref={row} style={{ containIntrinsicHeight: height }}>
      <div className="rt-name">
        <Link to={`/pipelines/${name}`} title={name}>
          {name}
        </Link>
      </div>
      <div className="rt-track" style={{ height }}>
        <Lines view={view} width={width} />
        {now > from &&
          now < to &&
          items.map((i) => {
            const [e] = i.runs
            return i.runs.length === 1 && i.last && e.state === 'running' && <Eta key={e.execution_id} e={e} left={x(now)} x={x} width={width} place={(left, w) => place(left, w, i.lane)} />
          })}
        {items.map((i) =>
          i.runs.length > 1 ? (
            <Many key={`${i.runs[0].execution_id} ${i.from}`} item={i} style={place(i.left, i.width, i.lane)} pointed={pointed} onClick={() => (isClosest(view) ? listRuns(i.runs) : zoomTo(i.from, i.to))} does={blockDoes(view)} />
          ) : (
            <One key={`${i.runs[0].execution_id} ${i.from}`} e={i.runs[0]} item={i} now={now} on={selected === i.runs[0].execution_id} style={place(i.left, i.width, i.lane)} pointed={pointed} onOpen={onOpen} />
          ),
        )}
        {firesTogether(fires, view, width).map((f) => {
          const last = f[f.length - 1].at
          const w = f.length > 1 ? Math.max(x(last) - x(f[0].at) + 8, 12) : 10
          return (
            <button
              key={f[0].at}
              type="button"
              className="rt-bar rt-scheduled is-many num"
              style={place(x(f[0].at), w)}
              aria-label={`${name}: ${f.length > 1 ? `${f.length} scheduled runs from` : 'scheduled at'} ${at(f[0].at)}`}
              onClick={() => (f.length > 1 ? zoomTo(f[0].at, last) : undefined)}
              {...pointed({ kind: 'fires', pipeline: name, fires: f })}
            >
              {f.length > 1 && w > 20 && num(f.length)}
            </button>
          )
        })}
      </div>
      <End totals={totals} empty={empty} />
    </div>
  )
}, sameRow)

/** The round times, down a row. */
function Lines({ view, width }: { view: Window; width: number }) {
  const [from, to] = view
  return ticks(view, stepFor(to - from, width / 88)).map((t) => <i key={t} className="rt-line" style={{ left: ((t - from) / (to - from)) * width }} />)
}

/** Whether a row is far off the screen. It is marked too: the browser then leaves its bars alone (run-timeline.css). */
function useAway() {
  const row = useRef<HTMLDivElement>(null)
  const [away, setAway] = useState(false)
  useEffect(() => {
    const seen = new IntersectionObserver(
      (all) => {
        const off = !all.at(-1)!.isIntersecting
        row.current?.toggleAttribute('data-away', off)
        setAway(off)
      },
      { rootMargin: '300px' },
    )
    seen.observe(row.current!)
    return () => seen.disconnect()
  }, [])
  return [row, away] as const
}

/** What the bars of a row do under the pointer. A bar that is taken away hears no leave: its card goes with it. */
function usePointed(): Pointed {
  const tell = useContext(TellOver)
  const bar = useRef<Element | null>(null)
  const point = (el: Element | null, o: Over | null) => {
    bar.current = el
    tell(o)
  }
  useLayoutEffect(() => {
    if (bar.current && !bar.current.isConnected) point(null, null)
  })
  useLayoutEffect(() => () => void (bar.current && tell(null)), [tell])
  return (o) => ({ onPointerEnter: (e) => point(e.currentTarget, o), onPointerLeave: () => point(null, null) })
}

/** A folder of pipelines: closed, it says when any of them ran and whether one failed. */
function FolderRow({ group, closed, fixed, dim, view, width, now, onToggle }: { group: Group; closed: boolean; fixed: boolean; dim: boolean; view: Window; width: number; now: number; onToggle: () => void }) {
  const { folder, rows } = group
  const totals = rows.reduce<Totals | null>((sum, r) => sum && r.totals && added(sum, r.totals), NOTHING)
  return (
    <div className={`rt-row rt-folder${dim ? ' is-dim' : ''}`} data-folder={folder}>
      <div className="rt-name">
        <FolderToggle folder={folder} count={rows.length} closed={closed} disabled={fixed} onToggle={onToggle} />
      </div>
      <div className="rt-track">
        <Lines view={view} width={width} />
        {closed && stripOf(rows.flatMap((r) => r.runs), view, width, now).map((b) => <i key={`${b.kind}${b.left}`} className={`rt-strip rt-${b.kind}`} style={{ left: b.left, width: b.width }} />)}
      </div>
      <End totals={totals} />
    </div>
  )
}

function End({ totals, empty = false }: { totals: Totals | null; empty?: boolean }) {
  if (!totals) return <div className="rt-end" />
  return (
    <div className="rt-end">
      <span className="fail num">{totals.failed > 0 && num(totals.failed)}</span>
      <span className={totals.failed > 0 ? 'num' : 'muted num'}>{empty ? 'No jobs' : rate(successRate(totals))}</span>
    </div>
  )
}

/** How many of the runs of a bar had ended badly by then, and how. */
function endsOf({ stood }: Item) {
  const of = (kind: Kind) => stood.filter((s) => s.kind === kind).length
  return { failed: of('failed'), partly: of('partial'), cancelled: of('cancelled'), empty: of('empty') }
}

type Pointed = (o: Over) => { onPointerEnter: (e: PointerEvent) => void; onPointerLeave: () => void }

/** The pale end of a running bar: where the run finishes if it goes on as it does now. */
function Eta({ e, left, x, width, place }: { e: Execution; left: number; x: (t: number) => number; width: number; place: (left: number, w: number) => CSSProperties }) {
  // By the time as it is: a few seconds are a good part of a run that has just begun.
  const right = useTicking((now) => {
    const end = finishAt(e, now)
    return end === null || end - now < 20_000 ? null : Math.round(x(end))
  })
  const until = useTicking((now) => at(finishAt(e, now) ?? now))
  if (right === null) return null
  const cut = right > width
  const w = Math.min(right, width) - left
  return (
    <span className={`rt-eta num${cut ? ' is-cut' : ''}`} style={place(left, w)} aria-hidden="true">
      {w > 66 && `${cut ? 'until' : 'done'} ${until}`}
    </span>
  )
}

/** The accessible name of a run's bar, or of its `nth` part when a retry opened it again. */
function nameOf(e: Execution, nth: number | null, now: number): string {
  const goes = goesOf(e, now)
  if (nth !== null && goes.length > 0) {
    const { start, end, jobs, failed: bad, stood } = goes[nth]
    const which = nth === 0 ? 'First run' : `Retry ${nth} of ${goes.length - 1}`
    return `${e.pipeline_name}: ${which}, ${barLabel(stood.kind)}, started ${at(start)}, ${duration(end - start)}, ${plural(jobs, 'job')}${bad ? `, ${num(bad)} failed` : ''}`
  }
  return `${e.pipeline_name}: ${e.state === 'pending' ? 'Planning' : barLabel(kindOf(e))}, started ${at(startOf(e))}, ${duration(lengthOf(e, now))}${kindOf(e) === 'empty' ? '' : `, ${jobCount(e)}`}${e.jobs.failed ? `, ${num(e.jobs.failed)} failed` : ''}`
}

function One({ e, item, now, on, style, pointed, onOpen }: { e: Execution; item: Item; now: number; on: boolean; style: CSSProperties; pointed: Pointed; onOpen: (e: Execution) => void }) {
  const { nth } = item
  const [{ kind, failed, done: completed }] = item.stood
  const done = completed + failed
  const counts = item.last && !e.completed_at && !noJobs(e) && e.total_jobs > 0
  // Words, not places: they stay while the range moves.
  const ended = useMemo(() => (e.completed_at ? nameOf(e, nth, now) : null), [e, now, nth])
  const label = useTicking((time) => ended ?? nameOf(e, nth, time), ended === null)
  const some = nth === null && !item.last && `${e.pipeline_name}: ${barLabel(kind)}, ${at(item.from)} to ${at(item.to)}${failed ? `, ${num(failed)} failed` : ''}`
  return (
    <button type="button" className={`rt-bar rt-${kind}${on ? ' is-on' : ''}`} style={style} aria-label={some || label} aria-pressed={on} data-run={e.execution_id} onClick={() => onOpen(e)} {...pointed({ kind: 'runs', item })}>
      {counts && item.width > 96 && <span className="num">{`${num(done)} / ${num(e.total_jobs)}`}</span>}
      {counts && item.width > 46 && item.width <= 96 && <span className="num">{`${Math.floor((done / e.total_jobs) * 100)}%`}</span>}
      {kind === 'empty' && item.width > 58 && <span>No jobs</span>}
      {kind === 'partial' && item.width > 72 && <span className="num">{num(failed)} failed</span>}
      {failed > 0 && kind !== 'failed' && <u aria-hidden="true" style={kind === 'partial' ? { width: `${(failed / done) * 100}%` } : undefined} />}
    </button>
  )
}

/** What a click on several runs does. As close as the zoom gets, they are still one bar. */
const blockDoes = (view: Window) => (isClosest(view) ? 'list them' : 'zoom in on them')

function Many({ item, style, pointed, does, onClick }: { item: Item; style: CSSProperties; pointed: Pointed; does: string; onClick: () => void }) {
  const { failed, partly, cancelled, empty } = endsOf(item)
  const kind = empty === item.runs.length ? 'empty' : failed + cancelled < item.runs.length ? 'completed' : failed > 0 ? 'failed' : 'cancelled'
  const first = item.runs[0]
  return (
    <button
      type="button"
      className={`rt-bar rt-${kind} is-many num`}
      style={style}
      aria-label={`${first.pipeline_name}: ${item.runs.length} runs from ${at(item.from)}, ${failed} failed${partly ? `, ${partly} partly failed` : ''}${cancelled ? `, ${cancelled} cancelled` : ''}${empty ? `, ${empty} without jobs` : ''}. ${does[0].toUpperCase()}${does.slice(1)}`}
      onClick={onClick}
      {...pointed({ kind: 'runs', item })}
    >
      {item.width > 18 && num(item.runs.length)}
      {failed + partly > 0 && kind !== 'failed' && <u aria-hidden="true" />}
    </button>
  )
}

/** A time on the axis, kept inside it. */
function Flag({ at: px, width, children }: { at: number; width: number; children: string }) {
  const ref = useRef<HTMLSpanElement>(null)
  const [half, setHalf] = useState(24)
  useLayoutEffect(() => {
    if (ref.current?.offsetWidth) setHalf(ref.current.offsetWidth / 2 + 2)
    // Its figures are all as wide as each other, so it is measured only when it has more of them.
  }, [children.length])
  return (
    <span ref={ref} className="rt-flag num" style={{ left: Math.min(Math.max(px, half), width - half) }}>
      {children}
    </span>
  )
}

function Told({ over, view }: { over: Over; view: Window }) {
  const now = useNow(1000)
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
  const { runs, stood, nth, from, to, last } = over.item
  const [e] = runs
  if (runs.length > 1) {
    const total = runs.reduce((sum, r) => {
      const t = jobsIn(r, view, now)
      return { ...sum, done: sum.done + t.done, failed: sum.failed + t.failed }
    }, NOTHING)
    const { failed, partly, cancelled, empty } = endsOf(over.item)
    return (
      <>
        <b>{e.pipeline_name}</b>
        <Facts
          of={[
            ['Runs', num(runs.length)],
            failed > 0 && ['Failed runs', bad(failed)],
            partly > 0 && ['Partly failed runs', bad(partly)],
            cancelled > 0 && ['Cancelled runs', num(cancelled)],
            empty > 0 && ['Runs without jobs', num(empty)],
            ['Jobs finished', num(total.done + total.failed)],
            ['From', at(from)],
            ['To', at(to)],
          ]}
        />
        <p className="dim">Click to {blockDoes(view)}</p>
      </>
    )
  }
  const goes = goesOf(e, now)
  return (
    <>
      <div className="rt-tip-head">
        <b>{e.pipeline_name}</b>
        <StateBadge state={stood[0].kind} />
      </div>
      <Facts of={nth !== null && goes.length > 0 ? goFacts(e, goes, nth, now) : nth === null && !last ? partsFacts(over.item) : runFacts(e, now)} />
    </>
  )
}
