import { useEffect, useRef, useState, useSyncExternalStore, type ReactNode } from 'react'
import { Check, Copy, PackageOpen, X } from 'lucide-react'
import { serverNow } from '../api/client'
import type { Execution, ExecutionState, JobState } from '../api/types'
import { JOB_STATES } from '../api/types'
import { useBarMoves } from '../lib/barMoves'
import { copyText } from '../lib/clipboard'
import { Empty as EmptyRoot, EmptyDescription, EmptyHeader, EmptyTitle } from '@/components/ui/empty'
import { Skeleton as Shimmer } from '@/components/ui/skeleton'
import { stringify } from '../lib/exactJson'
import { num, pct, plural } from '../lib/format'
import { jobCount, NO_JOBS_LABEL, noJobs } from '../lib/noJobs'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Badge } from '@/components/ui/badge'
import { Popover, PopoverContent, PopoverTitle, PopoverTrigger } from '@/components/ui/popover'

/** `partial`: a failed run, some of whose jobs went well (`kindOf`). `empty`: completed, with no jobs to run. */
type Shown = ExecutionState | JobState | 'partial' | 'empty'

const STATE_LABEL: Record<Shown, string> = {
  pending: 'Pending',
  dispatched: 'Dispatched',
  running: 'Running',
  paused: 'Paused',
  completed: 'Completed',
  failed: 'Failed',
  partial: 'Partly failed',
  empty: 'No jobs',
  cancelled: 'Cancelled',
  deduplicated: 'Deduplicated',
}

/** `public/logo.svg`, drawn in the main color. */
export function Logo() {
  return (
    <svg className="wordmark-mark" viewBox="0 0 32 32" fill="none" stroke="currentColor" strokeWidth="2.8" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
      <path d="M27.2 10.2A12.6 12.6 0 1 0 28.4 18" />
      <path d="M24.6 19.4 28.6 15l2.2 5.4" fill="currentColor" strokeWidth="1.6" />
      <path d="M9 13.4c4-2.9 9.6-2.9 13.6 0M10.8 17.6c3-2.1 7-2.1 10 0M12.8 21.6c1.8-1.2 4.2-1.2 6 0" />
    </svg>
  )
}

export function StateBadge({ state }: { state: Shown }) {
  return (
    <Badge variant="outline" className="gap-1.5" data-state={state}>
      <i className={`seg-${state} size-1.5 rounded-full`} aria-hidden="true" />
      {STATE_LABEL[state]}
    </Badge>
  )
}

export const stateLabel = (s: Shown) => STATE_LABEL[s]

/** Characters that changed since the last render flip in, like a split-flap board. */
export function Flap({ value, className }: { value: string; className?: string }) {
  const prev = useRef(value)
  const [changed, setChanged] = useState<boolean[]>([])
  useEffect(() => {
    if (prev.current !== value) {
      const old = prev.current.padStart(value.length)
      setChanged([...value].map((c, i) => c !== old[i]))
      prev.current = value
      const t = window.setTimeout(() => setChanged([]), 400)
      return () => window.clearTimeout(t)
    }
  }, [value])
  return (
    <span className={`flap ${className ?? ''}`} aria-label={value}>
      {[...value].map((c, i) => (
        <span key={`${i}-${c}-${changed[i] ? 'f' : 's'}`} className={changed[i] ? 'flip' : undefined} aria-hidden="true">
          {c === ' ' ? ' ' : c}
        </span>
      ))}
    </span>
  )
}

export function JobFlow({ e, large }: { e: Pick<Execution, 'jobs' | 'total_jobs' | 'state' | 'plan_complete'>; large?: boolean }) {
  const total = Math.max(1, e.total_jobs)
  const shown = JOB_STATES.filter((s) => e.jobs[s] > 0)
  const bar = useBarMoves<HTMLDivElement>(Object.fromEntries(shown.map((s) => [s, e.jobs[s] / total])))
  return (
    <div
      ref={bar}
      className={`flow ${large ? 'flow-lg' : ''}`}
      role="img"
      aria-label={shown
        .map((s) => `${num(e.jobs[s])} ${s}`)
        .join(', ') || jobCount(e)}
    >
      {shown.map((s) => <span key={s} className={`seg-${s}`} style={{ width: `${(e.jobs[s] / total) * 100}%` }} />)}
    </div>
  )
}

/** Beside a run's state: it ended (or waits) with an empty plan, which its state alone does not say. */
export function NoJobsTag() {
  return (
    <Badge variant="secondary">
      <PackageOpen aria-hidden="true" />
      {NO_JOBS_LABEL.none}
    </Badge>
  )
}

/** Beside a run's state: its jobs ended well without these, which wait to be run again. */
export function FailedRecordsTag({ count }: { count: number }) {
  return (
    <Badge variant="secondary" className="num gap-1.5">
      <i className="seg-failed size-1.5 rounded-full" aria-hidden="true" />
      {plural(count, 'record')} failed
    </Badge>
  )
}

/** A run's jobs in a list: its bar and how many, or a clear word when there are none. */
export function JobsCell({ e, children }: { e: Execution; children?: ReactNode }) {
  if (noJobs(e) === 'none') return <NoJobsTag />
  return (
    <>
      <JobFlow e={e} />
      <span className="sub num">
        {jobCount(e)}
        {children}
      </span>
    </>
  )
}

/** On the page of a run that planned no job. `state` is `paused` while it waits to be resumed. */
export function NoJobsCallout({ state, action }: { state: ExecutionState; action?: ReactNode }) {
  return (
    <Alert role="note">
      <PackageOpen size={16} aria-hidden="true" />
      <AlertDescription>
        <strong>This run has no jobs.</strong> The source had nothing to process for these parameters, so nothing was sent.
        {state === 'paused' ? ' Resume ends the run.' : ' If you expected data, check the parameters and the source.'}
      </AlertDescription>
      {action && <div className="actions">{action}</div>}
    </Alert>
  )
}

export function Capacity({ used, max, label }: { used: number; max: number; label?: string }) {
  const percent = Math.min(100, pct(used, max))
  const track = useBarMoves<HTMLDivElement>({ used: percent / 100 })
  return (
    <div className="capacity">
      <div ref={track} className="capacity-track" role="meter" aria-valuemin={0} aria-valuemax={max} aria-valuenow={used} aria-label="Jobs in flight">
        <div className="capacity-fill" style={{ width: `${percent}%` }} />
      </div>
      <span className="capacity-label num">{label ?? `${num(used)} / ${num(max)} in flight`}</span>
    </div>
  )
}

/** `name`: what is copied, where the text is too long to be read out. */
export function CopyText({ text, name, children }: { text: string; name?: string; children?: ReactNode }) {
  const [result, setResult] = useState<'copied' | 'failed' | null>(null)
  const reset = useRef(0)
  useEffect(() => () => window.clearTimeout(reset.current), [])
  const copy = async (button: Element) => {
    setResult((await copyText(text, button)) ? 'copied' : 'failed')
    window.clearTimeout(reset.current)
    reset.current = window.setTimeout(() => setResult(null), 1200)
  }
  const said = result === 'copied' ? 'Copied' : result === 'failed' ? 'Could not copy' : null
  return (
    <button
      type="button"
      className="copy"
      data-result={result ?? undefined}
      onClick={(ev) => {
        ev.stopPropagation()
        void copy(ev.currentTarget)
      }}
      aria-label={said ?? `Copy ${name ?? text}`}
      title={said ?? 'Copy'}
    >
      {children ?? <span className="mono">{text}</span>}
      {result === 'copied' ? <Check size={13} /> : result === 'failed' ? <X size={13} /> : <Copy size={13} />}
    </button>
  )
}

export function Spark({ values, width = 96, height = 24, color }: { values: number[]; width?: number; height?: number; color?: string }) {
  const max = Math.max(0, ...values) || 1
  const step = width / Math.max(1, values.length - 1)
  const d = values.map((v, i) => `${i === 0 ? 'M' : 'L'}${(i * step).toFixed(1)},${(height - 2 - (v / max) * (height - 4)).toFixed(1)}`).join(' ')
  return (
    <svg className="spark" width={width} height={height} style={{ color }} aria-hidden="true">
      <path d={d} />
    </svg>
  )
}

/** Finished attempts of jobs per interval, the failed ones on top of the bar. A job that is retried
 * counts once for each. */
export function JobBars({ days, per }: { days: { at: string; jobs: number; failed: number }[]; per: 'hour' | 'day' }) {
  const max = Math.max(1, ...days.map((d) => d.jobs))
  return (
    <div className="minibars" role="img" aria-label={`Job attempts per ${per}, failed in red`}>
      {days.map((d) => (
        <span key={d.at} title={`${new Date(d.at).toLocaleString('en-GB')}: ${plural(d.jobs, 'attempt')}, ${num(d.failed)} failed`}>
          <i className="ok" style={{ height: `${((d.jobs - d.failed) / max) * 100}%` }} />
          <i className="bad" style={{ height: `${(d.failed / max) * 100}%` }} />
        </span>
      ))}
    </div>
  )
}

export function Skeleton({ rows = 4 }: { rows?: number }) {
  return (
    <div className="grid gap-3 p-4" aria-busy="true" aria-label="Loading">
      {Array.from({ length: rows }, (_, i) => (
        <Shimmer key={i} className="h-4" style={{ width: `${90 - (i % 3) * 18}%` }} />
      ))}
    </div>
  )
}

export function Empty({ title, children, action }: { title: string; children?: ReactNode; action?: ReactNode }) {
  return (
    <EmptyRoot className="gap-3 py-12">
      <EmptyHeader className="max-w-md">
        <EmptyTitle>
          <h3>{title}</h3>
        </EmptyTitle>
        {children && <EmptyDescription>{children}</EmptyDescription>}
      </EmptyHeader>
      {action}
    </EmptyRoot>
  )
}

/** Data arrives after a short delay, like a real request, so loading states are exercised. */
export function useLoaded(key: unknown, ms = 350): boolean {
  const [loaded, setLoaded] = useState(false)
  useEffect(() => {
    setLoaded(false)
    const t = window.setTimeout(() => setLoaded(true), ms)
    return () => window.clearTimeout(t)
  }, [key, ms])
  return loaded
}

const movedOn = (now: number, next: number, least: number) => (Math.abs(next - now) < least && new Date(next).getDate() === new Date(now).getDate() ? now : next)

/** The time now, by the server's clock: what it is compared with was written by that one. For what
 * is drawn to scale it stays as it is until it is `least` ms off, or another day; words need `useTicking`. */
export function useNow(intervalMs = 1000, least = 0): number {
  const [now, setNow] = useState(() => serverNow())
  const latest = useRef(least)
  useEffect(() => {
    latest.current = least
    // Zoomed in, a pixel is less time than it was.
    if (least > 0) setNow((now) => movedOn(now, serverNow(), least))
  }, [least])
  useEffect(() => {
    const t = window.setInterval(() => {
      const next = serverNow()
      setNow((now) => movedOn(now, next, latest.current))
    }, intervalMs)
    return () => window.clearInterval(t)
  }, [intervalMs])
  return now
}

const tickers = new Set<() => void>()
let ticking: number | undefined
let tickedAt = serverNow()

/** One clock for every `useTicking`, however many there are. */
function onTick(tick: () => void) {
  tickers.add(tick)
  ticking ??= window.setInterval(() => {
    tickedAt = serverNow()
    tickers.forEach((t) => t())
  }, 1000)
  return () => {
    tickers.delete(tick)
    if (tickers.size > 0) return
    window.clearInterval(ticking)
    ticking = undefined
  }
}

const never = () => () => undefined

/** The time of the last tick. It stands still in between: React asks again after each render, and
 * would go on rendering for an answer that is new each time. While nothing ticks it is set here. */
function lastTick(): number {
  const now = serverNow()
  if (ticking === undefined && Math.abs(now - tickedAt) >= 1000) tickedAt = now
  return tickedAt
}

/** What `say` makes of the time now, by the server's clock: asked each second (not when `ticks` is
 * false), and only another answer draws the component again. */
export function useTicking<T extends string | number | null>(say: (now: number) => T, ticks = true): T {
  return useSyncExternalStore(ticks ? onTick : never, () => say(lastTick()))
}

/** A time in words that go on with the clock ("4 min ago"): `as` words it, and only a change of the
 * words draws it again. What stands around it need not be drawn for that. */
export function TimeText({ of, as }: { of: string; as: (iso: string, now: number) => string }) {
  return useTicking((now) => as(of, now))
}

const PARAM_SHOWN = 40

function ParamTag({ name, value }: { name: string; value: string }) {
  const tag = (
    <>
      <span className="k">{name}</span>=<span className="v">{value.length > PARAM_SHOWN ? `${value.slice(0, PARAM_SHOWN)}…` : value}</span>
    </>
  )
  if (value.length <= PARAM_SHOWN) return <span className="param-tag mono">{tag}</span>
  return (
    <Popover>
      <PopoverTrigger className="param-tag mono" title="Show the whole value">
        {tag}
      </PopoverTrigger>
      <PopoverContent align="start" className="w-96 p-4">
        <PopoverTitle className="mono">{name}</PopoverTitle>
        <pre className="mono max-h-72 overflow-y-auto text-xs whitespace-pre-wrap [overflow-wrap:anywhere]">{value}</pre>
      </PopoverContent>
    </Popover>
  )
}

/** Runtime params as key=value tags, so a long payload wraps between pairs. A long value is cut; its tag opens the whole of it. */
export function ParamTags({ params }: { params: Record<string, unknown> }) {
  const entries = Object.entries(params)
  if (entries.length === 0) return <span className="dim">no params</span>
  return (
    <span className="param-tags">
      {entries.map(([k, v]) => (
        <ParamTag key={k} name={k} value={typeof v === 'string' ? v : stringify(v)} />
      ))}
    </span>
  )
}
