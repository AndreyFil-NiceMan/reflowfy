import { useEffect, useRef, useState, type ReactNode } from 'react'
import { Link } from 'react-router-dom'
import { Check, Copy, PackageOpen, X } from 'lucide-react'
import type { Execution, ExecutionState, JobState, Pipeline } from '../api/types'
import { JOB_STATES } from '../api/types'
import { useStore } from '../api/store'
import { copyText } from '../lib/clipboard'
import { num, pct, stationCodes } from '../lib/format'
import { jobCount, NO_JOBS_LABEL, noJobs } from '../lib/noJobs'

const STATE_LABEL: Record<ExecutionState | JobState, string> = {
  pending: 'Pending',
  dispatched: 'Dispatched',
  running: 'Running',
  paused: 'Paused',
  completed: 'Completed',
  failed: 'Failed',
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

export function StateBadge({ state }: { state: ExecutionState | JobState }) {
  return (
    <span className={`badge badge-${state}`}>
      <span className="dot" aria-hidden="true" />
      {STATE_LABEL[state]}
    </span>
  )
}

export const stateLabel = (s: ExecutionState | JobState) => STATE_LABEL[s]

/** The board's remark column: the same states, in board colours. */
export function Remark({ e }: { e: Execution }) {
  const map: Record<ExecutionState, [string, string]> = {
    running: ['remark-run', 'Running'],
    pending: ['remark-idle', 'Planning'],
    paused: ['remark-warn', 'Paused'],
    completed: ['remark-ok', 'Completed'],
    failed: ['remark-fail', 'Failed'],
    cancelled: ['remark-idle', 'Cancelled'],
  }
  const [cls, label] = map[e.state]
  const failing = e.state === 'running' && e.jobs.failed > 0
  return (
    <span className={`remark ${failing ? 'remark-fail' : cls}`}>
      {failing ? `Running · ${num(e.jobs.failed)} failed` : label}
    </span>
  )
}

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
  return (
    <div
      className={`flow ${large ? 'flow-lg' : ''}`}
      role="img"
      aria-label={JOB_STATES.filter((s) => e.jobs[s] > 0)
        .map((s) => `${num(e.jobs[s])} ${s}`)
        .join(', ') || jobCount(e)}
    >
      {JOB_STATES.map((s) =>
        e.jobs[s] > 0 ? <span key={s} className={`seg-${s}`} style={{ width: `${(e.jobs[s] / total) * 100}%` }} /> : null,
      )}
    </div>
  )
}

/** Beside a run's state: it ended (or waits) with an empty plan, which its state alone does not say. */
export function NoJobsTag() {
  return (
    <span className="badge badge-neutral">
      <PackageOpen size={13} aria-hidden="true" />
      {NO_JOBS_LABEL.none}
    </span>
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
    <div className="callout callout-info" role="note">
      <PackageOpen size={16} aria-hidden="true" />
      <div>
        <strong>This run has no jobs.</strong> The source had nothing to process for these parameters, so nothing was sent.
        {state === 'paused' ? ' Resume ends the run.' : ' If you expected data, check the parameters and the source.'}
      </div>
      {action && <div className="actions">{action}</div>}
    </div>
  )
}

export function Capacity({ used, max, label }: { used: number; max: number; label?: string }) {
  return (
    <div className="capacity">
      <div className="capacity-track" role="meter" aria-valuemin={0} aria-valuemax={max} aria-valuenow={used} aria-label="Jobs in flight">
        <div className="capacity-fill" style={{ width: `${Math.min(100, pct(used, max))}%` }} />
      </div>
      <span className="capacity-label num">{label ?? `${num(used)} / ${num(max)} in flight`}</span>
    </div>
  )
}

/** Record volumes on one fixed scale: a dot whose area grows with the order of magnitude. */
export function Magnitude({ n, color }: { n: number; color?: string }) {
  const mag = n <= 0 ? 0 : Math.min(7, Math.floor(Math.log10(n)))
  const size = 4 + mag * 2
  return (
    <span className="mag" style={{ color }}>
      <i style={{ width: size, height: size }} aria-hidden="true" />
      <span className="num">{num(n)}</span>
    </span>
  )
}

/** The pipeline's fixed station code, unique across the registry. */
export function usePlateCode(name: string): string {
  // Joined so the selector returns a stable string; no pipelines yet (a list that answered
  // before the catalog) is no names, not one empty name.
  const names = useStore((s) => s.pipelines.map((x) => x.name).join(','))
  return stationCodes(names ? names.split(',') : []).get(name) ?? name.slice(0, 3).toUpperCase()
}

/** The identity plate at row size, for boards and lists. */
export function MiniPlate({ name }: { name: string }) {
  return (
    <span className="mini-plate" aria-hidden="true">
      {usePlateCode(name)}
    </span>
  )
}

export function Plate({ p, link = true }: { p: Pipeline; link?: boolean }) {
  const code = usePlateCode(p.name)
  return (
    <div className="plate">
      <div className="plate-code" aria-hidden="true">
        {code}
      </div>
      <div>
        {link ? (
          <Link className="plate-name" to={`/pipelines/${p.name}`}>
            {p.name}
          </Link>
        ) : (
          <span className="plate-name">{p.name}</span>
        )}
        <div className="plate-route">
          <span className="mono">{p.folder}/</span>
          <span>·</span>
          <span>{p.source.type}</span>
          <span className="arrow" aria-label="to">→</span>
          <span>{p.destination.type}</span>
          {p.kind === 'push' && <span className="tag">push</span>}
        </div>
      </div>
    </div>
  )
}

export function CopyText({ text, children }: { text: string; children?: ReactNode }) {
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
      aria-label={said ?? `Copy ${text}`}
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

/** Finished jobs per interval, the failed ones on top of the bar. */
export function JobBars({ days, per }: { days: { at: string; jobs: number; failed: number }[]; per: 'hour' | 'day' }) {
  const max = Math.max(1, ...days.map((d) => d.jobs))
  return (
    <div className="minibars" role="img" aria-label={`Jobs per ${per}, failed in red`}>
      {days.map((d) => (
        <span key={d.at} title={`${new Date(d.at).toLocaleString('en-GB')}: ${num(d.jobs)} jobs, ${num(d.failed)} failed`}>
          <i className="ok" style={{ height: `${((d.jobs - d.failed) / max) * 100}%` }} />
          <i className="bad" style={{ height: `${(d.failed / max) * 100}%` }} />
        </span>
      ))}
    </div>
  )
}

export function Skeleton({ rows = 4 }: { rows?: number }) {
  return (
    <div style={{ display: 'grid', gap: 12, padding: 16 }} aria-busy="true" aria-label="Loading">
      {Array.from({ length: rows }, (_, i) => (
        <span key={i} className="skeleton" style={{ width: `${90 - (i % 3) * 18}%` }} />
      ))}
    </div>
  )
}

export function Empty({ title, children, action }: { title: string; children?: ReactNode; action?: ReactNode }) {
  return (
    <div className="empty">
      <h3>{title}</h3>
      {children && <p>{children}</p>}
      {action}
    </div>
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

export function useNow(intervalMs = 1000): number {
  const [now, setNow] = useState(Date.now())
  useEffect(() => {
    const t = window.setInterval(() => setNow(Date.now()), intervalMs)
    return () => window.clearInterval(t)
  }, [intervalMs])
  return now
}

/** Runtime params as key=value tags, so a long payload wraps between pairs, never inside one. */
export function ParamTags({ params }: { params: Record<string, unknown> }) {
  const entries = Object.entries(params)
  if (entries.length === 0) return <span className="muted">no params</span>
  return (
    <span className="param-tags">
      {entries.map(([k, v]) => (
        <span key={k} className="param-tag mono">
          <span className="k">{k}</span>=<span className="v">{typeof v === 'string' ? v : JSON.stringify(v)}</span>
        </span>
      ))}
    </span>
  )
}
