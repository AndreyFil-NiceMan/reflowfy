import { useEffect, useId, useRef, useState, type KeyboardEvent, type ReactNode } from 'react'
import { Link } from 'react-router-dom'
import { ChevronDown, Database, ExternalLink, History } from 'lucide-react'
import type { DataLevel } from '../api/store'
import { useMaxRangeDays, useStore } from '../api/store'
import { MOCK_KIBANA_URL, RANGE_HOURS, kibanaLogsUrl, logQuery, rangeAllowed, type LogFilter, type RangeKey } from '../api/analytics'
import { useNow } from './bits'

export const LEVEL_LABEL: Record<DataLevel, string> = {
  live: 'Live only (Postgres)',
  history: 'History (ClickHouse)',
  telemetry: 'History + telemetry',
}

export function useLevel() {
  const level = useStore((s) => s.level)
  return { level, history: level !== 'live', telemetry: level === 'telemetry' }
}

/** "synced 4 s ago": finished data comes from ClickHouse, a few seconds behind Postgres. */
export function SyncedAgo() {
  const synced = useStore((s) => s.synced_at)
  const now = useNow(1000)
  const { history } = useLevel()
  if (!history) return null
  const s = Math.max(1, Math.round((now - synced) / 1000))
  return (
    <span className="synced" title="Finished runs come from ClickHouse; the manager syncs them every 10 s">
      <History size={12} aria-hidden="true" /> synced {s} s ago
    </span>
  )
}

/** One line in place of a panel the deployment has not turned on. */
export function NeedsLevel({ need, children }: { need: 'history' | 'telemetry'; children: ReactNode }) {
  return (
    <div className="needs-level">
      <Database size={15} aria-hidden="true" />
      <div>
        {children}{' '}
        <span className="dim">
          Needs {need === 'history' ? 'analytics (ClickHouse history)' : 'telemetry (the collector)'} on this deployment.
        </span>{' '}
        <Link to="/settings#data">How to turn it on</Link>
      </div>
    </div>
  )
}

export function RangePicker({ value, onChange, label = 'Time range' }: { value: RangeKey; onChange: (r: RangeKey) => void; label?: string }) {
  const { history } = useLevel()
  const maxDays = useMaxRangeDays()
  return (
    <div className="segmented" role="group" aria-label={label}>
      {(Object.keys(RANGE_HOURS) as RangeKey[]).map((k) => {
        const ok = rangeAllowed(k, history, maxDays)
        return (
          <button
            key={k}
            type="button"
            aria-pressed={value === k}
            disabled={!ok}
            title={ok ? undefined : history ? `This deployment keeps ${maxDays} days of history` : 'Older than Postgres keeps finished runs: needs ClickHouse history'}
            onClick={() => onChange(k)}
          >
            {k === '24h' ? '24 h' : k === '7d' ? '7 days' : '30 days'}
          </button>
        )
      })}
    </div>
  )
}

/** Where this deployment's logs are read (`KIBANA_URL`); null: not set, or not known yet. */
export function useKibanaUrl(): string | null {
  return useStore((s) => (s.source === 'mock' ? MOCK_KIBANA_URL : (s.config?.kibana_url ?? null)))
}

/** The log lines of a job or an execution; nothing without a Kibana to show them. */
export function KibanaLink({ filter, from, to }: { filter: LogFilter; from: string; to: string | null }) {
  const base = useKibanaUrl()
  if (!base || !Number.isFinite(Date.parse(from))) return null
  return (
    <a className="btn btn-sm btn-ghost" href={kibanaLogsUrl(base, filter, from, to)} target="_blank" rel="noreferrer">
      View logs in Kibana <ExternalLink size={13} aria-hidden="true" />
    </a>
  )
}

/** The log lines of one job, or of its whole execution. Always there: without a Kibana it says
 * how to name one. */
export function JobLogs({ executionId, jobId, from, to }: { executionId: string; jobId: string; from: string; to: string | null }) {
  const base = useKibanaUrl()
  const [open, setOpen] = useState(false)
  const root = useRef<HTMLDivElement>(null)
  const menu = useId()
  useEffect(() => {
    if (!open) return
    const beside = (e: Event) => {
      if (!root.current?.contains(e.target as Node)) setOpen(false)
    }
    document.addEventListener('pointerdown', beside)
    document.addEventListener('focusin', beside)
    return () => {
      document.removeEventListener('pointerdown', beside)
      document.removeEventListener('focusin', beside)
    }
  }, [open])
  const onKeyDown = (e: KeyboardEvent) => {
    if (!open || e.key !== 'Escape') return
    e.preventDefault() // only the menu, not the panel behind it
    setOpen(false)
    root.current?.querySelector('button')?.focus()
  }
  const toggle = { type: 'button' as const, 'aria-expanded': open, 'aria-controls': open ? menu : undefined, onClick: () => setOpen(!open) }
  if (!base || !Number.isFinite(Date.parse(from)))
    return (
      <div ref={root} className="job-logs" onKeyDown={onKeyDown}>
        <button {...toggle} className="btn">
          View logs
        </button>
        {open && (
          <div id={menu} className="job-logs-menu job-logs-setup">
            {base ? (
              'The time this job was created is not known, so its logs cannot be opened from here.'
            ) : (
              <>
                <strong>The console does not know where your logs are.</strong> Set <code>KIBANA_URL</code> on the API (
                <code>observability.kibanaUrl</code> in the Helm chart), and this button opens this job’s lines in Kibana.
              </>
            )}
          </div>
        )}
      </div>
    )
  const job = { execution_id: executionId, job_id: jobId }
  const execution = { execution_id: executionId }
  const link = (filter: LogFilter) => ({ href: kibanaLogsUrl(base, filter, from, to), target: '_blank', rel: 'noreferrer' })
  return (
    <div ref={root} className="job-logs" onKeyDown={onKeyDown}>
      <a className="btn" title="Opens Kibana, filtered by this execution and job" {...link(job)}>
        View logs <ExternalLink size={13} aria-hidden="true" />
      </a>
      <button {...toggle} className="btn btn-icon" aria-label="Choose which logs">
        <ChevronDown size={14} aria-hidden="true" />
      </button>
      {open && (
        <div id={menu} className="job-logs-menu">
          {([['This job', job], ['The whole execution', execution]] as const).map(([name, filter]) => (
            <a key={name} {...link(filter)} onClick={() => setOpen(false)}>
              <strong>{name}</strong>
              <span className="mono">{logQuery(filter)}</span>
            </a>
          ))}
        </div>
      )}
    </div>
  )
}
