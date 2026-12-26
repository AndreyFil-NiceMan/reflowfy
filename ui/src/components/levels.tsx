import type { ReactNode } from 'react'
import { Link } from 'react-router-dom'
import { ChevronDown, Database, ExternalLink, History } from 'lucide-react'
import type { DataLevel } from '../api/store'
import { useMaxRangeDays, useStore } from '../api/store'
import { MOCK_KIBANA_URL } from '../api/mockAnalytics'
import { plural } from '../lib/format'
import { kibanaLogsUrl, logQuery, type LogFilter } from '../lib/kibana'
import { RANGE_HOURS, rangeAllowed, type RangeKey } from '../lib/range'
import { useNow } from './bits'
import { Button, buttonVariants } from '@/components/ui/button'
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuTrigger } from '@/components/ui/dropdown-menu'
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover'
import { Segmented } from './controls'

export const LEVEL_LABEL: Record<DataLevel, string> = {
  live: 'Live only (Postgres)',
  history: 'History (ClickHouse)',
  telemetry: 'History + telemetry',
}

export function useLevel() {
  const level = useStore((s) => s.level)
  return { level, history: level !== 'live', telemetry: level === 'telemetry' }
}

/** Whether the API has said which level it is: until then "off" would be a guess. */
export const useLevelKnown = () => useStore((s) => s.source !== 'live' || s.history_asked)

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
  const known = useLevelKnown()
  if (!known) return null
  return (
    <div className="flex items-start gap-3 px-4 text-sm">
      <Database className="mt-0.5 size-4 shrink-0 text-muted-foreground" aria-hidden="true" />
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
    <Segmented
      aria-label={label}
      value={value}
      onChange={onChange}
      choices={(Object.keys(RANGE_HOURS) as RangeKey[]).map((k) => {
        const ok = rangeAllowed(k, history, maxDays)
        return {
          value: k,
          label: k === '24h' ? '24 h' : k === '7d' ? '7 days' : '30 days',
          disabled: !ok,
          title: ok ? undefined : history ? `This deployment keeps ${plural(maxDays, 'day')} of history` : 'Older than Postgres keeps finished runs: needs ClickHouse history',
        }
      })}
    />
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
    <a className={buttonVariants({ variant: 'outline' })} href={kibanaLogsUrl(base, filter, from, to)} target="_blank" rel="noreferrer">
      View logs in Kibana <ExternalLink aria-hidden="true" />
    </a>
  )
}

/** The log lines of one job, or of its whole execution. Always there: without a Kibana it says
 * how to name one. */
export function JobLogs({ executionId, jobId, from, to }: { executionId: string; jobId: string; from: string; to: string | null }) {
  const base = useKibanaUrl()
  if (!base || !Number.isFinite(Date.parse(from)))
    return (
      <Popover>
        <PopoverTrigger render={<Button variant="outline" />}>View logs</PopoverTrigger>
        <PopoverContent align="end" className="w-80">
          {base ? (
            'The time this job was created is not known, so its logs cannot be opened from here.'
          ) : (
            <p>
              <strong>The console does not know where your logs are.</strong> Set <code>KIBANA_URL</code> on the API (
              <code>observability.kibanaUrl</code> in the Helm chart), and this button opens this job’s lines in Kibana.
            </p>
          )}
        </PopoverContent>
      </Popover>
    )
  const job = { execution_id: executionId, job_id: jobId }
  const execution = { execution_id: executionId }
  const link = (filter: LogFilter) => ({ href: kibanaLogsUrl(base, filter, from, to), target: '_blank', rel: 'noreferrer' })
  return (
    <div className="flex">
      <a className={buttonVariants({ variant: 'outline', className: 'rounded-r-none' })} title="Opens Kibana, filtered by this execution and job" {...link(job)}>
        View logs <ExternalLink aria-hidden="true" />
      </a>
      <DropdownMenu modal={false}>
        <DropdownMenuTrigger render={<Button variant="outline" size="icon" className="rounded-l-none border-l-0" aria-label="Choose which logs" />}>
          <ChevronDown aria-hidden="true" />
        </DropdownMenuTrigger>
        <DropdownMenuContent align="end" className="w-96">
          {([['This job', job], ['The whole execution', execution]] as const).map(([name, filter]) => (
            <DropdownMenuItem key={name} className="flex-col items-start gap-0.5" render={<a {...link(filter)} />}>
              <span className="font-medium">{name}</span>
              <span className="mono text-xs break-all text-muted-foreground">{logQuery(filter)}</span>
            </DropdownMenuItem>
          ))}
        </DropdownMenuContent>
      </DropdownMenu>
    </div>
  )
}
