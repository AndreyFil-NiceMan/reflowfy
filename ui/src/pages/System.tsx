import { services, useStore } from '../api/store'
import { systemUsage, syncStreams } from '../api/analytics'
import { Crumbs } from '../components/Crumbs'
import * as analytics from '../api/history'
import { useHistory, type HistoryRead } from '../api/useHistory'
import { Skeleton, Spark, useNow } from '../components/bits'
import { LEVEL_LABEL, NeedsLevel, useHistorySplit, useLevel, useLevelKnown } from '../components/levels'
import { ago, num, plural } from '../lib/format'
import type { ProcessUsage, SystemPoint, SystemUsage } from '../api/schema'
import type { SystemHealth } from '../api/types'
import { Badge } from '@/components/ui/badge'
import { Card, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { Stat } from '../components/controls'

/** Service health and the worker processes (GET /system/health when live), history sync
 * (GET /analytics/status), each process's CPU and memory (GET /analytics/system, telemetry). */
export function System() {
  const executions = useStore((s) => s.executions)
  const dlq = useStore((s) => s.dlq)
  const unreadDlq = useStore((s) => s.dlq_unread)
  const syncedAt = useStore((s) => s.synced_at)
  const { level, history, telemetry } = useLevel()
  const known = useLevelKnown()
  const levelUnread = useStore((s) => s.history_unread)
  /** Why the level is not known; null once it is. */
  const noLevel = !known ? 'reading' : levelUnread ? 'could not be read' : null
  const listed = useStore((s) => s.loaded)
  const pollError = useStore((s) => s.poll_error)
  const now = useNow(1000)
  const health = useStore((s) => s.health)
  const busy = executions.filter((e) => e.state === 'running').length
  const mock = useStore((s) => s.source === 'mock')
  const usage = () => systemUsage(Math.min(6, busy), now)
  const hour = useHistory('system 1h', () => analytics.system(1), usage, telemetry, everyMinute)
  const day24 = useHistory('system 24h', () => analytics.system(24), usage, telemetry, everyMinute)
  const dropped = day24.data?.processes?.reduce((n, p) => n + p.logs_dropped, 0) ?? null
  const status = useStore((s) => s.history)
  // The streams of GET /analytics/status; none when a deployment keeps no history.
  const streams: analytics.SyncStream[] = status
    ? status.streams.map((st) => ({
        stream: st.stream,
        table: analytics.STREAM_TABLES[st.stream] ?? st.stream,
        lag_s: Math.round(st.lag_seconds),
        pending_rows: st.pending_rows,
        synced_until: st.synced_until,
      }))
    : mock
      ? syncStreams(syncedAt, now)
      : []
  // Distributed, and the manager could not read the workers' rows: nothing is known of them.
  const unread = health !== null && health.mode !== 'local' && health.online === null
  const worstLag = Math.max(0, ...streams.map((st) => st.lag_s))
  const syncError = status?.last_error_type ? `${status.last_error_type}${status.last_error_stream ? ` (${status.last_error_stream})` : ''}` : null
  const split = useHistorySplit()
  const due = dlq.filter((d) => Date.parse(d.scheduled_for) <= now).length

  return (
    <>
      <Crumbs title="System" items={[{ label: 'System' }]} />
      <div className="page-head">
        <div>
          <h1>System</h1>
          <p>Is the platform itself healthy: services, the history sync, and each process.</p>
        </div>
        <div className="actions">
          {noLevel === null && <Badge variant="secondary">{LEVEL_LABEL[level]}</Badge>}
        </div>
      </div>

      <div className="grid auto-cols-fr grid-flow-col gap-4" role="list" aria-label="Service health">
        {services(health).map((s) => (
          <Card key={s.name} size="sm" role="listitem" className="gap-1 px-4">
            <span className="flex items-center gap-2 font-medium">
              <span className={`light light-${s.status}`} role="img" aria-label={s.status} />
              {s.name}
            </span>
            <span className="text-xs text-muted-foreground">{s.detail}</span>
          </Card>
        ))}
      </div>

      <div className="grid grid-cols-4 gap-4">
        <Stat name="Workers online" value={health ? (health.online ?? '—') : mock ? '6' : '—'} note={health
              ? health.mode === 'local'
                ? 'local mode: the manager runs the jobs'
                : unread
                  ? 'could not be read'
                  : [`${health.busy} busy`, health.partitions !== null && plural(health.partitions, 'partition')].filter(Boolean).join(' · ')
              : mock
                ? `${Math.min(6, busy)} busy · 6 partitions`
                : 'the manager has not said'} />
        <Stat name="DLQ depth" value={listed ? num(dlq.length + unreadDlq) : '—'} note={listed ? `${unreadDlq > 0 ? 'at least ' : ''}${num(due)} due now` : pollError ? 'could not be read' : 'reading'} />
        <Stat name="Log lines dropped · 24 h" value={dropped === null ? '—' : num(dropped)} bad={Boolean(dropped)} note={noLevel ?? (!telemetry
              ? 'needs telemetry'
              : day24.error
                ? 'could not be read'
                : dropped === null
                  ? (day24.data?.reason ?? 'reading')
                  : dropped
                    ? 'Elasticsearch was slower than the logs, or down'
                    : 'none was lost')} />
        <Stat name="History sync lag" value={history ? `${worstLag} s` : '—'} note={noLevel ?? (!history ? 'analytics off' : split ? 'stopped: the history is split' : syncError ? `last pass failed: ${syncError}` : 'every 10 s, plus a nudge when a run ends')} />
      </div>

      <Card render={<section />} aria-labelledby="h-sync">
        <CardHeader>
          <CardTitle><h2 id="h-sync">History sync</h2></CardTitle>
          <CardDescription>manager → ClickHouse, finished rows only</CardDescription>
        </CardHeader>
        {split && (
          <p className="fail-text px-4 text-sm" role="alert">
            CLICKHOUSE_URL reaches ClickHouse servers that do not hold the same rows, so numbers read from history change from one read to the next. Nothing more is copied until it points at one server, or at the replicas of one shard.
          </p>
        )}
        {history ? (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead scope="col">Stream</TableHead>
                <TableHead scope="col">Table</TableHead>
                <TableHead scope="col" className="text-right">
                  Lag
                </TableHead>
                <TableHead scope="col" className="text-right">
                  Waiting
                </TableHead>
                <TableHead scope="col">Copied up to</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {streams.map((s) => (
                <TableRow key={s.stream}>
                  <TableCell>
                    <strong>{s.stream}</strong>
                  </TableCell>
                  <TableCell className="mono">{s.table}</TableCell>
                  <TableCell className="num text-right">{s.lag_s} s</TableCell>
                  <TableCell className="num text-right">{s.pending_rows ? plural(s.pending_rows, 'row') : '—'}</TableCell>
                  <TableCell className="dim">{s.synced_until ? ago(s.synced_until, now) : 'nothing yet'}</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        ) : (
          <NeedsLevel need="history">{!levelUnread && 'Runs older than about a day are purged from Postgres and not kept anywhere.'}</NeedsLevel>
        )}
      </Card>

      {health && <Workers health={health} unread={unread} now={now} />}

      <Card render={<section />} aria-labelledby="h-processes">
        <CardHeader>
          <CardTitle><h2 id="h-processes">Processes</h2></CardTitle>
          <CardDescription>now, and over the last hour</CardDescription>
        </CardHeader>
        {telemetry ? <Processes read={hour} now={now} /> : <NeedsLevel need="telemetry">CPU and memory of each process come from the collector’s metrics.</NeedsLevel>}
      </Card>
    </>
  )
}

const WORKER_LIGHT = { online: 'light-ok', stale: 'light-degraded', stopped: '' } as const

/** Every outcome the worker counted, for the cell's tooltip: "completed 41 · redelivered 1". */
const outcomeList = (outcomes: Record<string, number>): string =>
  Object.entries(outcomes)
    .map(([outcome, n]) => `${outcome} ${num(n)}`)
    .join(' · ')

/** The worker processes' own rows: what each holds and runs now, and when it last beat. */
function Workers({ health, unread, now }: { health: SystemHealth; unread: boolean; now: number }) {
  return (
    <Card render={<section />} aria-labelledby="h-workers">
      <CardHeader>
        <CardTitle><h2 id="h-workers">Workers</h2></CardTitle>
        <CardDescription>each worker writes its own row every few seconds</CardDescription>
      </CardHeader>
      {health.mode === 'local' ? (
        <p className="empty">Local mode: the manager runs every job itself, so there are no worker processes.</p>
      ) : unread ? (
        <p className="empty fail-text">The workers could not be read, so it is not known which are online.</p>
      ) : health.workers.length === 0 ? (
        <p className="empty">No worker has reported in the last hour.</p>
      ) : (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead scope="col">Worker</TableHead>
                <TableHead scope="col">State</TableHead>
                <TableHead scope="col">Partitions</TableHead>
                <TableHead scope="col">Doing</TableHead>
                <TableHead scope="col" className="text-right">
                  Jobs done · failed
                </TableHead>
                <TableHead scope="col">Last beat</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {health.workers.map((w) => (
                <TableRow key={w.worker_id}>
                  <TableCell className="mono" title={w.worker_id}>
                    {w.hostname}
                  </TableCell>
                  <TableCell>
                    <span className={`light ${WORKER_LIGHT[w.status]}`} aria-hidden="true" /> {w.status}
                  </TableCell>
                  <TableCell className="mono">{w.partitions.length ? w.partitions.join(', ') : '—'}</TableCell>
                  <TableCell className="mono dim">{w.current_job_id ?? 'idle'}</TableCell>
                  <TableCell className="num text-right" title={outcomeList(w.job_outcomes)}>
                    {num(w.job_outcomes.completed ?? 0)} ·{' '}
                    <span className={w.job_outcomes.failed ? 'fail-text' : ''}>{num(w.job_outcomes.failed ?? 0)}</span>
                  </TableCell>
                  <TableCell className="dim">{ago(w.heartbeat_at, now)}</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
      )}
    </Card>
  )
}

const everyMinute = () => 60_000

const numbers = (points: SystemPoint[]): number[] => points.flatMap((p) => (p.value === null ? [] : [p.value]))

/** A process not scraped for this long has stopped (or its metrics cannot be reached). */
const GONE_MS = 3 * 60_000

function Processes({ read, now }: { read: HistoryRead<SystemUsage>; now: number }) {
  if (read.error) return <p className="empty fail-text">The metrics could not be read: {read.error}</p>
  if (!read.data) return <Skeleton rows={4} />
  const processes = read.data.processes ?? []
  if (processes.length === 0) return <p className="empty">Nothing was scraped in the last hour. Is the collector running?</p>
  return (
      <Table>
        <TableHeader>
          <TableRow>
            <TableHead scope="col">Process</TableHead>
            <TableHead scope="col">Service</TableHead>
            <TableHead scope="col">CPU</TableHead>
            <TableHead scope="col">Memory</TableHead>
            <TableHead scope="col" className="text-right">
              Log lines dropped
            </TableHead>
            <TableHead scope="col">Last scraped</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {processes.map((p) => (
            <Process key={`${p.service} ${p.instance}`} p={p} now={now} />
          ))}
        </TableBody>
      </Table>
  )
}

function Process({ p, now }: { p: ProcessUsage; now: number }) {
  const gone = now - Date.parse(p.last_seen_at) > GONE_MS
  return (
    <TableRow>
      <TableCell className="mono">{p.instance}</TableCell>
      <TableCell>{p.service}</TableCell>
      <TableCell>
        <Usage points={p.cpu_cores} gone={gone} show={(v) => `${v.toFixed(2)} cores`} />
      </TableCell>
      <TableCell>
        <Usage points={p.memory_bytes} gone={gone} show={(v) => `${num(Math.round(v / 1024 / 1024))} MiB`} />
      </TableCell>
      <TableCell className={`num text-right${p.logs_dropped ? ' fail-text' : ''}`}>{num(p.logs_dropped)}</TableCell>
      <TableCell className={gone ? 'fail-text' : 'dim'}>{ago(p.last_seen_at, now)}</TableCell>
    </TableRow>
  )
}

/** The newest value and the hour before it; a process that is gone uses nothing now. */
function Usage({ points, gone, show }: { points: SystemPoint[]; gone: boolean; show: (value: number) => string }) {
  const values = numbers(points)
  const last = values.at(-1)
  return (
    <span className="usage">
      <span className="num">{gone || last === undefined ? '—' : show(last)}</span>
      <Spark values={values} />
    </span>
  )
}
