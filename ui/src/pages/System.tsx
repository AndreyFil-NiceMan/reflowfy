import { useMemo } from 'react'
import { overview, useStore } from '../api/store'
import { STREAM_TABLES, systemUsage, syncStreams, type SyncStream } from '../api/analytics'
import { Crumbs } from '../components/Crumbs'
import * as analytics from '../api/history'
import { useHistory, type HistoryRead } from '../api/useHistory'
import { Skeleton, Spark, useNow } from '../components/bits'
import { LEVEL_LABEL, NeedsLevel, useLevel } from '../components/levels'
import { ago, num } from '../lib/format'
import type { ProcessUsage, SystemPoint, SystemUsage } from '../api/schema'
import type { SystemHealth } from '../api/types'

/** Service health and the worker processes (GET /system/health when live), history sync
 * (GET /analytics/status), each process's CPU and memory (GET /analytics/system, telemetry). */
export function System() {
  const executions = useStore((s) => s.executions)
  const dlq = useStore((s) => s.dlq)
  const syncedAt = useStore((s) => s.synced_at)
  const { level, history, telemetry } = useLevel()
  const now = useNow(1000)
  const day = useStore((s) => s.day)
  const health = useStore((s) => s.health)
  const ov = useMemo(() => overview({ executions, day, health }), [executions, day, health])
  const busy = executions.filter((e) => e.state === 'running').length
  const mock = useStore((s) => s.source === 'mock')
  const usage = () => systemUsage(Math.min(6, busy), now)
  const hour = useHistory('system 1h', () => analytics.system(1), usage, telemetry, everyMinute)
  const day24 = useHistory('system 24h', () => analytics.system(24), usage, telemetry, everyMinute)
  const dropped = day24.data?.processes?.reduce((n, p) => n + p.logs_dropped, 0) ?? null
  const status = useStore((s) => s.history)
  // Live: the streams of GET /analytics/status; the mock's otherwise.
  const streams: SyncStream[] = status
    ? status.streams.map((st) => ({
        stream: st.stream,
        table: STREAM_TABLES[st.stream] ?? st.stream,
        lag_s: Math.round(st.lag_seconds),
        pending_rows: st.pending_rows,
        synced_until: st.synced_until,
      }))
    : syncStreams(syncedAt, now)
  const worstLag = Math.max(0, ...streams.map((st) => st.lag_s))
  const syncError = status?.last_error_type ? `${status.last_error_type}${status.last_error_stream ? ` (${status.last_error_stream})` : ''}` : null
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
          <span className="tag">{LEVEL_LABEL[level]}</span>
        </div>
      </div>

      <div className="services" role="list" aria-label="Service health">
        {ov.services.map((s) => (
          <div key={s.name} className="service" role="listitem">
            <span className={`light light-${s.status}`} aria-label={s.status} />
            <span className="name">{s.name}</span>
            <span className="detail">{s.detail}</span>
          </div>
        ))}
      </div>

      <div className="stat-row">
        <div className="stat">
          <span className="k">Workers online</span>
          <span className="v num">{health ? (health.mode === 'local' ? '—' : health.online) : mock ? '6' : '—'}</span>
          <span className="s">
            {health
              ? health.mode === 'local'
                ? 'local mode: the manager runs the jobs'
                : `${health.busy} busy · ${health.partitions} partitions`
              : mock
                ? `${Math.min(6, busy)} busy · 6 partitions`
                : 'the manager has not said'}
          </span>
        </div>
        <div className="stat">
          <span className="k">DLQ depth</span>
          <span className="v num">{dlq.filter((d) => d.status === 'pending').length}</span>
          <span className="s">{due} due now</span>
        </div>
        <div className="stat">
          <span className="k">Log lines dropped · 24 h</span>
          <span className={`v num${dropped ? ' fail-text' : ''}`}>{dropped === null ? '—' : num(dropped)}</span>
          <span className="s">
            {!telemetry
              ? 'needs telemetry'
              : day24.error
                ? 'could not be read'
                : dropped === null
                  ? 'reading'
                  : dropped
                    ? 'Elasticsearch was slower than the logs, or down'
                    : 'none was lost'}
          </span>
        </div>
        <div className="stat">
          <span className="k">History sync lag</span>
          <span className="v num">{history ? `${worstLag} s` : '—'}</span>
          <span className="s">{!history ? 'analytics off' : syncError ? `last pass failed: ${syncError}` : 'every 10 s, plus a nudge when a run ends'}</span>
        </div>
      </div>

      <section className="panel" aria-labelledby="h-sync">
        <div className="panel-head">
          <h2 id="h-sync">History sync</h2>
          <span className="meta">manager → ClickHouse, finished rows only</span>
        </div>
        {history ? (
          <table className="table stack-sm">
            <thead>
              <tr>
                <th scope="col">Stream</th>
                <th scope="col">Table</th>
                <th scope="col" className="r">
                  Lag
                </th>
                <th scope="col" className="r">
                  Waiting
                </th>
                <th scope="col">Copied up to</th>
              </tr>
            </thead>
            <tbody>
              {streams.map((s) => (
                <tr key={s.stream}>
                  <td className="s-a">
                    <strong>{s.stream}</strong>
                  </td>
                  <td className="mono s-e">{s.table}</td>
                  <td className="r num s-b">{s.lag_s} s</td>
                  <td className="r num s-d">{s.pending_rows ? `${num(s.pending_rows)} rows` : '—'}</td>
                  <td className="dim s-c">{s.synced_until ? ago(s.synced_until, now) : 'nothing yet'}</td>
                </tr>
              ))}
            </tbody>
          </table>
        ) : (
          <NeedsLevel need="history">Runs older than about a day are purged from Postgres and not kept anywhere.</NeedsLevel>
        )}
      </section>

      {health && <Workers health={health} now={now} />}

      <section className="panel" aria-labelledby="h-processes">
        <div className="panel-head">
          <h2 id="h-processes">Processes</h2>
          <span className="meta">now, and over the last hour</span>
        </div>
        {telemetry ? <Processes read={hour} now={now} /> : <NeedsLevel need="telemetry">CPU and memory of each process come from the collector’s metrics.</NeedsLevel>}
      </section>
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
function Workers({ health, now }: { health: SystemHealth; now: number }) {
  return (
    <section className="panel" aria-labelledby="h-workers">
      <div className="panel-head">
        <h2 id="h-workers">Workers</h2>
        <span className="meta">each worker writes its own row every few seconds</span>
      </div>
      {health.mode === 'local' ? (
        <p className="empty">Local mode: the manager runs every job itself, so there are no worker processes.</p>
      ) : health.workers.length === 0 ? (
        <p className="empty">No worker has reported in the last hour.</p>
      ) : (
        <div className="table-wrap">
          <table className="table stack-sm">
            <thead>
              <tr>
                <th scope="col">Worker</th>
                <th scope="col">State</th>
                <th scope="col">Partitions</th>
                <th scope="col">Doing</th>
                <th scope="col" className="r">
                  Jobs done · failed
                </th>
                <th scope="col">Last beat</th>
              </tr>
            </thead>
            <tbody>
              {health.workers.map((w) => (
                <tr key={w.worker_id}>
                  <td className="mono s-a" title={w.worker_id}>
                    {w.hostname}
                  </td>
                  <td className="s-e">
                    <span className={`light ${WORKER_LIGHT[w.status]}`} aria-hidden="true" /> {w.status}
                  </td>
                  <td className="mono s-b">{w.partitions.length ? w.partitions.join(', ') : '—'}</td>
                  <td className="mono dim s-c">{w.current_job_id ?? 'idle'}</td>
                  <td className="r num s-d" title={outcomeList(w.job_outcomes)}>
                    {num(w.job_outcomes.completed ?? 0)} ·{' '}
                    <span className={w.job_outcomes.failed ? 'fail-text' : ''}>{num(w.job_outcomes.failed ?? 0)}</span>
                  </td>
                  <td className="dim s-c">{ago(w.heartbeat_at, now)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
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
    <div className="table-wrap">
      <table className="table stack-sm">
        <thead>
          <tr>
            <th scope="col">Process</th>
            <th scope="col">Service</th>
            <th scope="col">CPU</th>
            <th scope="col">Memory</th>
            <th scope="col" className="r">
              Log lines dropped
            </th>
            <th scope="col">Last scraped</th>
          </tr>
        </thead>
        <tbody>
          {processes.map((p) => (
            <Process key={`${p.service} ${p.instance}`} p={p} now={now} />
          ))}
        </tbody>
      </table>
    </div>
  )
}

function Process({ p, now }: { p: ProcessUsage; now: number }) {
  const gone = now - Date.parse(p.last_seen_at) > GONE_MS
  return (
    <tr>
      <td className="mono s-a">{p.instance}</td>
      <td className="s-e">{p.service}</td>
      <td className="s-b">
        <Usage points={p.cpu_cores} gone={gone} show={(v) => `${v.toFixed(2)} cores`} />
      </td>
      <td className="s-d">
        <Usage points={p.memory_bytes} gone={gone} show={(v) => `${num(Math.round(v / 1024 / 1024))} MiB`} />
      </td>
      <td className={`r num s-c${p.logs_dropped ? ' fail-text' : ''}`}>{num(p.logs_dropped)}</td>
      <td className={gone ? 'fail-text s-c' : 'dim s-c'}>{ago(p.last_seen_at, now)}</td>
    </tr>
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
