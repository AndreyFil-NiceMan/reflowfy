import { useMemo } from 'react'
import { overview, useStore } from '../api/store'
import { systemPods, syncStreams } from '../api/analytics'
import { Crumbs } from '../components/Crumbs'
import { useNow } from '../components/bits'
import { LEVEL_LABEL, NeedsLevel, useLevel } from '../components/levels'
import { num } from '../lib/format'

/** Service health (always), history sync (GET /analytics/status), pods (GET /analytics/system, telemetry). */
export function System() {
  const executions = useStore((s) => s.executions)
  const dlq = useStore((s) => s.dlq)
  const syncedAt = useStore((s) => s.synced_at)
  const { level, history, telemetry } = useLevel()
  const now = useNow(1000)
  const day = useStore((s) => s.day)
  const ov = useMemo(() => overview({ executions, day }), [executions, day])
  const busy = executions.filter((e) => e.state === 'running').length
  const pods = useMemo(() => systemPods(Math.min(6, busy)), [busy])
  const streams = syncStreams(syncedAt, now)
  const due = dlq.filter((d) => Date.parse(d.scheduled_for) <= now).length

  return (
    <>
      <Crumbs title="System" items={[{ label: 'System' }]} />
      <div className="page-head">
        <div>
          <h1>System</h1>
          <p>Is the platform itself healthy: services, the history sync, and each pod.</p>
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
          <span className="v num">{telemetry ? '6' : '—'}</span>
          <span className="s">{telemetry ? `${Math.min(6, busy)} busy · 6 partitions` : 'needs telemetry'}</span>
        </div>
        <div className="stat">
          <span className="k">DLQ depth</span>
          <span className="v num">{dlq.filter((d) => d.status === 'pending').length}</span>
          <span className="s">{due} due now</span>
        </div>
        <div className="stat">
          <span className="k">Log lines dropped · 24 h</span>
          <span className="v num">{telemetry ? '0' : '—'}</span>
          <span className="s">{telemetry ? 'ElasticLogHandler queue never full' : 'needs telemetry'}</span>
        </div>
        <div className="stat">
          <span className="k">History sync lag</span>
          <span className="v num">{history ? `${streams[1].lag_s} s` : '—'}</span>
          <span className="s">{history ? 'every 10 s, plus a nudge when a run ends' : 'analytics off'}</span>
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
                  Rows · 24 h
                </th>
                <th scope="col">Last error</th>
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
                  <td className="r num s-d">{num(s.rows_24h)}</td>
                  <td className="dim s-c">none</td>
                </tr>
              ))}
            </tbody>
          </table>
        ) : (
          <NeedsLevel need="history">Runs older than about a day are purged from Postgres and not kept anywhere.</NeedsLevel>
        )}
      </section>

      <section className="panel" aria-labelledby="h-pods">
        <div className="panel-head">
          <h2 id="h-pods">Pods</h2>
          <span className="meta">CPU and memory over the last 5 minutes</span>
        </div>
        {telemetry ? (
          <div className="table-wrap">
            <table className="table stack-sm">
              <thead>
                <tr>
                  <th scope="col">Pod</th>
                  <th scope="col">Service</th>
                  <th scope="col">CPU</th>
                  <th scope="col">Memory</th>
                  <th scope="col" className="r">
                    Restarts
                  </th>
                  <th scope="col">Doing</th>
                </tr>
              </thead>
              <tbody>
                {pods.map((p) => (
                  <tr key={p.name}>
                    <td className="mono s-a">{p.name}</td>
                    <td className="s-e">{p.service}</td>
                    <td className="s-b">
                      <Meter value={p.cpu} max={p.cpu_limit} label={`${p.cpu.toFixed(2)} / ${p.cpu_limit} CPU`} />
                    </td>
                    <td className="s-d">
                      <Meter value={p.mem_mb} max={p.mem_limit_mb} label={`${num(p.mem_mb)} / ${num(p.mem_limit_mb)} MiB`} />
                    </td>
                    <td className={`r num s-c${p.restarts ? ' fail-text' : ''}`}>{p.restarts}</td>
                    <td className="dim s-c">{p.detail}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : (
          <NeedsLevel need="telemetry">Per-pod CPU, memory and restarts come from the collector’s metrics.</NeedsLevel>
        )}
      </section>
    </>
  )
}

function Meter({ value, max, label }: { value: number; max: number; label: string }) {
  const pct = Math.min(100, (value / max) * 100)
  return (
    <div className="meter">
      <div className="capacity-track">
        <div className={`capacity-fill${pct > 85 ? ' hot' : ''}`} style={{ width: `${pct}%` }} />
      </div>
      <span className="capacity-label num">{label}</span>
    </div>
  )
}
