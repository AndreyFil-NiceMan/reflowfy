import { useMemo, useState } from 'react'
import { Link, useNavigate, useSearchParams } from 'react-router-dom'
import { CalendarClock, Play, Search } from 'lucide-react'
import { pipelineSummaries, rangeAllowed, type RangeKey } from '../api/analytics'
import * as historyRead from '../api/history'
import { useMaxRangeDays, useStore } from '../api/store'
import type { PipelineHistory } from '../api/schema'
import type { Execution, Pipeline } from '../api/types'
import { useHistory } from '../api/useHistory'
import { Crumbs } from '../components/Crumbs'
import { Empty, Plate, Spark, StateBadge } from '../components/bits'
import { useLevel } from '../components/levels'
import { Dialog } from '../components/overlays'
import { ago, cronText, duration, num, rate } from '../lib/format'

function lastRun(executions: Execution[], name: string) {
  return executions.find((e) => e.pipeline_name === name)
}

/** How the pipeline's runs went over the range (`GET /analytics/pipelines`). */
function Record({ of: h, loading }: { of: PipelineHistory | undefined; loading: boolean }) {
  if (loading) return <span className="dim">…</span>
  if (!h || h.runs === 0) return <span className="dim">No finished run</span>
  return (
    <>
      <span className={h.runs_by_state.failed ? 'num fail-text' : 'num'} title={`${num(h.runs_by_state.completed ?? 0)} of ${num(h.runs)} runs completed`}>
        {rate(h.success_rate)}
      </span>
      {h.job_p95_ms !== null && (
        <span className="dim num" title="95 of 100 jobs took this long or less">
          p95 {duration(h.job_p95_ms)}
        </span>
      )}
      {h.daily_jobs.length > 1 && <Spark values={h.daily_jobs.map((d) => d.jobs)} width={56} height={18} color="var(--main-text)" />}
    </>
  )
}

export function Pipelines() {
  const pipelines = useStore((s) => s.pipelines)
  const executions = useStore((s) => s.executions)
  const [params, setParams] = useSearchParams()
  const navigate = useNavigate()
  const [q, setQ] = useState('')
  const [kind, setKind] = useState<'all' | 'pull' | 'push' | 'scheduled'>('all')
  const [pick, setPick] = useState('')
  const picking = params.get('run') === '1'
  const { history } = useLevel()
  const maxDays = useMaxRangeDays()
  const range: RangeKey = rangeAllowed('7d', history, maxDays) ? '7d' : '24h'
  const past = useHistory(`pipelines ${range}`, () => historyRead.pipelines(range, maxDays), () => pipelineSummaries(pipelines, range), history)

  const groups = useMemo(() => {
    const t = q.trim().toLowerCase()
    const match = (p: Pipeline) =>
      (!t || `${p.name} ${p.folder} ${p.description} ${p.source.type} ${p.destination.type}`.toLowerCase().includes(t)) &&
      (kind === 'all' || (kind === 'scheduled' ? p.schedules.length > 0 : p.kind === kind))
    const map = new Map<string, Pipeline[]>()
    for (const p of pipelines.filter(match)) map.set(p.folder, [...(map.get(p.folder) ?? []), p])
    return [...map.entries()].sort(([a], [b]) => a.localeCompare(b))
  }, [pipelines, q, kind])

  return (
    <>
      <Crumbs title="Pipelines" items={[{ label: 'Pipelines' }]} />
      <div className="page-head">
        <div>
          <h1>Pipelines</h1>
          <p>
            Registered from <span className="mono">pipelines/</span>, grouped by folder. Each one runs at{' '}
            <span className="mono">/pipelines/&lt;folder&gt;/&lt;name&gt;/run</span>.
          </p>
        </div>
      </div>

      <section className="panel">
        <div className="filters" role="search">
          <div className="search">
            <Search size={15} />
            <input className="input input-sm" placeholder="Name, folder, source or destination" aria-label="Filter pipelines" value={q} onChange={(e) => setQ(e.target.value)} />
          </div>
          <div className="segmented" role="group" aria-label="Kind">
            {(
              [
                ['all', 'All'],
                ['pull', 'Pull'],
                ['push', 'Push'],
                ['scheduled', 'Scheduled'],
              ] as const
            ).map(([v, l]) => (
              <button key={v} aria-pressed={kind === v} onClick={() => setKind(v)}>
                {l}
              </button>
            ))}
          </div>
          <span className="dim" style={{ marginLeft: 'auto', fontSize: 13 }}>
            {num(pipelines.length)} pipelines in {new Set(pipelines.map((p) => p.folder)).size} folders
          </span>
        </div>
        {past.error && (
          <p className="fail-text" role="alert" style={{ fontSize: 13, padding: '8px 16px' }}>
            Success rates could not be read: {past.error}
          </p>
        )}

        {groups.length === 0 ? (
          <Empty title="No pipeline matches" action={<button className="btn" onClick={() => { setQ(''); setKind('all') }}>Clear filters</button>}>
            A pipeline that fails to construct is skipped at registration without an error; check the manager’s startup logs if one is missing.
          </Empty>
        ) : (
          groups.map(([folder, list]) => (
            <div key={folder} className="folder">
              <div className="folder-head">
                <h2>{folder}/</h2>
                <span className="dim">{list.length} {list.length === 1 ? 'pipeline' : 'pipelines'}</span>
              </div>
              {list.map((p) => {
                const last = lastRun(executions, p.name)
                return (
                  <div key={p.name} className={history ? 'pipe-row pipe-row-history' : 'pipe-row'}>
                    <div>
                      <Plate p={p} />
                      <p className="dim" style={{ fontSize: 13, marginTop: 6, maxWidth: '70ch' }}>{p.description}</p>
                    </div>
                    <div>
                      <div className="cell-label">Last run</div>
                      <div className="cell-value">
                        {last ? (
                          <>
                            <StateBadge state={last.state} />
                            <Link to={`/executions/${last.execution_id}`} className="dim">
                              {ago(last.created_at)}
                            </Link>
                          </>
                        ) : (
                          <span className="dim">Never run</span>
                        )}
                      </div>
                    </div>
                    {history && (
                      <div>
                        <div className="cell-label">Succeeded · {range === '7d' ? '7 days' : '24 h'}</div>
                        <div className="cell-value">{past.error ? <span className="dim">Not read</span> : <Record of={past.data?.get(p.name)} loading={past.loading} />}</div>
                      </div>
                    )}
                    <div>
                      <div className="cell-label">Schedule</div>
                      <div className="cell-value">
                        {p.schedules.length === 0 ? (
                          <span className="dim">On demand</span>
                        ) : (
                          <>
                            <CalendarClock size={14} className="dim" aria-hidden="true" />
                            {cronText(p.schedules[0].cron)}
                            {p.schedules.length > 1 && <span className="dim">+{p.schedules.length - 1}</span>}
                            {p.schedules.some((s) => s.paused) && <span className="badge badge-paused">Paused</span>}
                          </>
                        )}
                      </div>
                    </div>
                    <div style={{ display: 'flex', gap: 8 }}>
                      <Link className="btn btn-sm" to={`/pipelines/${p.name}`}>
                        Details
                      </Link>
                      <Link className="btn btn-sm btn-primary" to={`/pipelines/${p.name}/run`}>
                        <Play size={12} /> Run
                      </Link>
                    </div>
                  </div>
                )
              })}
            </div>
          ))
        )}
      </section>

      <Dialog
        open={picking}
        onClose={() => setParams({}, { replace: true })}
        title="Which pipeline do you want to run?"
        footer={
          <>
            <button className="btn" onClick={() => setParams({}, { replace: true })}>
              Cancel
            </button>
            <button className="btn btn-primary" disabled={!pick} onClick={() => navigate(`/pipelines/${pick}/run`)}>
              Continue to parameters
            </button>
          </>
        }
      >
        <div className="field">
          <label htmlFor="pick">Pipeline</label>
          <select id="pick" className="select" value={pick} onChange={(e) => setPick(e.target.value)}>
            <option value="">Choose a pipeline…</option>
            {pipelines.map((p) => (
              <option key={p.name} value={p.name}>
                {p.folder}/{p.name}
              </option>
            ))}
          </select>
          <span className="hint">Next you fill in its parameters and choose the mode and rate limit.</span>
        </div>
      </Dialog>
    </>
  )
}
