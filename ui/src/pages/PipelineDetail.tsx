import { useState } from 'react'
import { Link, useParams } from 'react-router-dom'
import { ArrowRight, Pause, Play } from 'lucide-react'
import { failure, pauseSchedules, resumeSchedules, useMaxRangeDays, useStore } from '../api/store'
import { Crumbs } from '../components/Crumbs'
import { Empty, JobFlow, Magnitude, Plate, Skeleton, StateBadge } from '../components/bits'
import { Dialog, useToast } from '../components/overlays'
import { pipelineFile, pipelineSource } from '../lib/pipelineSource'
import { dailyRuns, errorsExplorer, rangeAllowed, slowestSteps, type RangeKey } from '../api/analytics'
import * as historyRead from '../api/history'
import { useHistory } from '../api/useHistory'
import { NeedsLevel, RangePicker, SyncedAgo, useLevel } from '../components/levels'
import { ago, clock, countdown, cronText, dayClock, duration, num, stepModeLabel, triggerLabel } from '../lib/format'

export function PipelineDetail() {
  const { name = '' } = useParams()
  const p = useStore((s) => s.pipelines.find((x) => x.name === name))
  const runs = useStore((s) => s.executions.filter((e) => e.pipeline_name === name))
  const toast = useToast()
  const [pausing, setPausing] = useState<string | null>(null)
  const [reason, setReason] = useState('')

  if (!p) {
    return (
      <>
        <Crumbs title="Pipeline not found" items={[{ label: 'Pipelines', to: '/pipelines' }, { label: name }]} />
        <Empty title={`No pipeline named ${name}`} action={<Link className="btn" to="/pipelines">All pipelines</Link>}>
          It is not in the registry. A pipeline whose constructor raises is skipped at startup with no error.
        </Empty>
      </>
    )
  }

  const finished = runs.filter((r) => r.completed_at)
  const okRate = finished.length ? Math.round((finished.filter((r) => r.state === 'completed').length / finished.length) * 100) : null
  const avg = finished.length ? finished.reduce((a, r) => a + (Date.parse(r.completed_at!) - Date.parse(r.created_at)), 0) / finished.length : null

  return (
    <>
      <Crumbs title={p.name} items={[{ label: 'Pipelines', to: '/pipelines' }, { label: `${p.folder}/`, to: '/pipelines' }, { label: p.name }]} />
      <div className="page-head">
        <div>
          <Plate p={p} link={false} />
          <p>{p.description}</p>
        </div>
        <div className="actions">
          <Link className="btn" to={`/executions?pipeline=${p.name}`}>
            All runs
          </Link>
          <Link className="btn btn-primary" to={`/pipelines/${p.name}/run`}>
            <Play size={14} /> Run {p.name}
          </Link>
        </div>
      </div>

      <section className="panel" aria-labelledby="h-chain">
        <div className="panel-head">
          <h2 id="h-chain">What a job does</h2>
          <span className="meta">source → transformations → destination, in order</span>
        </div>
        <div className="panel-body">
          <div className="chain">
            <span className="link ends">
              {p.source.summary.split(' · ')[0]}
              <small>{p.source.summary.split(' · ').slice(1).join(' · ')}</small>
            </span>
            {p.transformations.map((t) => (
              <span key={t.name} style={{ display: 'contents' }}>
                <ArrowRight size={14} aria-hidden="true" />
                <span className="link">
                  {t.name}
                  <small>{t.mode === 'per_record' ? 'per record' : t.mode}</small>
                </span>
              </span>
            ))}
            <ArrowRight size={14} aria-hidden="true" />
            <span className="link ends">
              {p.destination.summary.split(' · ')[0]}
              <small>{p.destination.summary.split(' · ').slice(1).join(' · ')}</small>
            </span>
          </div>
        </div>
      </section>

      <PipelineHistory name={p.name} />

      <section className="panel" aria-labelledby="h-source">
        <div className="panel-head">
          <h2 id="h-source">Pipeline class</h2>
          <span className="meta mono">{pipelineFile(p)}</span>
          <div className="right">
            <span className="meta">
              Preview locally: <code className="mono">reflowfy test {p.name}</code>
            </span>
          </div>
        </div>
        <pre className="code code-src" aria-label={`Source of ${p.name}`}>{pipelineSource(p)}</pre>
      </section>

      <div className="grid-2">
        <section className="panel" aria-labelledby="h-params">
          <div className="panel-head">
            <h2 id="h-params">Parameters</h2>
            <span className="meta">{p.kind === 'push' ? 'plus records, the pushed list' : `${p.parameters.length} declared`}</span>
          </div>
          {p.parameters.length === 0 && p.kind !== 'push' ? (
            <p className="empty">This pipeline takes no parameters.</p>
          ) : (
            <table className="table">
              <thead>
                <tr>
                  <th scope="col">Name</th>
                  <th scope="col">Type</th>
                  <th scope="col">Default</th>
                  <th scope="col">Description</th>
                </tr>
              </thead>
              <tbody>
                {p.kind === 'push' && (
                  <tr>
                    <td className="mono">
                      records <span className="tag">required</span>
                    </td>
                    <td>list</td>
                    <td className="dim">—</td>
                    <td>The pushed records, split into jobs of {p.records_per_job}.</td>
                  </tr>
                )}
                {p.parameters.map((x) => (
                  <tr key={x.name}>
                    <td className="mono">
                      {x.name} {x.required && <span className="tag">required</span>}
                    </td>
                    <td>{x.choices ? x.choices.join(' | ') : x.type}</td>
                    <td className="mono">{x.default === undefined ? <span className="dim">—</span> : String(x.default)}</td>
                    <td>{x.description}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </section>

        <section className="panel" aria-labelledby="h-settings">
          <div className="panel-head">
            <h2 id="h-settings">Settings</h2>
          </div>
          <div className="panel-body">
            <dl className="kv">
              <dt>Rate limit</dt>
              <dd className="num">{p.rate_limit ? `${num(p.rate_limit)} jobs/min` : 'None: unlimited'}</dd>
              <dt>Kind</dt>
              <dd>{p.kind === 'push' ? `PushPipeline, ${p.records_per_job} records per job` : 'Pulls from its source'}</dd>
              <dt>Content dedup</dt>
              <dd>{p.enable_duplicate_records ? 'Off (duplicates allowed)' : `On, by ${p.dedup_key ?? 'record content'}`}</dd>
              <dt>job_retry</dt>
              <dd>
                {p.job_retry
                  ? `${p.job_retry.max_retries} retries, ${p.job_retry.backoff_seconds}s × ${p.job_retry.multiplier} up to ${p.job_retry.max_backoff_seconds}s`
                  : 'Off: failed jobs stay failed'}
              </dd>
              <dt>End hook</dt>
              <dd>{p.has_end_hook ? 'on_execution_complete / _failed' : 'None'}</dd>
              <dt>Run path</dt>
              <dd className="mono">{p.run_path}</dd>
            </dl>
          </div>
        </section>
      </div>

      <section className="panel" aria-labelledby="h-sched">
        <div className="panel-head">
          <h2 id="h-sched">Schedules</h2>
          <span className="meta">declared in code; pause survives restarts</span>
        </div>
        {p.schedules.length === 0 ? (
          <p className="empty">Runs only on demand. Declare a schedule on the pipeline class to run it on cron.</p>
        ) : (
          <table className="table">
            <thead>
              <tr>
                <th scope="col">Schedule</th>
                <th scope="col">Cron</th>
                <th scope="col">Next run</th>
                <th scope="col">Last run</th>
                <th scope="col" className="r">
                  <span className="visually-hidden">Actions</span>
                </th>
              </tr>
            </thead>
            <tbody>
              {p.schedules.map((s) => (
                <tr key={s.schedule_name}>
                  <td>
                    <span className="primary-cell">{s.schedule_name}</span>
                    <span className="sub">{s.description}</span>
                  </td>
                  <td>
                    <span className="mono">{s.cron}</span>
                    <span className="sub">{cronText(s.cron)}</span>
                  </td>
                  <td className="num">
                    {s.paused ? (
                      <>
                        <span className="badge badge-paused">Paused</span>
                        <span className="sub">{s.paused_reason ?? 'No reason given'} · {ago(s.paused_at)}</span>
                      </>
                    ) : (
                      <>
                        <span className="time-cell">{clock(s.next_run_at)}</span> <span className="dim">in {countdown(s.next_run_at)}</span>
                      </>
                    )}
                  </td>
                  <td>
                    {s.last_execution_id && s.last_state ? (
                      <Link to={`/executions/${s.last_execution_id}`} style={{ display: 'inline-flex', gap: 8, alignItems: 'center' }}>
                        <StateBadge state={s.last_state} /> <span className="dim">{ago(s.last_run_at)}</span>
                      </Link>
                    ) : (
                      <span className="dim">Not yet</span>
                    )}
                  </td>
                  <td className="r">
                    {s.paused ? (
                      <button className="btn btn-sm" onClick={() => resumeSchedules(p.name, s.schedule_name).then(() => toast('ok', `${s.schedule_name} resumed. It runs at its next cron time, not at once.`), (err: unknown) => toast('fail', failure(err)))}>
                        <Play size={12} /> Resume
                      </button>
                    ) : (
                      <button className="btn btn-sm" onClick={() => setPausing(s.schedule_name)}>
                        <Pause size={12} /> Pause
                      </button>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </section>

      <section className="panel" aria-labelledby="h-runs">
        <div className="panel-head">
          <h2 id="h-runs">Recent runs</h2>
          <span className="meta num">
            {num(runs.length)} {runs.length === 1 ? 'run' : 'runs'}
            {okRate !== null && ` · ${okRate}% of finished runs completed`}
            {avg !== null && ` · typically ${duration(avg)}`}
          </span>
          <div className="right">
            <Link className="btn btn-sm btn-ghost" to={`/executions?pipeline=${p.name}`}>
              All runs <ArrowRight size={13} />
            </Link>
          </div>
        </div>
        {runs.length === 0 ? (
          <p className="empty">Never run here. Use Run to start the first execution.</p>
        ) : (
          <table className="table">
            <thead>
              <tr>
                <th scope="col">Started</th>
                <th scope="col">Jobs</th>
                <th scope="col" className="r">Records out</th>
                <th scope="col">State</th>
              </tr>
            </thead>
            <tbody>
              {runs.slice(0, 8).map((r) => (
                <tr key={r.execution_id}>
                  <td>
                    <Link className="primary-cell time-cell" to={`/executions/${r.execution_id}`}>
                      {dayClock(r.created_at)}
                    </Link>
                    <span className="sub">{triggerLabel(r.triggered_by)}</span>
                  </td>
                  <td style={{ minWidth: 180 }}>
                    <JobFlow e={r} />
                    <span className="sub num">{num(r.total_jobs)} jobs</span>
                  </td>
                  <td className="r">
                    {r.records_known ? <Magnitude n={r.records_out} /> : <span className="muted">—</span>}
                  </td>
                  <td>
                    <StateBadge state={r.state} />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </section>

      <Dialog
        open={pausing !== null}
        onClose={() => setPausing(null)}
        title={`Pause ${pausing ?? ''}?`}
        footer={
          <>
            <button className="btn" onClick={() => setPausing(null)}>
              Back
            </button>
            <button
              className="btn btn-primary"
              onClick={() => {
                const name = pausing
                pauseSchedules(p.name, name, reason).then(
                  () => toast('ok', `${name} paused. A manual run still works.`),
                  (err: unknown) => toast('fail', failure(err)),
                )
                setPausing(null)
                setReason('')
              }}
            >
              <Pause size={14} /> Pause schedule
            </button>
          </>
        }
      >
        <p>The scheduler skips it until you resume. Runs already started are not affected.</p>
        <div className="field">
          <label htmlFor="pause-reason">
            Reason <span className="req">optional, shown to everyone</span>
          </label>
          <input id="pause-reason" className="input" value={reason} onChange={(e) => setReason(e.target.value)} placeholder="e.g. CRM maintenance until 14:00, INC-2291" />
        </div>
      </Dialog>
    </>
  )
}

/** GET /analytics/pipelines/{name}/timeseries, /steps and /errors: ClickHouse history. */
function PipelineHistory({ name }: { name: string }) {
  const p = useStore((s) => s.pipelines.find((x) => x.name === name))!
  const executions = useStore((s) => s.executions)
  const { history } = useLevel()
  const maxDays = useMaxRangeDays()
  const [picked, setRange] = useState<RangeKey>('7d')
  const range: RangeKey = rangeAllowed(picked, history, maxDays) ? picked : '24h'
  const read = useHistory(
    `pipeline ${name} ${range}`,
    async () => {
      const [days, steps, errors] = await Promise.all([
        historyRead.daily(name, range, maxDays),
        historyRead.steps(name, range, maxDays),
        historyRead.pipelineErrors(name, range, maxDays),
      ])
      return { days, steps, errors: errors.slice(0, 4) }
    },
    () => ({
      days: dailyRuns(p, range),
      steps: slowestSteps(p, range),
      errors: errorsExplorer(executions, range).filter((r) => r.pipelines.includes(name)).slice(0, 4),
    }),
    history,
  )
  if (!history) {
    return (
      <section className="panel" aria-labelledby="h-hist">
        <div className="panel-head">
          <h2 id="h-hist">History</h2>
        </div>
        <NeedsLevel need="history">Trends, the slowest steps and this pipeline’s top errors over 30 days.</NeedsLevel>
      </section>
    )
  }
  const bar = (
    <div className="section-bar">
      <h2>History</h2>
      <SyncedAgo />
      <div className="right">
        <RangePicker value={range} onChange={setRange} />
      </div>
    </div>
  )
  if (!read.data) {
    return (
      <>
        {bar}
        <section className="panel" aria-label="History">
          {read.error ? (
            <Empty title="The history could not be read">{read.error}</Empty>
          ) : (
            <div className="panel-body">
              <Skeleton rows={5} />
            </div>
          )}
        </section>
      </>
    )
  }
  const { days, steps, errors } = read.data
  const maxJobs = Math.max(1, ...days.map((d) => d.jobs))
  const totalJobs = days.reduce((a, d) => a + d.jobs, 0)
  const totalFailed = days.reduce((a, d) => a + d.failed, 0)
  const maxP95 = Math.max(1, ...steps.map((s) => s.p95_ms))
  return (
    <>
      {bar}
      <div className="grid-2">
        <section className="panel" aria-labelledby="h-steps">
          <div className="panel-head">
            <h2 id="h-steps">Slowest steps</h2>
            <span className="meta">p95 per job, from reflowfy.job_steps (never sampled)</span>
          </div>
          {steps.length === 0 && <p className="empty">No job ran a step in this range.</p>}
          <table className="table stack-sm" hidden={steps.length === 0}>
            <thead>
              <tr>
                <th scope="col">Step</th>
                <th scope="col">p95</th>
                <th scope="col" className="r">
                  p50
                </th>
                <th scope="col" className="r">
                  p99
                </th>
                <th scope="col" className="r">
                  Skipped
                </th>
              </tr>
            </thead>
            <tbody>
              {steps.map((s) => (
                <tr key={s.step}>
                  <td className="s-a">
                    <strong>{s.step}</strong>
                    <span className="sub">{stepModeLabel(s.mode)} · {num(s.runs)} jobs</span>
                  </td>
                  <td className="s-b" style={{ minWidth: 140 }}>
                    <div className="hbar">
                      <span style={{ width: `${(s.p95_ms / maxP95) * 100}%` }} />
                    </div>
                    <span className="num" style={{ fontSize: 12 }}>
                      {duration(s.p95_ms)}
                    </span>
                  </td>
                  <td className="r num s-d">{duration(s.p50_ms)}</td>
                  <td className="r num s-d">{duration(s.p99_ms)}</td>
                  <td className="r num s-c">{s.skipped ? num(s.skipped) : '—'}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </section>
        <div style={{ display: 'grid', gap: 24 }}>
          <section className="panel" aria-labelledby="h-trend">
            <div className="panel-head">
              <h2 id="h-trend">Jobs per {range === '24h' ? 'hour' : 'day'}</h2>
              <span className="meta num">
                {num(totalJobs)} jobs · {num(totalFailed)} failed
              </span>
            </div>
            <div className="panel-body">
              <div className="minibars" role="img" aria-label={`Jobs per ${range === '24h' ? 'hour' : 'day'}, failed in red`}>
                {days.map((d) => (
                  <span key={d.at} title={`${new Date(d.at).toLocaleString('en-GB')}: ${d.jobs} jobs, ${d.failed} failed`}>
                    <i className="ok" style={{ height: `${((d.jobs - d.failed) / maxJobs) * 100}%` }} />
                    <i className="bad" style={{ height: `${(d.failed / maxJobs) * 100}%` }} />
                  </span>
                ))}
              </div>
            </div>
          </section>
          <section className="panel" aria-labelledby="h-perr">
            <div className="panel-head">
              <h2 id="h-perr">Top errors</h2>
              <div className="right">
                <Link to="/errors" className="btn btn-sm btn-ghost">
                  All errors <ArrowRight size={13} />
                </Link>
              </div>
            </div>
            {errors.length === 0 ? (
              <p className="empty">No failed job in this range.</p>
            ) : (
              <ul className="err-list">
                {errors.map((r) => (
                  <li key={r.error_type}>
                    <span className="error-type">
                      <i aria-hidden="true" />
                      {r.error_type}
                    </span>
                    <span className="num">{num(r.failed_jobs)} jobs</span>
                    <span className="sub mono">{r.message}</span>
                  </li>
                ))}
              </ul>
            )}
          </section>
        </div>
      </div>
    </>
  )
}
