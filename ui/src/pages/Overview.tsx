import { useMemo, useState } from 'react'
import { Link, useNavigate } from 'react-router-dom'
import { ArrowRight, CircleAlert, Clock3, Pause } from 'lucide-react'
import { overviewHistory, rangeAllowed, type RangeKey } from '../api/analytics'
import * as historyRead from '../api/history'
import { errorsFor, overview, useDayOnOpen, useMaxRangeDays, useStatsOf, useStore } from '../api/store'
import type { Execution, Schedule } from '../api/types'
import { useHistory } from '../api/useHistory'
import { Crumbs } from '../components/Crumbs'
import { Capacity, Empty, Flap, JobBars, JobFlow, MiniPlate, Remark, Skeleton, Spark, StateBadge, useLoaded, useNow } from '../components/bits'
import { RunTimeline } from '../components/RunTimeline'
import { RangePicker, SyncedAgo, useLevel } from '../components/levels'
import { ThroughputChart } from '../components/ThroughputChart'
import { ago, clock, countdown, cronText, dayWord, duration, num, rate, short, triggerLabel } from '../lib/format'
import { jobCount, noJobs } from '../lib/noJobs'
import { limitText } from '../lib/limits'

export function NowRunningBoard({
  rows,
  title = 'Now running',
  compact,
  highlight,
}: {
  rows: Execution[]
  title?: string
  compact?: boolean
  /** Pipelines to bring forward; the other rows dim. */
  highlight?: string[] | null
}) {
  const pushed = useStore((s) => s.pushed)
  const navigate = useNavigate()
  const pipelines = useStore((s) => s.pipelines)
  useStatsOf(rows)
  return (
    <section className="board" aria-labelledby="board-now" data-guide="running">
      <div className="board-head">
        <h2 className="board-title" id="board-now">
          {title}
        </h2>
        <span className="board-title-sub">
          {rows.filter((r) => r.state === 'running').length} running · {rows.filter((r) => r.state === 'paused').length} paused ·{' '}
          {rows.filter((r) => r.state === 'pending').length} planning
        </span>
        <div className="right">
          <Link to="/executions?state=active" className="board-link">
            All active <ArrowRight size={14} />
          </Link>
        </div>
      </div>
      {rows.length === 0 ? (
        <p className="board-empty">Nothing is running. Scheduled runs appear here when they start.</p>
      ) : (
        <div className="board-scroll">
          <table>
            <thead>
              <tr>
                <th scope="col">Started</th>
                <th scope="col">Pipeline</th>
                <th scope="col">Mode</th>
                <th scope="col">Jobs</th>
                {!compact && <th scope="col">In flight</th>}
                {!compact && <th scope="col">Jobs / min</th>}
                <th scope="col">State</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((e) => {
                const p = pipelines.find((x) => x.name === e.pipeline_name)
                const done = e.jobs.completed + e.jobs.failed + e.jobs.deduplicated
                const rate = e.rate_history.slice(-3).reduce((a, b) => a + b, 0) / 3
                return (
                  <tr
                    key={e.execution_id}
                    className={`clickable${highlight ? (highlight.includes(e.pipeline_name) ? ' is-focus' : ' is-dim') : ''}`}
                    onClick={() => navigate(`/executions/${e.execution_id}`)}>
                    <td className="c-time">
                      <span className="time num">{clock(e.created_at)}</span>
                    </td>
                    <td className="c-pipe">
                      <div className="pipe-id">
                        <MiniPlate name={e.pipeline_name} />
                        <div className="pipe-id-text">
                      <Link className="dest" to={`/executions/${e.execution_id}`} onClick={(ev) => ev.stopPropagation()}>
                        {e.pipeline_name}
                      </Link>
                      <span className="via">
                        {p?.folder}/ · via {p?.source.type} → {p?.destination.type} ·{' '}
                        {triggerLabel(e.triggered_by).toLowerCase()}
                      </span>
                        </div>
                      </div>
                    </td>
                    <td className="c-mode">
                      {e.mode && (
                        <span className="platform" title={e.mode === 'distributed' ? 'Distributed: Kafka and workers' : 'Local: in-process'}>
                          {e.mode === 'distributed' ? 'Distributed' : 'Local'}
                        </span>
                      )}
                    </td>
                    <td className="c-jobs">
                      <div className="flow-cell">
                        <JobFlow e={e} />
                        <div className="nums num">
                          {noJobs(e) ? (
                            <span>{jobCount(e)}</span>
                          ) : (
                            <span>
                              <b><Flap value={num(done)} /></b> / {num(e.total_jobs)}
                            </span>
                          )}
                          {e.jobs.failed > 0 && <span className="f">{num(e.jobs.failed)} failed</span>}
                        </div>
                      </div>
                    </td>
                    {!compact && (
                      <td className="c-flight">
                        {e.stats_read ? <Capacity used={e.in_flight} max={e.max_in_flight} /> : <span className="dim">—</span>}
                      </td>
                    )}
                    {!compact && (
                      <td className="c-rate">
                        <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
                          {e.stats_read ? (
                            <>
                              <Spark values={e.rate_history} width={72} height={20} color="var(--main-text)" />
                              <span className="num">
                                <Flap value={e.state === 'running' ? short(Math.round(rate)) : '0'} />
                              </span>
                            </>
                          ) : (
                            <span className="dim">—</span>
                          )}
                        </div>
                        {Boolean(e.rate_limit) && <span className="via num">limit {limitText(e.rate_limit, 'jobs')}</span>}
                        {Boolean(e.record_rate_limit) && <span className="via num">limit {limitText(e.record_rate_limit, 'records')}</span>}
                      </td>
                    )}
                    <td className="c-state">
                      <Remark e={e} />
                    </td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
      )}
      <div className="board-foot">
        <span>{pushed ? 'Updates as it happens' : 'Updates every 3 s'}</span>
        <span>Distributed: Kafka and workers · Local: in-process</span>
        <span>In flight: dispatched + running, capped at MAX_IN_FLIGHT_JOBS</span>
      </div>
    </section>
  )
}

export function NextRunsBoard({ schedules, limit = 8 }: { schedules: Schedule[]; limit?: number }) {
  const now = useNow(1000)
  const rows = [...schedules].sort((a, b) => Number(a.paused) - Number(b.paused) || Date.parse(a.next_run_at) - Date.parse(b.next_run_at)).slice(0, limit)
  return (
    <section className="board" aria-labelledby="board-next">
      <div className="board-head">
        <h2 className="board-title" id="board-next">
          Next scheduled runs
        </h2>
        <span className="board-title-sub num">{new Date(now).toLocaleTimeString('en-GB')}</span>
        <div className="right">
          <Link to="/schedules" className="board-link">
            All schedules <ArrowRight size={14} />
          </Link>
        </div>
      </div>
      <div className="board-scroll">
        <table>
          <thead>
            <tr>
              <th scope="col">Time</th>
              <th scope="col">Pipeline</th>
              <th scope="col">In</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((s) => {
              const due = !s.paused && Date.parse(s.next_run_at) - now < 5 * 60_000
              return (
              <tr key={`${s.pipeline_name}/${s.schedule_name}`} className={s.paused ? 'paused-row' : due ? 'due-row' : undefined}>
                <td className="c-time">
                  <span className="time num" style={s.paused ? { color: 'var(--board-dim)', textDecoration: 'line-through' } : undefined}>
                    {clock(s.next_run_at)}
                  </span>
                  {dayWord(s.next_run_at) && <span className="via">{dayWord(s.next_run_at)}</span>}
                </td>
                <td className="c-pipe">
                  <div className="pipe-id">
                    <MiniPlate name={s.pipeline_name} />
                    <div className="pipe-id-text">
                      <Link className="dest" to={`/pipelines/${s.pipeline_name}`}>
                        {s.pipeline_name}
                      </Link>
                      <span className="via">
                        {s.schedule_name} · {cronText(s.cron)}
                      </span>
                    </div>
                  </div>
                </td>
                <td className="c-state">
                  {s.paused ? (
                    <span className="remark remark-warn" title={s.paused_reason ?? undefined}>
                      <Pause size={13} aria-hidden="true" /> Paused
                    </span>
                  ) : (
                    <span className="countdown num">
                      {due && <span className="due">Due</span>}
                      <Flap value={countdown(s.next_run_at, now)} />
                    </span>
                  )}
                </td>
              </tr>
              )
            })}
          </tbody>
        </table>
      </div>
    </section>
  )
}

/** Every pipeline's jobs over days or weeks: `GET /analytics/overview`. A deployment without
 * history has nothing past the last 24 hours, which the panels above show. */
function HistoryPanel() {
  const pipelines = useStore((s) => s.pipelines)
  const { history } = useLevel()
  const maxDays = useMaxRangeDays()
  const [picked, setRange] = useState<RangeKey>('7d')
  const range: RangeKey = rangeAllowed(picked, history, maxDays) ? picked : '24h'
  const read = useHistory(`overview ${range}`, () => historyRead.overview(range, maxDays), () => overviewHistory(pipelines, range), history)
  if (!history) return null
  const h = read.data
  const failing = h?.top_failing.slice(0, 5) ?? []
  const per = range === '24h' ? 'hour' : 'day'
  return (
    <section className="panel" aria-labelledby="h-history">
      <div className="panel-head">
        <h2 id="h-history">History</h2>
        <SyncedAgo />
        <div className="right">
          <RangePicker value={range} onChange={setRange} />
        </div>
      </div>
      {read.error ? (
        <Empty title="The history could not be read">{read.error}</Empty>
      ) : !h ? (
        <div className="panel-body">
          <Skeleton rows={5} />
        </div>
      ) : h.jobs === 0 ? (
        <p className="empty">No job finished in this range.</p>
      ) : (
        <div className="history-grid">
          <div>
            <dl className="totals" aria-label="Totals of the range">
              <div>
                <dt>Jobs finished</dt>
                <dd className="num">{num(h.jobs)}</dd>
              </div>
              <div>
                <dt>Succeeded</dt>
                <dd className="num">{rate(h.success_rate)}</dd>
              </div>
              <div>
                <dt>Failed attempts</dt>
                <dd className={h.failures > 0 ? 'num fail' : 'num'}>{num(h.failures)}</dd>
              </div>
              <div>
                <dt>Records out</dt>
                <dd className="num">{short(h.records_out)}</dd>
              </div>
            </dl>
            <div className="panel-body">
              <JobBars days={h.days} per={per} />
              <div className="bars-axis num">
                <span>{per === 'hour' ? clock(h.days[0].at) : day(h.days[0].at)}</span>
                <span>jobs per {per}, failed in red</span>
                <span>now</span>
              </div>
            </div>
          </div>
          <div>
            <h3 className="history-side">Most failures</h3>
            {failing.length === 0 ? (
              <p className="empty">No job failed.</p>
            ) : (
              <ul className="err-list">
                {failing.map((f) => (
                  <li key={f.pipeline}>
                    <Link className="primary-cell" to={`/pipelines/${f.pipeline}`}>
                      {f.pipeline}
                    </Link>
                    <span className="num">{num(f.failures)}</span>
                  </li>
                ))}
              </ul>
            )}
          </div>
        </div>
      )}
    </section>
  )
}

const day = (at: string) => new Date(at).toLocaleDateString('en-GB', { day: 'numeric', month: 'short', timeZone: 'UTC' })

export function Overview() {
  useDayOnOpen()
  const executions = useStore((s) => s.executions)
  // Totals cover the executions that kept them (older live rows did not).
  const recordsKnown = executions.some((e) => e.records_known)
  const schedules = useStore((s) => s.schedules)
  const dlq = useStore((s) => s.dlq)
  const version = useStore((s) => s.version)
  const loaded = useLoaded('overview')
  const day = useStore((s) => s.day)
  const health = useStore((s) => s.health)
  const ov = useMemo(() => overview({ executions, day, health }), [executions, day, health])
  void version
  const { skipped, deduplicated } = ov.records_last_24h

  const active = executions.filter((e) => e.state === 'running' || e.state === 'paused' || e.state === 'pending')
  const finished = executions
    .filter((e) => e.completed_at)
    .sort((a, b) => Date.parse(b.completed_at!) - Date.parse(a.completed_at!))
    .slice(0, 7)
  const dueDlq = dlq.filter((d) => Date.parse(d.scheduled_for) <= Date.now())
  const pausedSchedules = schedules.filter((s) => s.paused)
  const failingNow = active.filter((e) => e.jobs.failed > 0)
  const pipelines = useStore((s) => s.pipelines)
  const now = useNow(1000)

  return (
    <>
      <Crumbs title="Overview" items={[{ label: 'Overview' }]} />
      <div className="page-head">
        <div>
          <h1>Overview</h1>
        </div>
      </div>

      <div className="services" data-guide="services" role="list" aria-label="Service health">
        {ov.services.map((s) => (
          <div key={s.name} className="service" role="listitem">
            <span className={`light light-${s.status}`} aria-label={s.status} />
            <span className="name">{s.name}</span>
            <span className="detail">{s.detail}</span>
          </div>
        ))}
      </div>

      <RunTimeline executions={executions} pipelines={pipelines} schedules={schedules} now={now} />

      <NowRunningBoard rows={active} />

      <div className="grid-2">
        <section className="panel" aria-labelledby="h-throughput">
          <div className="panel-head">
            <h2 id="h-throughput">Throughput</h2>
          </div>
          <dl className="totals" aria-label="Last 24 hours">
            <div>
              <dt>Jobs finished · 24 h</dt>
              <dd className="num">{num(ov.jobs_last_24h.completed)}</dd>
            </div>
            <div>
              <dt>Failed</dt>
              <dd className="num fail">{num(ov.jobs_last_24h.failed)}</dd>
            </div>
            <div>
              <dt>Records in → out</dt>
              <dd className="num">
                {recordsKnown ? `${short(ov.records_last_24h.in)} → ${short(ov.records_last_24h.out)}` : '—'}
              </dd>
            </div>
            {skipped !== null && deduplicated !== null && (
              <div>
                <dt>Skipped · deduplicated</dt>
                <dd className="num">{recordsKnown ? `${short(skipped)} · ${short(deduplicated)}` : '—'}</dd>
              </div>
            )}
          </dl>
          <div className="panel-body">{loaded ? <ThroughputChart data={ov.throughput} incident={ov.incident} /> : <Skeleton rows={6} />}</div>
        </section>
        <NextRunsBoard schedules={schedules} />
      </div>

      {(failingNow.length > 0 || dueDlq.length > 0 || pausedSchedules.length > 0) && (
        <section className="panel" aria-labelledby="h-attention" data-guide="attention">
          <div className="panel-head">
            <h2 id="h-attention">Needs attention</h2>
            <span className="meta num">{failingNow.length + pausedSchedules.length + (dueDlq.length > 0 ? 1 : 0)} items</span>
          </div>
          <ul className="attention">
            {failingNow.map((e) => {
              const top = errorsFor(e)[0]
              return (
                <li key={e.execution_id} className="attention-fail">
                  <CircleAlert size={15} aria-hidden="true" />
                  <div className="what">
                    <strong>{e.pipeline_name}</strong> is running with <span className="num">{num(e.jobs.failed)}</span> failed jobs
                    {e.jobs_retry_scheduled > 0 && <>, <span className="num">{e.jobs_retry_scheduled}</span> retries scheduled</>}
                    {top && (
                      <span className="why">
                        {top.error_type}: <span className="mono">{top.message}</span>
                      </span>
                    )}
                  </div>
                  <Link className="btn btn-sm" to={`/executions/${e.execution_id}?tab=errors`}>
                    See errors
                  </Link>
                </li>
              )
            })}
            {pausedSchedules.map((s) => (
              <li key={s.pipeline_name + s.schedule_name} className="attention-warn">
                <Pause size={15} aria-hidden="true" />
                <div className="what">
                  Schedule <strong>{s.pipeline_name} / {s.schedule_name}</strong> paused {ago(s.paused_at)}
                  {s.paused_reason && <span className="why">{s.paused_reason}</span>}
                </div>
                <Link className="btn btn-sm" to="/schedules">
                  Manage
                </Link>
              </li>
            ))}
            {dueDlq.length > 0 && (
              <li className="attention-info">
                <Clock3 size={15} aria-hidden="true" />
                <div className="what">
                  <span className="num">{dueDlq.length}</span> queued {dueDlq.length === 1 ? 'run is' : 'runs are'} due
                  <span className="why">The DLQ scheduler starts them on its next poll.</span>
                </div>
                <Link className="btn btn-sm" to="/dlq">
                  Open DLQ
                </Link>
              </li>
            )}
          </ul>
        </section>
      )}

      <HistoryPanel />

      <div className="grid-2-even">
        <section className="panel" aria-labelledby="h-failures">
          <div className="panel-head">
            <h2 id="h-failures">Failures by error type</h2>
            <span className="meta">last 24 hours</span>
            <div className="right">
              <Link to="/executions?state=failed" className="btn btn-sm btn-ghost">
                Failed runs <ArrowRight size={13} />
              </Link>
            </div>
          </div>
          {ov.failures_by_type.length === 0 ? (
            <p className="empty">No job failed in the last 24 hours.</p>
          ) : (
            <table className="table stack-sm">
              <thead>
                <tr>
                  <th scope="col">Error type</th>
                  <th scope="col">Pipelines</th>
                  <th scope="col" className="r">
                    Jobs
                  </th>
                </tr>
              </thead>
              <tbody>
                {ov.failures_by_type.map((f) => {
                  const max = ov.failures_by_type[0].count
                  return (
                    <tr key={f.error_type}>
                      <td className="s-a">
                        <span className="error-type">
                          <i aria-hidden="true" />
                          {f.error_type}
                        </span>
                        <div className="flow" style={{ marginTop: 6, height: 4, minWidth: 0 }} aria-hidden="true">
                          <span className="seg-failed" style={{ width: `${(f.count / max) * 100}%` }} />
                        </div>
                      </td>
                      <td className="s-e">
                        {f.pipelines.map((p) => (
                          <Link key={p} to={`/executions?pipeline=${p}&state=failed`} className="tag" style={{ marginRight: 4, textDecoration: 'none' }}>
                            {p}
                          </Link>
                        ))}
                      </td>
                      <td className="r num s-b" style={{ fontWeight: 700 }}>
                        {num(f.count)}
                      </td>
                    </tr>
                  )
                })}
              </tbody>
            </table>
          )}
        </section>

        <section className="panel" aria-labelledby="h-recent">
          <div className="panel-head">
            <h2 id="h-recent">Recently finished</h2>
            <SyncedAgo />
            <div className="right">
              <Link to="/executions" className="btn btn-sm btn-ghost">
                All executions <ArrowRight size={13} />
              </Link>
            </div>
          </div>
          <table className="table stack-sm">
            <thead>
              <tr>
                <th scope="col">Ended</th>
                <th scope="col">Pipeline</th>
                <th scope="col">Took</th>
                <th scope="col">State</th>
              </tr>
            </thead>
            <tbody>
              {finished.map((e) => (
                <tr key={e.execution_id}>
                  <td className="time-cell num s-c">{clock(e.completed_at!)}</td>
                  <td className="s-a">
                    <Link className="primary-cell" to={`/executions/${e.execution_id}`}>
                      {e.pipeline_name}
                    </Link>
                    <span className="sub num">
                      {jobCount(e)}{e.records_known && !noJobs(e) && ` · ${short(e.records_out)} records out`}
                    </span>
                  </td>
                  <td className="num s-d">{duration(Date.parse(e.completed_at!) - Date.parse(e.created_at))}</td>
                  <td className="s-b">
                    <StateBadge state={e.state} />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </section>
      </div>
    </>
  )
}
