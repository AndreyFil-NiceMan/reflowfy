import { useMemo } from 'react'
import { Link } from 'react-router-dom'
import { ArrowRight } from 'lucide-react'
import { errorsExplorer, errorsFromManager, rangeAllowed, RANGE_HOURS, type RangeKey } from '../api/analytics'
import * as historyRead from '../api/history'
import { useHistory } from '../api/useHistory'
import { useDayOnOpen, useMaxRangeDays, useStore } from '../api/store'
import { Crumbs } from '../components/Crumbs'
import { Empty, Skeleton, Spark, useLoaded } from '../components/bits'
import { DayNotRead, useNoDay } from '../components/DayNotRead'
import { NeedsLevel, RangePicker, SyncedAgo, useLevel } from '../components/levels'
import { useAddressParams } from '../lib/addressParams'
import { ago, num } from '../lib/format'

/** Error types across every pipeline: GET /analytics/pipelines/{name}/errors, merged. */
export function Errors() {
  useDayOnOpen()
  const executions = useStore((s) => s.executions)
  const pipelines = useStore((s) => s.pipelines)
  // Live: the manager's grouping of the last 24 hours, once it answered.
  const day = useStore((s) => (s.source === 'live' ? s.day : null))
  const { history } = useLevel()
  // In the address, so Back from a job shows the same list.
  const [params, change] = useAddressParams()
  const range = (Object.keys(RANGE_HOURS) as RangeKey[]).find((r) => r === params.get('range')) ?? '24h'
  const pipeline = params.get('pipeline') ?? ''
  const set = (name: string, value: string) =>
    change((p) => {
      if (value) p.set(name, value)
      else p.delete(name)
    })
  const maxDays = useMaxRangeDays()
  const effective: RangeKey = rangeAllowed(range, history, maxDays) ? range : '24h'
  const settled = useLoaded(`${effective}${pipeline}`, 300)
  // With history on, the API's error types for the range; otherwise the manager's last 24
  // hours (live) or the mock's.
  const read = useHistory(
    `errors ${effective} ${pipeline}`,
    () => historyRead.errors(effective, maxDays, pipeline),
    () => errorsExplorer(executions, effective).filter((r) => !pipeline || r.pipelines.includes(pipeline)),
    history,
  )
  const fromManager = useMemo(
    () => (day ? errorsFromManager(day.errors) : errorsExplorer(executions, '24h')).filter((r) => !pipeline || r.pipelines.includes(pipeline)),
    [day, executions, pipeline],
  )
  const noDay = useNoDay()
  const rows = history ? (read.data ?? []) : noDay ? [] : fromManager
  const loaded = settled && !read.loading
  const totalJobs = rows.reduce((a, r) => a + r.failed_jobs, 0)

  return (
    <>
      <Crumbs title="Errors" items={[{ label: 'Errors' }]} />
      <div className="page-head">
        <div>
          <h1>Errors</h1>
          <p>Every error type across pipelines: how often, since when, and a failing job to open.</p>
        </div>
        <div className="actions page-tools">
          <SyncedAgo />
          <select className="select select-sm" aria-label="Pipeline" value={pipeline} onChange={(e) => set('pipeline', e.target.value)}>
            <option value="">All pipelines</option>
            {pipelines.map((p) => (
              <option key={p.name} value={p.name}>
                {p.name}
              </option>
            ))}
          </select>
          <RangePicker value={effective} onChange={(r) => set('range', r === '24h' ? '' : r)} />
        </div>
      </div>

      {!history && <NeedsLevel need="history">Showing the last 24 hours, which is what Postgres still holds.</NeedsLevel>}

      <section className="panel" aria-labelledby="h-errors">
        <div className="panel-head">
          <h2 id="h-errors">Error types</h2>
          <span className="meta num">
            {!history && noDay ? 'not known' : `${rows.length} types · ${num(totalJobs)} failed jobs`}
          </span>
          <div className="right">
            <span className="meta">Failed jobs = latest attempt per job · failures = every attempt</span>
          </div>
        </div>
        {effective === '24h' && <DayNotRead />}
        {!loaded ? (
          <div className="panel-body">
            <Skeleton rows={6} />
          </div>
        ) : read.error ? (
          <Empty title="The history could not be read">{read.error}</Empty>
        ) : !history && noDay ? null : rows.length === 0 ? (
          <Empty title="No errors in this range">Widen the range or pick another pipeline.</Empty>
        ) : (
          <div className="table-wrap">
            <table className="table stack-sm">
              <thead>
                <tr>
                  <th scope="col">Error</th>
                  <th scope="col" className="r">
                    Failed jobs
                  </th>
                  <th scope="col" className="r">
                    Failures
                  </th>
                  <th scope="col">Per {effective === '24h' ? 'hour' : 'day'}</th>
                  <th scope="col">Pipelines</th>
                  <th scope="col">Seen</th>
                  <th scope="col" />
                </tr>
              </thead>
              <tbody>
                {rows.map((r) => (
                  <tr key={r.error_type}>
                    <td className="s-a">
                      <span className="error-type">
                        <i aria-hidden="true" />
                        {r.error_type}
                      </span>
                      {!r.retried && (
                        <span className="tag" style={{ marginLeft: 8 }}>
                          never retried
                        </span>
                      )}
                      <span className="sub mono">{r.message}</span>
                    </td>
                    <td className="r num s-b" style={{ fontWeight: 600 }}>
                      {num(r.failed_jobs)}
                    </td>
                    <td className="r num s-d">{num(r.failures)}</td>
                    <td className="s-e">
                      {r.series.length ? <Spark values={r.series} width={96} height={22} color="var(--fail)" /> : <span className="muted">—</span>}
                    </td>
                    <td className="s-e">
                      {r.pipelines.map((p) => (
                        <Link key={p} to={`/pipelines/${p}`} className="tag" style={{ marginRight: 4, textDecoration: 'none' }}>
                          {p}
                        </Link>
                      ))}
                    </td>
                    <td className="s-c num">
                      <span>last {ago(r.last_seen)}</span>
                      <span className="sub">first {ago(r.first_seen)} · {num(r.affected_runs)} runs</span>
                    </td>
                    <td className="r">
                      {r.sample && (
                        <Link className="btn btn-sm" to={`/executions/${r.sample.execution_id}?tab=errors&job=${r.sample.job_id}`}>
                          Open a failing job <ArrowRight size={13} />
                        </Link>
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
    </>
  )
}
