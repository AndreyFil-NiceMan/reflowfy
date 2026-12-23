import { useState } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import { CircleAlert, History } from 'lucide-react'
import { call } from '../api/client'
import { jobAttempts } from '../api/history'
import { useHistory } from '../api/useHistory'
import { Crumbs } from '../components/Crumbs'
import { CopyText, Empty, NoJobsCallout, NoJobsTag, Skeleton, StateBadge } from '../components/bits'
import { JobDetail } from '../components/JobDetail'
import { KibanaLink, SyncedAgo } from '../components/levels'
import { Drawer } from '../components/overlays'
import { duration, fullTime, num, shortId, triggerLabel } from '../lib/format'

const PAGE = 25
const OUTCOMES = ['all', 'completed', 'failed', 'deduplicated', 'skipped', 'cancelled'] as const

/** A run Postgres no longer holds (purged after its retention), read from ClickHouse history:
 * `GET /analytics/executions/{id}` and its jobs, one row per finished attempt. Nothing here
 * changes the run: retry and the other actions need the Postgres rows. */
export function ExecutionHistory({ id }: { id: string }) {
  const [params, setParams] = useSearchParams()
  const openJob = params.get('job')
  const showJob = (job: string | null) =>
    setParams(
      (p) => {
        const next = new URLSearchParams(p)
        if (job) next.set('job', job)
        else next.delete('job')
        return next
      },
      { replace: true },
    )
  const [outcome, setOutcome] = useState<(typeof OUTCOMES)[number]>('all')
  // The cursors that led here, newest page first in time: [] is the first page.
  const [cursors, setCursors] = useState<string[]>([])
  const run = useHistory(`run ${id}`, () => call('GET /analytics/executions/{execution_id}', { execution_id: id }), () => null)
  const cursor = cursors.at(-1) ?? null
  const jobs = useHistory(
    `jobs ${id} ${outcome} ${cursor}`,
    () =>
      call('GET /analytics/executions/{execution_id}/jobs', { execution_id: id }, { query: { outcome: outcome === 'all' ? null : outcome, cursor, limit: PAGE } }),
    () => null,
    Boolean(run.data),
  )

  if (run.loading) {
    return (
      <>
        <Crumbs title="Execution" items={[{ label: 'Executions', to: '/executions' }, { label: shortId(id) }]} />
        <Skeleton rows={8} />
      </>
    )
  }
  if (!run.data) {
    return (
      <>
        <Crumbs title="Execution not found" items={[{ label: 'Executions', to: '/executions' }, { label: 'Not found' }]} />
        <Empty title={`No execution ${shortId(id)}`} action={<Link className="btn" to="/executions">Back to executions</Link>}>
          {run.error ?? 'It is not in Postgres and not in the history.'}
        </Empty>
      </>
    )
  }

  const { execution: e, jobs_by_outcome: byOutcome, durations, slowest_jobs: slowest, failures } = run.data
  const begun = e.started_at ?? e.created_at
  // A run only completes on a whole plan: this one's held no job.
  const none = e.state === 'completed' && !e.total_jobs
  const pick = (o: (typeof OUTCOMES)[number]) => {
    setOutcome(o)
    setCursors([])
  }
  return (
    <>
      <Crumbs
        title={`${e.pipeline_name} ${shortId(e.execution_id)}`}
        items={[{ label: 'Executions', to: '/executions' }, { label: `${e.pipeline_name} · ${shortId(e.execution_id)}` }]}
      />
      <header className="exec-head">
        <div className="exec-title">
          <h1>{e.pipeline_name}</h1>
          <StateBadge state={e.state} />
          {none && <NoJobsTag />}
          {(e.depth ?? 0) > 0 && <span className="tag">depth {e.depth}</span>}
        </div>
        <div className="exec-meta">
          <span>
            Execution <CopyText text={e.execution_id} />
          </span>
          <span className="num">Started {fullTime(begun)}</span>
          {e.completed_at && <span className="num">Took {duration(Date.parse(e.completed_at) - Date.parse(begun))}</span>}
          {e.mode && <span>{e.mode === 'distributed' ? 'Distributed (Kafka + workers)' : 'Local (in-process)'}</span>}
          <span>{triggerLabel(e.triggered_by ?? null)}</span>
          <SyncedAgo />
          <KibanaLink filter={{ execution_id: e.execution_id }} from={begun} to={e.completed_at ?? null} />
        </div>
      </header>

      <div className="callout callout-warn" role="note">
        <History size={16} aria-hidden="true" />
        <div>
          <strong>Shown from history.</strong> Postgres no longer holds this run, so it cannot be retried or changed.
        </div>
      </div>
      {none && <NoJobsCallout state={e.state} />}
      {e.error_message && (
        <div className="callout callout-fail">
          <CircleAlert size={16} aria-hidden="true" />
          <div>
            <strong>{e.state === 'cancelled' ? 'Cancelled.' : 'Failed.'}</strong> {e.error_message}
          </div>
        </div>
      )}

      <div className="stat-row">
        <div className="stat">
          <span className="k">Jobs</span>
          <span className="v num">{num(e.total_jobs ?? 0)}</span>
          <span className="s">
            {Object.entries(byOutcome)
              .map(([o, n]) => `${num(n)} ${o}`)
              .join(' · ') || (none ? 'none created' : 'none finished')}
          </span>
        </div>
        <div className="stat">
          <span className="k">Failures</span>
          <span className="v num">{num(failures)}</span>
          <span className="s">every failed attempt, retried ones too</span>
        </div>
        <div className="stat">
          <span className="k">Records out</span>
          <span className="v num">{num(e.records_out ?? 0)}</span>
          <span className="s">
            of {num(e.records_in ?? 0)} in{e.records_skipped ? ` · ${num(e.records_skipped)} skipped` : ''}
          </span>
        </div>
        <div className="stat">
          <span className="k">Job duration</span>
          <span className="v num">{durations.p50_ms === null ? '—' : duration(durations.p50_ms)}</span>
          <span className="s">{durations.p99_ms === null ? 'no job finished' : `median · p99 ${duration(durations.p99_ms)} · longest ${duration(durations.max_ms ?? 0)}`}</span>
        </div>
      </div>

      <section className="panel" aria-labelledby="h-hist-jobs">
        <div className="panel-head">
          <h2 id="h-hist-jobs">Jobs</h2>
          <span className="meta">one row per finished attempt, newest first</span>
          <div className="right">
            <select className="select select-sm" aria-label="Outcome" value={outcome} onChange={(ev) => pick(ev.target.value as (typeof OUTCOMES)[number])}>
              {OUTCOMES.map((o) => (
                <option key={o} value={o}>
                  {o === 'all' ? 'Every outcome' : o}
                </option>
              ))}
            </select>
          </div>
        </div>
        {jobs.error ? (
          <Empty title="The jobs could not be read">{jobs.error}</Empty>
        ) : !jobs.data ? (
          <div className="panel-body">
            <Skeleton rows={5} />
          </div>
        ) : jobs.data.jobs.length === 0 ? (
          <p className="empty">No {outcome === 'all' ? '' : `${outcome} `}job in the history of this run.</p>
        ) : (
          <table className="table stack-sm">
            <thead>
              <tr>
                <th scope="col">Job</th>
                <th scope="col">Outcome</th>
                <th scope="col" className="r">
                  Records out
                </th>
                <th scope="col" className="r">
                  Took
                </th>
                <th scope="col">Finished</th>
                <th scope="col">Error</th>
              </tr>
            </thead>
            <tbody>
              {jobs.data.jobs.map((j) => (
                <tr key={`${j.job_id} ${j.completed_at}`}>
                  <td className="s-a">
                    <button className="copy primary-cell mono" onClick={() => showJob(j.job_id)} aria-label={`Open job ${shortId(j.job_id)}`}>
                      {shortId(j.job_id)}
                    </button>
                  </td>
                  <td className="s-b">
                    {j.outcome}
                    {j.retry_count > 0 && <span className="sub">retry {j.retry_count}</span>}
                  </td>
                  <td className="r num s-c">{num(j.records_output)}</td>
                  <td className="r num s-d">{duration(j.duration_ms)}</td>
                  <td className="num s-e">{fullTime(j.completed_at)}</td>
                  <td className="s-f">
                    {j.error_type ? (
                      <>
                        <strong>{j.error_type}</strong>
                        <span className="sub mono">{j.error_message}</span>
                      </>
                    ) : (
                      (j.skip_reason ?? <span className="muted">—</span>)
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
        <div className="table-foot">
          <span>{slowest.length > 0 && `Slowest job: ${duration(slowest[0].duration_ms)} (${shortId(slowest[0].job_id)})`}</span>
          <div className="right">
            <button className="btn btn-sm" disabled={cursors.length === 0} onClick={() => setCursors((c) => c.slice(0, -1))}>
              Newer
            </button>
            <button
              className="btn btn-sm"
              disabled={!jobs.data?.next_cursor}
              onClick={() => {
                const next = jobs.data?.next_cursor
                if (next) setCursors((c) => [...c, next])
              }}
            >
              Older
            </button>
          </div>
        </div>
      </section>

      <Drawer
        open={openJob !== null}
        onClose={() => showJob(null)}
        title={openJob ? <span>Job <span className="mono">{shortId(openJob)}</span></span> : ''}
        sub={`${e.pipeline_name} · from history`}
      >
        {openJob && <HistoryJob key={openJob} jobId={openJob} executionId={id} />}
      </Drawer>
    </>
  )
}

/** One job of a purged run: `GET /analytics/jobs/{id}`, every finished attempt of it. */
function HistoryJob({ jobId, executionId }: { jobId: string; executionId: string }) {
  // The attempt looked at, 0 the newest.
  const [at, setAt] = useState(0)
  const read = useHistory(`job ${jobId}`, () => jobAttempts(jobId, executionId), () => [])
  if (read.error) return <Empty title="The job could not be read">{read.error}</Empty>
  if (!read.data?.length) return <Skeleton rows={6} />
  const attempts = read.data
  return (
    <>
      {attempts.length > 1 && (
        <div className="segmented" role="group" aria-label="Attempts of this job">
          {attempts.map((a, i) => (
            <button key={a.updated_at} type="button" aria-pressed={i === at} onClick={() => setAt(i)}>
              {i === 0 ? 'Last attempt' : fullTime(a.updated_at)} · {a.error_type ?? a.state}
            </button>
          ))}
        </div>
      )}
      <JobDetail job={attempts[at]} traceOf={attempts[0]} />
    </>
  )
}
