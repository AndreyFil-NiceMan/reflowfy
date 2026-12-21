import { Fragment, useMemo, useState } from 'react'
import { Link, useParams, useSearchParams } from 'react-router-dom'
import { ArrowRight, Ban, ChevronLeft, ChevronRight, CircleAlert, OctagonX, Pause, Play, RotateCcw } from 'lucide-react'
import {
  ActionError,
  cancelExecution,
  errorsFor,
  findJob,
  forceFail,
  pauseExecution,
  resumeExecution,
  retryFailed,
  useErrors,
  useJobs,
  useStore,
  useWatchExecution,
} from '../api/store'
import { JOB_STATES } from '../api/types'
import type { Execution, Job, JobState } from '../api/types'
import { Crumbs } from '../components/Crumbs'
import { Capacity, CopyText, Empty, Flap, JobFlow, Skeleton, StateBadge, stateLabel, useLoaded } from '../components/bits'
import { Dialog, Drawer, useToast } from '../components/overlays'
import { jobTrace, kibanaLogsUrl, type Span } from '../api/analytics'
import { KibanaLink, NeedsLevel, SyncedAgo, useLevel } from '../components/levels'
import { ExecutionHistory } from './ExecutionHistory'
import { ago, duration, fullTime, num, short, shortId, stepModeLabel } from '../lib/format'

type Tab = 'jobs' | 'errors' | 'lineage' | 'params' | 'hooks'
const JOB_PAGE = 20

export function ExecutionDetail() {
  const { id = '' } = useParams()
  const execution = useStore((s) => s.executions.find((e) => e.execution_id === id))
  const allExecutions = useStore((s) => s.executions)
  const pipeline = useStore((s) => s.pipelines.find((p) => p.name === execution?.pipeline_name))
  const [params, setParams] = useSearchParams()
  const toast = useToast()
  const loaded = useLoaded(id, 300)
  const [dialog, setDialog] = useState<null | 'cancel' | 'fail' | 'retry'>(null)
  const [retryFilter, setRetryFilter] = useState('')
  const [failMsg, setFailMsg] = useState('')

  const tab = (params.get('tab') ?? 'jobs') as Tab
  const jobFilter = (params.get('jobs') ?? 'all') as JobState | 'all'
  const jobPage = Number(params.get('jp') ?? '1')
  const openJobId = params.get('job')

  const set = (patch: Record<string, string | null>) => {
    const next = new URLSearchParams(params)
    for (const [k, v] of Object.entries(patch)) {
      if (v === null || v === '') next.delete(k)
      else next.set(k, v)
    }
    setParams(next, { replace: true })
  }

  const watch = useWatchExecution(id)
  const liveHistory = useStore((s) => s.source === 'live' && s.history !== null)
  const rec = (n: number) => (execution?.records_known ? num(n) : '—')
  const errors = useErrors(execution)
  const jobs = useJobs(execution, jobFilter, (jobPage - 1) * JOB_PAGE, JOB_PAGE)
  const openJob = useMemo(
    () => (execution && openJobId ? findJob(execution, openJobId, jobs.jobs) : null),
    [execution, openJobId, jobs.jobs],
  )

  if (!execution && watch === 'loading') {
    return (
      <>
        <Crumbs title="Execution" items={[{ label: 'Executions', to: '/executions' }, { label: shortId(id) }]} />
        <Skeleton rows={8} />
      </>
    )
  }

  // Not in Postgres: with history on, a run purged after its retention is still in ClickHouse.
  if (!execution && liveHistory) return <ExecutionHistory id={id} />

  if (!execution) {
    return (
      <>
        <Crumbs title="Execution not found" items={[{ label: 'Executions', to: '/executions' }, { label: 'Not found' }]} />
        <Empty title={`No execution ${shortId(id)}`} action={<Link className="btn" to="/executions">Back to executions</Link>}>
          It may belong to another environment, or the ID is mistyped. The manager answers 404 for it.
        </Empty>
      </>
    )
  }

  const e = execution
  const terminal = ['completed', 'failed', 'cancelled'].includes(e.state)
  const done = e.jobs.completed + e.jobs.failed + e.jobs.deduplicated
  const end = e.completed_at ? Date.parse(e.completed_at) : Date.now()
  // When it began: the first move to running (executions.started_at); the creation time for
  // a run still pending, or a row from before the column.
  const begun = e.started_at ?? e.created_at
  const parent = e.parent_execution_id ? allExecutions.find((x) => x.execution_id === e.parent_execution_id) : null

  const act = async (fn: () => Promise<string>) => {
    try {
      toast('ok', await fn())
    } catch (err) {
      toast('fail', err instanceof ActionError ? err.message : 'The manager did not answer. Nothing was changed.')
    }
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
          {e.depth > 0 && <span className="tag">depth {e.depth}</span>}
        </div>
        <div className="exec-meta">
          <span>
            Execution <CopyText text={e.execution_id} />
          </span>
          <span className="num">Started {fullTime(begun)}</span>
          <span className="num">
            {terminal ? 'Took' : 'Running for'} {e.state === 'pending' ? '—' : duration(end - Date.parse(begun))}
          </span>
          {e.mode && <span>{e.mode === 'distributed' ? 'Distributed (Kafka + workers)' : 'Local (in-process)'}</span>}
          <span>
            {e.triggered_by === 'schedule'
              ? 'Started by a schedule'
              : e.triggered_by === 'pipeline_start'
                ? 'Started by a job of '
                : e.triggered_by === 'run_pipeline'
                  ? 'Chained by a hook of '
                  : e.triggered_by === 'dlq'
                    ? 'Started from the DLQ'
                    : 'Started from the API'}
            {parent && (
              <Link to={`/executions/${parent.execution_id}`}>
                {parent.pipeline_name} · {shortId(parent.execution_id)}
              </Link>
            )}
          </span>
          {terminal && <SyncedAgo />}
        </div>
        <div className="exec-actions">
          {e.state === 'running' || e.state === 'pending' ? (
            <button className="btn" onClick={() => void act(async () => (await pauseExecution(e.execution_id), 'Paused. Jobs already in flight will finish; nothing new is sent.'))}>
              <Pause size={14} /> Pause
            </button>
          ) : null}
          {e.state === 'paused' && (
            <button className="btn btn-primary" onClick={() => void act(async () => (await resumeExecution(e.execution_id), 'Resumed. A new dispatch loop picked the execution up.'))}>
              <Play size={14} /> Resume
            </button>
          )}
          {e.jobs.failed > 0 && e.state !== 'paused' && (
            <button className="btn" onClick={() => setDialog('retry')}>
              <RotateCcw size={14} /> Retry failed jobs
            </button>
          )}
          <KibanaLink href={kibanaLogsUrl({ execution_id: e.execution_id })} />
          {!terminal && (
            <div className="danger-zone">
              <button className="btn btn-danger" onClick={() => setDialog('cancel')}>
                <Ban size={14} /> Cancel execution
              </button>
              <button className="btn btn-ghost" onClick={() => setDialog('fail')}>
                <OctagonX size={14} /> Force fail
              </button>
            </div>
          )}
        </div>
      </header>

      {e.error_message && (
        <div className={`callout ${e.state === 'cancelled' ? 'callout-warn' : 'callout-fail'}`}>
          <CircleAlert size={16} />
          <div>
            <strong>{e.state === 'cancelled' ? 'Cancelled.' : 'Failed.'}</strong> {e.error_message}
            {e.error_message.includes('planning') && ' The source position is not saved, so a plan cannot be continued.'}
          </div>
          {e.error_message.includes('planning') && pipeline && (
            <div className="actions">
              <Link className="btn btn-sm" to={`/pipelines/${pipeline.name}/run?from=${e.execution_id}`}>
                Run again with the same params
              </Link>
            </div>
          )}
        </div>
      )}
      {e.state === 'paused' && (
        <div className="callout callout-warn">
          <Pause size={16} />
          <div>
            <strong>Paused.</strong> {num(e.jobs.pending)} jobs wait as pending. Resume starts a new dispatch loop; nothing is lost.
          </div>
        </div>
      )}

      <section className="panel" aria-labelledby="h-jobs-state">
        <div className="panel-head">
          <h2 id="h-jobs-state">Jobs</h2>
          <span className="meta num">
            <Flap value={num(done)} /> of {num(e.total_jobs)} finished · {e.plan_complete ? 'plan complete' : e.state === 'pending' ? 'planning…' : 'plan incomplete'}
          </span>
          <div className="right" style={{ minWidth: 220 }}>
            {!terminal && <Capacity used={e.in_flight} max={e.max_in_flight} />}
          </div>
        </div>
        <div className="panel-body" style={{ display: 'grid', gap: 16 }}>
          <JobFlow e={e} large />
          <div style={{ display: 'flex', gap: 32, flexWrap: 'wrap', alignItems: 'center', fontSize: 13 }}>
            <div>
              <div className="dim" style={{ fontSize: 12 }}>Checkpoints (planning batches of 500)</div>
              <div className="checkpoints" style={{ marginTop: 6 }} aria-label={`${e.checkpoints_done} of ${e.checkpoints_total} checkpoints done`}>
                {Array.from({ length: Math.min(e.checkpoints_total, 40) }, (_, i) => (
                  <i key={i} className={i < e.checkpoints_done ? 'done' : i === e.checkpoints_done && !terminal ? 'now' : undefined} />
                ))}
                {e.checkpoints_total > 40 && <span className="dim">+{e.checkpoints_total - 40}</span>}
              </div>
            </div>
            <div>
              <div className="dim" style={{ fontSize: 12 }}>Rate limit</div>
              <div style={{ fontWeight: 600, marginTop: 2 }}>{e.rate_limit ? `${num(e.rate_limit)} jobs / min` : 'Unlimited'}</div>
            </div>
            {e.jobs_retry_scheduled > 0 && (
              <div>
                <div className="dim" style={{ fontSize: 12 }}>job_retry</div>
                <div style={{ fontWeight: 600, marginTop: 2 }}>{e.jobs_retry_scheduled} retries scheduled</div>
              </div>
            )}
          </div>
        </div>
        <div className="state-legend" role="group" aria-label="Filter jobs by state">
          {JOB_STATES.map((s) => (
            <button key={s} onClick={() => set({ tab: 'jobs', jobs: s, jp: null })} aria-pressed={jobFilter === s}>
              <span className="k">
                <i className={`seg-${s}`} aria-hidden="true" />
                {stateLabel(s)}
              </span>
              <span className="v num" style={s === 'failed' && e.jobs.failed > 0 ? { color: 'var(--fail)' } : undefined}>
                <Flap value={num(e.jobs[s])} />
              </span>
            </button>
          ))}
        </div>
      </section>

      <dl className="figures" aria-label="Records">
        <div className="figure">
          <dt>Records in</dt>
          <dd className="num"><Flap value={rec(e.records_in)} /></dd>
          <span className="note">fetched by the source</span>
        </div>
        <div className="figure">
          <dt>Records out</dt>
          <dd className="num"><Flap value={rec(e.records_out)} /></dd>
          <span className="note">sent to {pipeline?.destination.type ?? 'the destination'}</span>
        </div>
        <div className="figure">
          <dt>Skipped</dt>
          <dd className="num">{rec(e.records_skipped)}</dd>
          <span className="note">see job steps for reasons</span>
        </div>
        <div className="figure">
          <dt>Deduplicated</dt>
          <dd className="num">{rec(e.records_deduplicated)}</dd>
          <span className="note">{pipeline?.enable_duplicate_records ? 'dedup off for this pipeline' : `by ${pipeline?.dedup_key ?? 'record content'}`}</span>
        </div>
        <div className="figure">
          <dt>Child runs</dt>
          <dd className="num">{e.children.length}</dd>
          <span className="note">started with start_pipeline</span>
        </div>
      </dl>

      <div>
        <div className="tabs" role="tablist" aria-label="Execution details">
          {(
            [
              ['jobs', 'Jobs', e.total_jobs, false],
              ['errors', 'Errors', e.jobs.failed, e.jobs.failed > 0],
              ['lineage', 'Child pipelines', e.children.length + (parent ? 1 : 0), false],
              ['params', 'Parameters', null, false],
              ['hooks', 'Hooks & timeline', null, Boolean(e.hooks?.error)],
            ] as [Tab, string, number | null, boolean][]
          ).map(([k, label, count, alert]) => (
            <button key={k} role="tab" id={`tab-${k}`} aria-selected={tab === k} aria-controls={`panel-${k}`} className="tab" onClick={() => set({ tab: k })}>
              {label}
              {count !== null && <span className={`count num ${alert ? 'alert' : ''}`}>{short(count)}</span>}
              {count === null && alert && <span className="count alert">!</span>}
            </button>
          ))}
        </div>

        <div role="tabpanel" id={`panel-${tab}`} aria-labelledby={`tab-${tab}`} className="panel" style={{ borderTop: 0 }}>
          {!loaded || (tab === 'jobs' && jobs.loading) ? (
            <Skeleton rows={6} />
          ) : tab === 'jobs' ? (
            <JobsTab e={e} jobs={jobs.jobs} total={jobs.total} filter={jobFilter} page={jobPage} set={set} />
          ) : tab === 'errors' ? (
            <ErrorsTab e={e} errors={errors} onRetry={(text) => {
              setRetryFilter(text)
              setDialog('retry')
            }} set={set} />
          ) : tab === 'lineage' ? (
            <LineageTab e={e} parent={parent ?? null} />
          ) : tab === 'params' ? (
            <ParamsTab e={e} />
          ) : (
            <HooksTab e={e} />
          )}
        </div>
      </div>

      <Drawer
        open={Boolean(openJob)}
        onClose={() => set({ job: null })}
        title={openJob ? <span>Job <span className="mono">{shortId(openJob.job_id)}</span></span> : ''}
        sub={openJob ? `${e.pipeline_name} · batch ${openJob.batch_number}` : undefined}
      >
        {openJob && <JobDetail job={openJob} pipelineName={e.pipeline_name} params={e.runtime_params} />}
      </Drawer>

      <Dialog
        open={dialog === 'cancel'}
        onClose={() => setDialog(null)}
        title="Cancel this execution?"
        footer={
          <>
            <button className="btn" onClick={() => setDialog(null)}>
              Keep running
            </button>
            <button
              className="btn btn-danger-solid"
              onClick={() => {
                setDialog(null)
                void act(async () => `Cancelled. ${num((await cancelExecution(e.execution_id)).jobs_cancelled)} jobs that had not started were cancelled.`)
              }}
            >
              Cancel execution
            </button>
          </>
        }
      >
        <p>
          The {num(e.jobs.pending + e.jobs.dispatched)} jobs no worker has started are marked cancelled and dispatch stops within a
          second. The {num(e.jobs.running)} jobs already running cannot be interrupted and will finish, so a few more records may
          still arrive.
        </p>
        <p>This cannot be undone. A cancelled execution can not be resumed; start a new run instead.</p>
      </Dialog>

      <Dialog
        open={dialog === 'fail'}
        onClose={() => setDialog(null)}
        title="Force-fail this execution?"
        footer={
          <>
            <button className="btn" onClick={() => setDialog(null)}>
              Back
            </button>
            <button
              className="btn btn-danger-solid"
              onClick={() => {
                setDialog(null)
                void act(async () => (await forceFail(e.execution_id, failMsg), 'Marked failed. Its on_execution_failed hook will run once.'))
              }}
            >
              Mark failed
            </button>
          </>
        }
      >
        <p>For a run that is stuck. The execution moves to failed with your message; jobs already running still finish.</p>
        <div className="field">
          <label htmlFor="fail-msg">Error message</label>
          <input id="fail-msg" className="input" placeholder="e.g. Stuck after the Kafka outage, re-run tomorrow" value={failMsg} onChange={(ev) => setFailMsg(ev.target.value)} />
          <span className="hint">Stored as error_message and shown to everyone who opens this run.</span>
        </div>
      </Dialog>

      <Dialog
        open={dialog === 'retry'}
        onClose={() => {
          setDialog(null)
          setRetryFilter('')
        }}
        title="Retry failed jobs"
        footer={
          <>
            <button className="btn" onClick={() => setDialog(null)}>
              Back
            </button>
            <button
              className="btn btn-primary"
              onClick={() => {
                setDialog(null)
                void act(async () => `${num((await retryFailed(e.execution_id, retryFilter || undefined)).requeued)} jobs requeued. The execution is running again.`)
                setRetryFilter('')
              }}
            >
              <RotateCcw size={14} /> Requeue {retryFilter ? 'matching' : 'all failed'} jobs
            </button>
          </>
        }
      >
        <p>
          Requeued jobs run from the start. A job that failed after a partial write sends those records again
          {pipeline && !pipeline.enable_duplicate_records ? ', unless content dedup drops them (it is on for this pipeline).' : '.'}
        </p>
        <div className="field">
          <label htmlFor="retry-filter">Only jobs whose error contains</label>
          <select id="retry-filter" className="select" value={retryFilter} onChange={(ev) => setRetryFilter(ev.target.value)}>
            <option value="">Any error ({num(e.jobs.failed)} jobs)</option>
            {errors.map((g) => (
              <option key={`${g.error_type}:${g.message}`} value={g.message}>
                {g.error_type}: {g.message.length > 60 ? `${g.message.slice(0, 60)}…` : g.message} ({num(g.count)} jobs)
              </option>
            ))}
          </select>
          <span className="hint">Sent as POST /executions/{shortId(e.execution_id)}…/retry-failed?error_contains=…</span>
        </div>
      </Dialog>
    </>
  )
}

function JobsTab({
  e,
  jobs,
  total,
  filter,
  page,
  set,
}: {
  e: Execution
  jobs: Job[]
  total: number
  filter: JobState | 'all'
  page: number
  set: (p: Record<string, string | null>) => void
}) {
  const pages = Math.max(1, Math.ceil(total / JOB_PAGE))
  return (
    <>
      <div className="filters">
        <div className="segmented" role="group" aria-label="Job state">
          <button aria-pressed={filter === 'all'} onClick={() => set({ jobs: null, jp: null })}>
            All <span className="count num">{short(e.total_jobs)}</span>
          </button>
          {JOB_STATES.filter((s) => e.jobs[s] > 0).map((s) => (
            <button key={s} aria-pressed={filter === s} onClick={() => set({ jobs: s, jp: null })}>
              {stateLabel(s)} <span className="count num">{short(e.jobs[s])}</span>
            </button>
          ))}
        </div>
      </div>
      {total === 0 ? (
        <Empty title={e.total_jobs === 0 ? 'No jobs planned yet' : `No ${filter} jobs`}>
          {e.total_jobs === 0
            ? 'The manager is running the source to plan this execution. Jobs appear as each checkpoint of 500 is saved.'
            : 'Pick another state above.'}
        </Empty>
      ) : (
        <div className="table-wrap">
          <table className="table">
            <thead>
              <tr>
                <th scope="col">Job</th>
                <th scope="col">Batch</th>
                <th scope="col">State</th>
                <th scope="col" className="r">Records</th>
                <th scope="col" className="r">Took</th>
                <th scope="col" className="hide-sm">Slice</th>
                <th scope="col">Error</th>
              </tr>
            </thead>
            <tbody>
              {jobs.map((j) => (
                <tr key={j.job_id} className="clickable" onClick={() => set({ job: j.job_id })}>
                  <td>
                    <button className="copy primary-cell mono" onClick={(ev) => { ev.stopPropagation(); set({ job: j.job_id }) }}>
                      {shortId(j.job_id)}
                    </button>
                  </td>
                  <td className="num">{j.batch_number}</td>
                  <td>
                    <StateBadge state={j.state} />
                  </td>
                  <td className="r num">
                    {j.stats.records_fetched ? `${num(j.stats.records_fetched)} → ${num(j.stats.records_sent)}` : '—'}
                  </td>
                  <td className="r num">{j.duration_ms ? duration(j.duration_ms) : j.state === 'running' ? 'running' : '—'}</td>
                  <td className="hide-sm mono dim" style={{ maxWidth: 260, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
                    {j.source.slice}
                  </td>
                  <td style={{ maxWidth: 340 }}>
                    {j.error_type ? (
                      <span style={{ color: 'var(--fail)', fontWeight: 600 }}>{j.error_type}</span>
                    ) : j.stats.records_skipped > 0 ? (
                      <span className="dim num">{num(j.stats.records_skipped)} skipped</span>
                    ) : null}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      <div className="table-foot">
        <span className="num">
          {total === 0 ? '' : `${(page - 1) * JOB_PAGE + 1}–${Math.min(page * JOB_PAGE, total)} of ${num(total)} · oldest first`}
        </span>
        <div className="right">
          <button className="btn btn-sm btn-icon" aria-label="Previous page" disabled={page <= 1} onClick={() => set({ jp: String(page - 1) })}>
            <ChevronLeft size={15} />
          </button>
          <span className="num">
            Page {page} of {num(pages)}
          </span>
          <button className="btn btn-sm btn-icon" aria-label="Next page" disabled={page >= pages} onClick={() => set({ jp: String(page + 1) })}>
            <ChevronRight size={15} />
          </button>
        </div>
      </div>
    </>
  )
}

function ErrorsTab({
  e,
  errors,
  onRetry,
  set,
}: {
  e: Execution
  errors: ReturnType<typeof errorsFor>
  onRetry: (text: string) => void
  set: (p: Record<string, string | null>) => void
}) {
  if (errors.length === 0) {
    return <Empty title="No failed jobs">Every job of this execution that finished, finished without an error.</Empty>
  }
  return (
    <div>
      {errors.map((g) => (
        <div key={`${g.error_type}:${g.message}`} className="error-group">
          <div style={{ display: 'grid', gap: 6, minWidth: 0 }}>
            <span className="error-type">
              <i aria-hidden="true" /> {g.error_type}
              {['PermanentDestinationError', 'RecordValidationError', 'StepOutputError'].includes(g.error_type) && (
                <span className="tag">never retried by job_retry</span>
              )}
            </span>
            <span className="error-msg">{g.message}</span>
            <span className="dim num" style={{ fontSize: 12 }}>
              First {ago(g.first_seen)} · last {ago(g.last_seen)}
            </span>
            <div style={{ display: 'flex', gap: 8, marginTop: 4 }}>
              {e.state !== 'paused' && (
                <button className="btn btn-sm" onClick={() => onRetry(g.message)}>
                  <RotateCcw size={13} /> Retry these {num(g.count)}
                </button>
              )}
              <button className="btn btn-sm btn-ghost" onClick={() => set({ job: g.sample_job_id })}>
                Open a sample job <ArrowRight size={13} />
              </button>
              <button className="btn btn-sm btn-ghost" onClick={() => set({ tab: 'jobs', jobs: 'failed', jp: null })}>
                List failed jobs
              </button>
            </div>
          </div>
          <div className="error-count num" aria-label={`${g.count} jobs`}>
            {num(g.count)}
            <div className="dim" style={{ fontSize: 12, fontWeight: 500, marginTop: 4 }}>jobs</div>
          </div>
        </div>
      ))}
    </div>
  )
}

function LineageTab({ e, parent }: { e: Execution; parent: Execution | null }) {
  if (!parent && e.children.length === 0) {
    return (
      <Empty title="No child pipelines">
        A job starts one with <span className="mono">start_pipeline()</span> or a <span className="mono">pipeline_destination</span>. Children
        are started by the manager once the job that asked completes.
      </Empty>
    )
  }
  return (
    <div className="lineage">
      {parent && (
        <div className="lineage-node">
          <span className="rail-line" aria-hidden="true" />
          <div>
            <Link className="primary-cell" to={`/executions/${parent.execution_id}`} style={{ fontWeight: 600 }}>
              {parent.pipeline_name}
            </Link>
            <div className="dim" style={{ fontSize: 12 }}>Parent · depth {parent.depth}</div>
          </div>
          <StateBadge state={parent.state} />
        </div>
      )}
      <div className="lineage-node self" style={{ paddingLeft: parent ? 40 : undefined }}>
        <span className="rail-line" aria-hidden="true" />
        <div>
          <span style={{ fontWeight: 700 }}>{e.pipeline_name}</span>
          <div className="dim" style={{ fontSize: 12 }}>This execution · depth {e.depth}</div>
        </div>
        <StateBadge state={e.state} />
      </div>
      {e.children.map((c) => (
        <div key={c.execution_id} className="lineage-node" style={{ paddingLeft: parent ? 64 : 40 }}>
          <span className="rail-line" aria-hidden="true" />
          <div>
            {c.status === 'started' ? (
              <Link className="primary-cell" to={`/executions/${c.execution_id}`} style={{ fontWeight: 600 }}>
                {c.pipeline_name}
              </Link>
            ) : (
              <span style={{ fontWeight: 600 }}>{c.pipeline_name}</span>
            )}
            <div className="dim num" style={{ fontSize: 12 }}>
              {num(c.records)} records pushed · depth {c.depth} · <span className="mono">{shortId(c.execution_id)}</span>
              {c.status === 'pending' && ' · waiting for the start poller'}
              {c.status === 'failed' && ' · could not start: params no longer valid for the target'}
            </div>
          </div>
          {c.state ? <StateBadge state={c.state} /> : <span className={`badge ${c.status === 'failed' ? 'badge-failed' : 'badge-pending'}`}><span className="dot" />{c.status === 'failed' ? 'Start failed' : 'Not started'}</span>}
        </div>
      ))}
    </div>
  )
}

function ParamsTab({ e }: { e: Execution }) {
  return (
    <div className="panel-body grid-2-even" style={{ alignItems: 'start' }}>
      <div className="section">
        <h3 style={{ fontSize: 14 }}>Runtime parameters</h3>
        <pre className="code">{JSON.stringify(e.runtime_params, null, 2)}</pre>
        <p className="dim" style={{ fontSize: 12 }}>
          Credentials are masked by the manager before they leave it. A push run shows the number of records, not the records.
        </p>
      </div>
      <div className="section">
        <h3 style={{ fontSize: 14 }}>Plan</h3>
        <dl className="kv">
          <dt>Total jobs</dt>
          <dd className="num">{num(e.total_jobs)}</dd>
          <dt>Plan complete</dt>
          <dd>{e.plan_complete ? 'Yes' : 'No'}</dd>
          <dt>Checkpoints</dt>
          <dd className="num">
            {e.checkpoints_done} / {e.checkpoints_total}
          </dd>
          <dt>Rate limit</dt>
          <dd>{e.rate_limit ? `${num(e.rate_limit)} jobs / min (persisted at planning)` : 'Unlimited'}</dd>
          <dt>In-flight window</dt>
          <dd className="num">{num(e.max_in_flight)} jobs</dd>
          <dt>Mode</dt>
          <dd>{e.mode ?? 'Not recorded'}</dd>
          <dt>Created</dt>
          <dd className="num">{fullTime(e.created_at)}</dd>
          <dt>Started</dt>
          <dd className="num">{fullTime(e.started_at)}</dd>
          <dt>Ended</dt>
          <dd className="num">{fullTime(e.completed_at)}</dd>
        </dl>
      </div>
    </div>
  )
}

function HooksTab({ e }: { e: Execution }) {
  const events: { at: string | null; text: string; tone?: 'fail' | 'warn' }[] = [
    { at: e.created_at, text: `Execution created (${e.triggered_by === 'api' ? 'POST /run' : e.triggered_by})` },
    { at: e.started_at, text: 'Planning started: source split into jobs' },
    ...(e.plan_complete ? [{ at: e.started_at, text: `Plan complete: ${num(e.total_jobs)} jobs in ${e.checkpoints_total} checkpoints` }] : []),
    ...(e.state === 'paused' ? [{ at: null, text: 'Paused by operator', tone: 'warn' as const }] : []),
    ...(e.completed_at ? [{ at: e.completed_at, text: `Execution ${e.state}`, tone: e.state === 'failed' ? ('fail' as const) : undefined }] : []),
    ...(e.hooks?.fired_at ? [{ at: e.hooks.fired_at, text: `on_execution_${e.state === 'completed' ? 'complete' : e.state} fired` }] : []),
    ...(e.hooks?.finished_at
      ? [{ at: e.hooks.finished_at, text: e.hooks.error ? `Hook failed: ${e.hooks.error}` : 'Hook finished', tone: e.hooks.error ? ('fail' as const) : undefined }]
      : []),
  ].filter((x) => x.at !== undefined)
  return (
    <div className="panel-body grid-2-even" style={{ alignItems: 'start' }}>
      <div className="section">
        <h3 style={{ fontSize: 14 }}>Lifecycle hook</h3>
        {e.hooks ? (
          <dl className="kv">
            <dt>Fired</dt>
            <dd className="num">{fullTime(e.hooks.fired_at)}</dd>
            <dt>Finished</dt>
            <dd className="num">{fullTime(e.hooks.finished_at)}</dd>
            <dt>Result</dt>
            <dd>{e.hooks.error ? <span style={{ color: 'var(--fail)' }}>{e.hooks.error}</span> : 'Returned normally'}</dd>
          </dl>
        ) : (
          <p className="dim">
            {['completed', 'failed', 'cancelled'].includes(e.state)
              ? 'This pipeline defines no on_execution_* hook.'
              : 'Hooks run once, when the execution ends. A hook error never changes the execution’s state.'}
          </p>
        )}
      </div>
      <div className="section">
        <h3 style={{ fontSize: 14 }}>Timeline</h3>
        <ol style={{ listStyle: 'none', padding: 0, margin: 0, display: 'grid', gap: 10 }}>
          {events.map((ev, i) => (
            <li key={i} style={{ display: 'grid', gridTemplateColumns: '92px 1fr', gap: 12, fontSize: 13 }}>
              <span className="num dim">{ev.at ? new Date(ev.at).toLocaleTimeString('en-GB') : '—'}</span>
              <span style={ev.tone === 'fail' ? { color: 'var(--fail)', fontWeight: 600 } : ev.tone === 'warn' ? { color: 'var(--warn)', fontWeight: 600 } : undefined}>
                {ev.text}
              </span>
            </li>
          ))}
        </ol>
      </div>
    </div>
  )
}

/** The v2 message the manager put on reflow.jobs for this job (no records travel on the wire). */
function jobMessage(job: Job, pipelineName: string, params: Record<string, unknown>) {
  return {
    schema_version: 2,
    execution_id: job.execution_id,
    job_id: job.job_id,
    pipeline_name: pipelineName,
    source: { type: job.source.type, config: { slice: job.source.slice } },
    metadata: {
      runtime_params: params,
      batch_number: job.batch_number,
      ...(job.stats.retry_count > 0 ? { retry_count: job.stats.retry_count, is_retry: true } : {}),
    },
  }
}

/** The worker's log events for this job, in order, as the JSON formatter names them. */
function jobLog(job: Job): string[] {
  const s = job.stats
  // A row without created_at (an old manager) would make toISOString throw and take the page down.
  let t = Date.parse(job.created_at) || Date.parse(job.updated_at) || 0
  const at = (ms: number) => {
    t += ms
    return new Date(t).toISOString().slice(11, 23)
  }
  const out = [`${at(0)} INFO  job_claimed          attempt=${job.attempts} source=${job.source.type}`]
  out.push(`${at(40)} INFO  records_fetched      count=${s.records_fetched}`)
  for (const st of s.steps) {
    out.push(`${at(st.duration_ms)} DEBUG transform_applied    step=${st.name} mode=${st.mode} in=${st.records_in} out=${st.records_out}`)
    const skipped = Object.values(st.skip_reasons).reduce((a, b) => a + b, 0)
    if (skipped > 0) out.push(`${at(1)} INFO  records_skipped      step=${st.name} count=${skipped}`)
  }
  for (const [step, n] of Object.entries(s.step_retries)) out.push(`${at(5)} INFO  step_retry           step=${step} retries=${n}`)
  if (s.records_deduplicated > 0) out.push(`${at(8)} INFO  records_deduplicated count=${s.records_deduplicated}`)
  if (s.skip_reason) out.push(`${at(2)} INFO  job_dropped          skip_reason="${s.skip_reason}"`)
  if (job.state === 'failed') {
    out.push(`${at(30)} ERROR job_failed           error_type=${job.error_type}`)
    if (s.retry_scheduled) out.push(`${at(1)} INFO  job_retry_scheduled  retry_in_seconds=${s.retry_in_seconds}`)
  } else if (job.state === 'completed' || job.state === 'deduplicated') {
    out.push(`${at(30)} INFO  job_${job.state}${' '.repeat(Math.max(1, 16 - job.state.length))}sent=${s.records_sent}`)
  }
  return out
}

function jobMetric(job: Job): string {
  const status = job.stats.skip_reason ? 'skipped' : job.stats.retry_scheduled ? 'retry_scheduled' : job.state
  return `reflowfy_jobs_processed_total{status="${status}"}`
}

/** GET /analytics/jobs/{id}/trace: the waterfall, only when the worker kept the trace. */
function TraceSection({ job, pipelineName }: { job: Job; pipelineName?: string }) {
  const p = useStore((s) => s.pipelines.find((x) => x.name === pipelineName))
  const { telemetry } = useLevel()
  const trace = jobTrace(job, p)
  const done = job.state === 'completed' || job.state === 'failed' || job.state === 'deduplicated'
  return (
    <section className="section">
      <div className="section-head">
        <h3 style={{ fontSize: 14 }}>Trace</h3>
        {telemetry && done && <span className="meta mono">{trace.trace_id.slice(0, 16)}…</span>}
        <div className="right">
          <KibanaLink href={kibanaLogsUrl({ job_id: job.job_id })} />
        </div>
      </div>
      {!telemetry ? (
        <NeedsLevel need="telemetry">The source → steps → destinations waterfall comes from the job’s trace.</NeedsLevel>
      ) : !done ? (
        <p className="dim" style={{ fontSize: 13 }}>The trace is written when the job finishes.</p>
      ) : !trace.kept ? (
        <p className="dim" style={{ fontSize: 13 }}>
          Trace not kept (sampled out). Every failed or slow job is traced, and about 1 in 10 of the others. Step timings above are never
          sampled; the logs still carry this job’s trace id.
        </p>
      ) : (
        <Waterfall spans={trace.spans} reason={trace.reason} />
      )}
    </section>
  )
}

function Waterfall({ spans, reason }: { spans: Span[]; reason: string | null }) {
  const total = Math.max(1, ...spans.map((s) => s.start_ms + s.duration_ms))
  return (
    <div className="waterfall" role="table" aria-label="Spans of this job">
      <div className="wf-head" role="row">
        <span role="columnheader">Span</span>
        <span role="columnheader">
          0 → {duration(total)} · kept because {reason}
        </span>
      </div>
      {spans.map((s) => (
        <div key={s.id} className={`wf-row wf-${s.status}`} role="row">
          <div className="wf-name" role="cell" style={{ paddingLeft: s.depth * 14 }}>
            <span className="wf-label">{s.name}</span>
            <span className="wf-attrs mono">{s.attrs}</span>
            {s.events.map((ev) => (
              <span key={ev} className="wf-event">
                {ev}
              </span>
            ))}
          </div>
          <div className="wf-track" role="cell">
            <span className="wf-bar" style={{ left: `${(s.start_ms / total) * 100}%`, width: `${Math.max(0.8, (s.duration_ms / total) * 100)}%` }} />
            <span className="wf-dur num">{duration(s.duration_ms)}</span>
          </div>
        </div>
      ))}
    </div>
  )
}

export function JobDetail({ job, pipelineName, params }: { job: Job; pipelineName?: string; params?: Record<string, unknown> }) {
  const s = job.stats
  const reasons = Object.entries(s.record_skip_reasons)
  return (
    <>
      <div style={{ display: 'flex', gap: 8, alignItems: 'center', flexWrap: 'wrap' }}>
        <StateBadge state={job.state} />
        {s.retry_count > 0 && <span className="tag">{s.retry_count} retries by job_retry</span>}
        {Object.keys(s.step_retries).length > 0 && <span className="tag">step retries</span>}
      </div>

      {job.error_type && (
        <div className="callout callout-fail" style={{ display: 'grid', gap: 6 }}>
          <strong style={{ display: 'flex', gap: 8, alignItems: 'center' }}>
            <CircleAlert size={16} /> {job.error_type}
          </strong>
          <span className="mono" style={{ fontSize: 12 }}>{job.error_message}</span>
        </div>
      )}

      <dl className="kv">
        <dt>Job ID</dt>
        <dd>
          <CopyText text={job.job_id} />
        </dd>
        <dt>Batch</dt>
        <dd className="num">{job.batch_number}</dd>
        <dt>Claims</dt>
        <dd className="num">{job.attempts} of 3 (JOB_MAX_ATTEMPTS)</dd>
        <dt>Created</dt>
        <dd className="num">{fullTime(job.created_at)}</dd>
        <dt>Last update</dt>
        <dd className="num">{fullTime(job.updated_at)}</dd>
        <dt>Took</dt>
        <dd className="num">{job.duration_ms ? duration(job.duration_ms) : '—'}</dd>
        <dt>Source slice</dt>
        <dd className="mono" style={{ fontSize: 12 }}>
          {job.source.type} · {job.source.slice}
        </dd>
        {Object.entries(job.payload_truncated).map(([where, length]) => (
          <Fragment key={where}>
            <dt>{where.split('.').pop()}</dt>
            <dd className="num">{num(length)} in the job; the first 20 are shown</dd>
          </Fragment>
        ))}
      </dl>

      <section className="section">
        <div className="section-head">
          <h3 style={{ fontSize: 14 }}>Records</h3>
        </div>
        <dl className="figures">
          <div className="figure">
            <dt>Fetched</dt>
            <dd className="num">{num(s.records_fetched)}</dd>
          </div>
          <div className="figure">
            <dt>Skipped</dt>
            <dd className="num">{num(s.records_skipped)}</dd>
          </div>
          <div className="figure">
            <dt>Deduplicated</dt>
            <dd className="num">{num(s.records_deduplicated)}</dd>
          </div>
          <div className="figure">
            <dt>Sent</dt>
            <dd className="num">{num(s.records_sent)}</dd>
          </div>
        </dl>
        {s.destination_type && (
          <p className="meta" style={{ marginTop: 8 }}>
            Sent to <span className="mono">{s.destination_type}</span>
            {s.destinations !== null && ` · ${num(s.destinations)} destination${s.destinations === 1 ? '' : 's'}`}
          </p>
        )}
      </section>

      <section className="section">
        <div className="section-head">
          <h3 style={{ fontSize: 14 }}>Steps</h3>
          <span className="meta">in the order they ran</span>
        </div>
        {s.steps.length === 0 ? (
          <p className="dim">This job has not run yet.</p>
        ) : (
          <ol className="steps" style={{ listStyle: 'none', margin: 0, padding: 0 }}>
            {s.steps.map((st, i) => (
              <li key={st.name} className="step">
                <span className="step-n" aria-hidden="true">{i + 1}</span>
                <div style={{ minWidth: 0 }}>
                  <div className="step-name">{st.name}</div>
                  <div className="step-sub num">
                    {stepModeLabel(st.mode)}
                    {st.concurrency ? ` · ${st.concurrency} at a time` : ''} · {num(st.records_in)} in → {num(st.records_out)} out
                  </div>
                  {Object.keys(st.skip_reasons).length > 0 && (
                    <ul className="reasons" aria-label="Skip reasons">
                      {Object.entries(st.skip_reasons).map(([r, n]) => (
                        <li key={r}>
                          <b className="num">{num(n)}</b> <span>{r}</span>
                        </li>
                      ))}
                    </ul>
                  )}
                </div>
                <span className="num dim">{duration(st.duration_ms)}</span>
              </li>
            ))}
          </ol>
        )}
        {reasons.length > 0 && <p className="dim" style={{ fontSize: 12 }}>Skip reasons are counted per step; record values live in the job’s record_skipped log lines.</p>}
      </section>

      {s.error_history.length > 0 && (
        <section className="section">
          <div className="section-head">
            <h3 style={{ fontSize: 14 }}>Error history</h3>
            <span className="meta">last 5 attempts</span>
          </div>
          <table className="table">
            <thead>
              <tr>
                <th scope="col">At</th>
                <th scope="col">Error</th>
              </tr>
            </thead>
            <tbody>
              {s.error_history.map((h, i) => (
                <tr key={i}>
                  <td className="num">{h.at ? new Date(h.at).toLocaleTimeString('en-GB') : '—'}</td>
                  <td>
                    <strong>{h.type}</strong>
                    <span className="sub mono">{h.message}</span>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </section>
      )}

      {Object.keys(s.step_retries).length > 0 && (
        <section className="section">
          <h3 style={{ fontSize: 14 }}>Step retries</h3>
          <dl className="kv">
            {Object.entries(s.step_retries).map(([k, v]) => (
              <div key={k} style={{ display: 'contents' }}>
                <dt className="mono">{k}</dt>
                <dd className="num">{v} retries inside the job</dd>
              </div>
            ))}
          </dl>
        </section>
      )}

      {Object.keys(s.started_pipelines).length > 0 && (
        <section className="section">
          <h3 style={{ fontSize: 14 }}>Pipelines this job started</h3>
          <dl className="kv">
            {Object.entries(s.started_pipelines).map(([k, v]) => (
              <div key={k} style={{ display: 'contents' }}>
                <dt>{k}</dt>
                <dd className="num">
                  {v.runs} run · {num(v.records)} records
                </dd>
              </div>
            ))}
          </dl>
        </section>
      )}

      <TraceSection job={job} pipelineName={pipelineName} />

      {pipelineName && (
        <section className="section">
          <div className="section-head">
            <h3 style={{ fontSize: 14 }}>Message on reflow.jobs</h3>
            <span className="meta">schema v2 · no records on the wire</span>
          </div>
          <pre className="code">{JSON.stringify(jobMessage(job, pipelineName, params ?? {}), null, 2)}</pre>
        </section>
      )}

      {(job.state === 'completed' || job.state === 'failed' || job.state === 'deduplicated' || job.state === 'running') && (
        <section className="section">
          <div className="section-head">
            <h3 style={{ fontSize: 14 }}>Worker log</h3>
            <span className="meta mono">{jobMetric(job)}</span>
          </div>
          <pre className="code code-log">{jobLog(job).join('\n')}</pre>
        </section>
      )}

      <section className="section">
        <h3 style={{ fontSize: 14 }}>Raw stats</h3>
        <details>
          <summary style={{ cursor: 'pointer', fontSize: 13, color: 'var(--ink-2)' }}>The job row’s stats JSON</summary>
          <pre className="code" style={{ marginTop: 8 }}>{JSON.stringify(s, null, 2)}</pre>
        </details>
      </section>
    </>
  )
}
