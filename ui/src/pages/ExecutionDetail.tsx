import { useState } from 'react'
import { Link, useParams } from 'react-router-dom'
import { ArrowRight, Ban, CalendarPlus, ChevronDown, ChevronLeft, ChevronRight, CircleAlert, OctagonX, Pause, Play, RotateCcw } from 'lucide-react'
import {
  cancelExecution,
  errorsFor,
  failure,
  forceFail,
  mockFindJob,
  pauseExecution,
  resumeExecution,
  retryFailed,
  useErrors,
  useJobs,
  useStore,
  useWatchExecution,
} from '../api/store'
import * as live from '../api/live'
import { useHistory } from '../api/useHistory'
import { JOB_STATES } from '../api/types'
import type { Execution, Job, JobState } from '../api/types'
import { ActionMenu } from '../components/controls'
import { Crumbs } from '../components/Crumbs'
import { Capacity, CopyText, Empty, Flap, JobFlow, NoJobsCallout, NoJobsTag, Skeleton, StateBadge, stateLabel, useLoaded } from '../components/bits'
import { Dialog, Drawer, useToast } from '../components/overlays'
import { QueueRun } from '../components/QueueRun'
import { JobDetail } from '../components/JobDetail'
import { JobLogs, KibanaLink, SyncedAgo } from '../components/levels'
import { ExecutionHistory } from './ExecutionHistory'
import { useAddressParams } from '../lib/addressParams'
import { stringify } from '../lib/exactJson'
import { ago, duration, fullTime, num, short, shortId } from '../lib/format'
import { limitText } from '../lib/limits'
import { type NoJobs, noJobs } from '../lib/noJobs'

type Tab = 'jobs' | 'errors' | 'lineage' | 'params' | 'hooks'
const JOB_PAGE = 20

const NO_JOBS: Record<NoJobs, { title: string; text: string }> = {
  planning: {
    title: 'No jobs planned yet',
    text: 'The manager is running the source to plan this execution. Jobs appear as each checkpoint of 500 is saved.',
  },
  none: { title: 'This run has no jobs', text: 'The source had nothing to process, so planning created none.' },
  unplanned: { title: 'Planning did not finish', text: 'The run ended before all its jobs were created, and none of them ran.' },
}

export function ExecutionDetail() {
  const { id = '' } = useParams()
  const execution = useStore((s) => s.executions.find((e) => e.execution_id === id))
  const allExecutions = useStore((s) => s.executions)
  const pipeline = useStore((s) => s.pipelines.find((p) => p.name === execution?.pipeline_name))
  const [params, change] = useAddressParams()
  const toast = useToast()
  const loaded = useLoaded(id, 300)
  const [dialog, setDialog] = useState<null | 'cancel' | 'fail' | 'retry'>(null)
  // The error type to retry (ErrorGroup.retry_type), or null for every failed job.
  const [retryType, setRetryType] = useState<string | null>(null)
  const [failMsg, setFailMsg] = useState('')
  const [queueing, setQueueing] = useState(false)

  const tab = (params.get('tab') ?? 'jobs') as Tab
  const jobFilter = (params.get('jobs') ?? 'all') as JobState | 'all'
  const jobPage = Number(params.get('jp') ?? '1')
  const openJobId = params.get('job')

  const set = (patch: Record<string, string | null>) =>
    change((p) => {
      for (const [k, v] of Object.entries(patch)) {
        if (v === null || v === '') p.delete(k)
        else p.set(k, v)
      }
    })

  const watch = useWatchExecution(id)
  const liveHistory = useStore((s) => s.source === 'live' && s.history !== null)
  const rec = (n: number) => (execution?.records_known ? num(n) : '—')
  const errors = useErrors(execution)
  const jobs = useJobs(execution, jobFilter, (jobPage - 1) * JOB_PAGE, JOB_PAGE)
  const onPage = jobs.jobs.find((j) => j.job_id === openJobId)
  // A job of another page or filter (a sample, a link): read on its own, again while it runs.
  const elsewhere = useHistory(
    `job ${id} ${openJobId}`,
    () => live.read.job(id, openJobId ?? ''),
    () => (execution && openJobId ? mockFindJob(execution, openJobId) : null),
    openJobId !== null && !jobs.loading && !onPage,
    (j) => (j && ['pending', 'dispatched', 'running'].includes(j.state) ? 3000 : null),
  )
  const openJob = onPage ?? elsewhere.data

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
  const empty = noJobs(e)
  const end = e.completed_at ? Date.parse(e.completed_at) : Date.now()
  // When it began: the first move to running (executions.started_at); the creation time for
  // a run still pending, or a row from before the column.
  const begun = e.started_at ?? e.created_at
  const parent = e.parent_execution_id ? allExecutions.find((x) => x.execution_id === e.parent_execution_id) : null

  const act = async (fn: () => Promise<string>) => {
    try {
      toast('ok', await fn())
    } catch (err) {
      toast('fail', failure(err))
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
          {empty === 'none' && <NoJobsTag />}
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
        {e.reason && (
          <p className="exec-reason">
            <strong>Reason:</strong> {e.reason}
          </p>
        )}
        <div className="exec-actions" data-guide="run-actions">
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
            <button className="btn" data-guide="retry" onClick={() => setDialog('retry')}>
              <RotateCcw size={14} /> Retry failed jobs
            </button>
          )}
          <KibanaLink filter={{ execution_id: e.execution_id }} from={e.created_at} to={e.completed_at} />
          <ActionMenu
            button={
              <button className="btn">
                More <ChevronDown size={14} aria-hidden="true" />
              </button>
            }
            actions={[
              { label: 'Send to DLQ…', icon: <CalendarPlus size={14} />, run: () => setQueueing(true) },
              ...(terminal
                ? []
                : [{ label: 'Force fail…', icon: <OctagonX size={14} />, run: () => setDialog('fail'), apart: true }]),
            ]}
          />
          {!terminal && (
            <div className="danger-zone">
              <button className="btn btn-danger" onClick={() => setDialog('cancel')}>
                <Ban size={14} /> Cancel execution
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
      {empty === 'none' && (
        <NoJobsCallout
          state={e.state}
          action={
            terminal &&
            pipeline && (
              <Link className="btn btn-sm" to={`/pipelines/${pipeline.name}/run?from=${e.execution_id}`}>
                Change parameters and run again
              </Link>
            )
          }
        />
      )}
      {e.state === 'paused' && !empty && (
        <div className="callout callout-warn">
          <Pause size={16} />
          <div>
            <strong>Paused.</strong> {num(e.jobs.pending)} jobs wait as pending. Resume starts a new dispatch loop; nothing is lost.
          </div>
        </div>
      )}

      <section className="panel" aria-labelledby="h-jobs-state" data-guide="job-states">
        <div className="panel-head">
          <h2 id="h-jobs-state">Jobs</h2>
          <span className="meta num">
            {empty === 'none' ? (
              'none created · plan complete'
            ) : (
              <>
                <Flap value={num(done)} /> of {num(e.total_jobs)} finished · {e.plan_complete ? 'plan complete' : terminal ? 'plan incomplete' : 'planning…'}
              </>
            )}
          </span>
          <div className="right" style={{ minWidth: 220 }}>
            {!terminal && <Capacity used={e.in_flight} max={e.max_in_flight} />}
          </div>
        </div>
        <div className="panel-body" style={{ display: 'grid', gap: 16 }}>
          <JobFlow e={e} large />
          <div style={{ display: 'flex', gap: 32, flexWrap: 'wrap', alignItems: 'center', fontSize: 13 }}>
            {empty !== 'none' && (
              <div>
                <div className="dim" style={{ fontSize: 12 }}>Checkpoints (planning batches of 500)</div>
                <div className="checkpoints" style={{ marginTop: 6 }} aria-label={`${e.checkpoints_done} of ${e.checkpoints_total} checkpoints done`}>
                  {Array.from({ length: Math.min(e.checkpoints_total, 40) }, (_, i) => (
                    <i key={i} className={i < e.checkpoints_done ? 'done' : i === e.checkpoints_done && !terminal ? 'now' : undefined} />
                  ))}
                  {e.checkpoints_total > 40 && <span className="dim">+{e.checkpoints_total - 40}</span>}
                </div>
              </div>
            )}
            <div>
              <div className="dim" style={{ fontSize: 12 }}>Job rate limit</div>
              <div style={{ fontWeight: 600, marginTop: 2 }}>{limitText(e.rate_limit, 'jobs')}</div>
            </div>
            <div>
              <div className="dim" style={{ fontSize: 12 }}>Record rate limit</div>
              <div style={{ fontWeight: 600, marginTop: 2 }}>{limitText(e.record_rate_limit, 'records')}</div>
              {e.record_rate && e.record_rate.jobs_waited > 0 && (
                <div className="dim" style={{ fontSize: 12 }}>
                  {num(e.record_rate.jobs_waited)} {e.record_rate.jobs_waited === 1 ? 'job' : 'jobs'} waited for it, {duration(e.record_rate.wait_seconds * 1000)} in all
                </div>
              )}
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
            <button key={k} role="tab" id={`tab-${k}`} data-guide={`tab-${k}`} aria-selected={tab === k} aria-controls={`panel-${k}`} className="tab" onClick={() => set({ tab: k })}>
              {label}
              {count !== null && <span className={`count num ${alert ? 'alert' : ''}`}>{short(count)}</span>}
              {count === null && alert && <span className="count alert">!</span>}
            </button>
          ))}
        </div>

        <div role="tabpanel" data-guide="run-panel" id={`panel-${tab}`} aria-labelledby={`tab-${tab}`} className="panel" style={{ borderTop: 0 }}>
          {!loaded || (tab === 'jobs' && jobs.loading) ? (
            <Skeleton rows={6} />
          ) : tab === 'jobs' ? (
            <JobsTab e={e} jobs={jobs.jobs} total={jobs.total} error={jobs.error} again={jobs.again} filter={jobFilter} page={jobPage} set={set} />
          ) : tab === 'errors' ? (
            <ErrorsTab e={e} errors={errors} onRetry={(type) => {
              setRetryType(type)
              setDialog('retry')
            }} set={set} />
          ) : tab === 'lineage' ? (
            <LineageTab e={e} parent={parent ?? null} />
          ) : tab === 'params' ? (
            <ParamsTab e={e} />
          ) : (
            <HooksTab e={e} hasHook={pipeline?.has_end_hook ?? null} />
          )}
        </div>
      </div>

      <Drawer
        open={openJobId !== null}
        onClose={() => set({ job: null })}
        title={openJobId ? <span>Job <span className="mono">{shortId(openJobId)}</span></span> : ''}
        copy={openJobId ?? undefined}
        sub={openJob ? `${e.pipeline_name} · batch ${openJob.batch_number}` : undefined}
        actions={
          openJob && (
            <JobLogs
              executionId={openJob.execution_id}
              jobId={openJob.job_id}
              from={openJob.created_at}
              to={['completed', 'failed', 'deduplicated', 'cancelled'].includes(openJob.state) ? openJob.updated_at : null}
            />
          )
        }
      >
        {openJob ? (
          <JobDetail key={openJob.job_id} runs={[openJob]} pipelineName={e.pipeline_name} />
        ) : elsewhere.loading || jobs.loading ? (
          <Skeleton rows={6} />
        ) : (
          <Empty title="The job could not be read">{elsewhere.error ?? `This execution has no job ${openJobId}.`}</Empty>
        )}
      </Drawer>

      <QueueRun from={queueing ? { kind: 'execution', execution: e } : null} onClose={() => setQueueing(false)} />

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
          setRetryType(null)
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
                void act(async () => `${num((await retryFailed(e.execution_id, retryType)).requeued)} jobs requeued. The execution is running again.`)
                setRetryType(null)
              }}
            >
              <RotateCcw size={14} /> Requeue {retryType === null ? 'all failed' : 'matching'} jobs
            </button>
          </>
        }
      >
        <p>
          Requeued jobs run from the start. A job that failed after a partial write sends those records again
          {pipeline && !pipeline.enable_duplicate_records ? ', unless content dedup drops them (it is on for this pipeline).' : '.'}
        </p>
        <div className="field">
          <label htmlFor="retry-filter">Which jobs</label>
          <select id="retry-filter" className="select" value={retryType === null ? 'any' : `type:${retryType}`} onChange={(ev) => setRetryType(ev.target.value === 'any' ? null : ev.target.value.slice('type:'.length))}>
            <option value="any">Any error ({num(e.jobs.failed)} jobs)</option>
            {errors.filter((g) => g.retry_type !== null).map((g) => (
              <option key={g.retry_type} value={`type:${g.retry_type}`}>
                {g.retry_type || 'Stored without an error type'} ({num(g.count)} jobs)
              </option>
            ))}
          </select>
          <span className="hint">Sent as POST /executions/{shortId(e.execution_id)}…/retry-failed{retryType === null ? '' : `?error_type=${retryType}`}</span>
        </div>
      </Dialog>
    </>
  )
}

function JobsTab({
  e,
  jobs,
  total,
  error,
  again,
  filter,
  page,
  set,
}: {
  e: Execution
  jobs: Job[]
  total: number
  error: string | null
  again: () => void
  filter: JobState | 'all'
  page: number
  set: (p: Record<string, string | null>) => void
}) {
  const pages = Math.max(1, Math.ceil(total / JOB_PAGE))
  const empty = noJobs(e)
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
        <Empty title={empty ? NO_JOBS[empty].title : `No ${filter} jobs`}>
          {empty ? NO_JOBS[empty].text : 'Pick another state above.'}
        </Empty>
      ) : error ? (
        <Empty title="The jobs could not be read">
          {error} <button className="btn btn-sm" onClick={again}>Try again</button>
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
                    {j.source?.slice}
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
  onRetry: (type: string | null) => void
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
                <button className="btn btn-sm" onClick={() => onRetry(g.retry_type)}>
                  <RotateCcw size={13} /> Retry these {num(g.count)}
                </button>
              )}
              {g.sample_job_id && (
                <button className="btn btn-sm btn-ghost" onClick={() => set({ job: g.sample_job_id })}>
                  Open a sample job <ArrowRight size={13} />
                </button>
              )}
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
        <pre className="code">{stringify(e.runtime_params, 2)}</pre>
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
          <dt>Job rate limit</dt>
          <dd>{limitText(e.rate_limit, 'jobs')}</dd>
          <dt>Record rate limit</dt>
          <dd>{limitText(e.record_rate_limit, 'records')}</dd>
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

/** `hasHook` null: the pipeline is no longer registered, so nothing says. The manager marks every
 * ended run's hooks as fired, whether or not there was one to call. */
function HooksTab({ e, hasHook }: { e: Execution; hasHook: boolean | null }) {
  const hooks = hasHook === false ? null : e.hooks
  const events: { at: string | null; text: string; tone?: 'fail' | 'warn' }[] = [
    { at: e.created_at, text: `Execution created (${e.triggered_by === 'api' ? 'POST /run' : e.triggered_by})` },
    { at: e.started_at, text: 'Planning started: source split into jobs' },
    ...(e.plan_complete ? [{ at: e.started_at, text: e.total_jobs === 0 ? 'Plan complete: no jobs' : `Plan complete: ${num(e.total_jobs)} jobs in ${e.checkpoints_total} checkpoints` }] : []),
    ...(e.state === 'paused' ? [{ at: null, text: 'Paused by operator', tone: 'warn' as const }] : []),
    ...(e.completed_at ? [{ at: e.completed_at, text: `Execution ${e.state}`, tone: e.state === 'failed' ? ('fail' as const) : undefined }] : []),
    ...(hooks?.fired_at ? [{ at: hooks.fired_at, text: `on_execution_${e.state === 'completed' ? 'complete' : e.state} fired` }] : []),
    ...(hooks?.finished_at
      ? [{ at: hooks.finished_at, text: hooks.error ? `Hook failed: ${hooks.error}` : 'Hook finished', tone: hooks.error ? ('fail' as const) : undefined }]
      : []),
  ].filter((x) => x.at !== undefined)
  return (
    <div className="panel-body grid-2-even" style={{ alignItems: 'start' }}>
      <div className="section">
        <h3 style={{ fontSize: 14 }}>Lifecycle hook</h3>
        {hooks ? (
          <dl className="kv">
            <dt>Fired</dt>
            <dd className="num">{fullTime(hooks.fired_at)}</dd>
            <dt>Finished</dt>
            <dd className="num">{fullTime(hooks.finished_at)}</dd>
            <dt>Result</dt>
            <dd>{hooks.error ? <span style={{ color: 'var(--fail)' }}>{hooks.error}</span> : 'Returned normally'}</dd>
          </dl>
        ) : (
          <p className="dim">
            {hasHook === false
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
