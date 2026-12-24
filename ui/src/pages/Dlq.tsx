import { useState } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import { CalendarPlus, Play, RotateCcw, X } from 'lucide-react'
import { ActionError, cancelDlq, dispatchDlq, useStore } from '../api/store'
import type { ArchivedDlqJob, DlqJob } from '../api/types'
import { Crumbs } from '../components/Crumbs'
import { Empty, ParamTags, StateBadge, useNow } from '../components/bits'
import { Dialog, useToast } from '../components/overlays'
import { QueueRun, type QueueFrom } from '../components/QueueRun'
import { stringify } from '../lib/exactJson'
import { ago, countdown, dayClock, num, shortId } from '../lib/format'
import { queuedLimits } from '../lib/limits'

/** The params as tags; a push run's records as their number, not one by one. */
function Params({ of }: { of: Record<string, unknown> }) {
  const { records, ...rest } = of
  return <ParamTags params={Array.isArray(records) ? { ...rest, records: `${num(records.length)} pushed` } : of} />
}

function Limits({ of }: { of: DlqJob | ArchivedDlqJob }) {
  const limits = queuedLimits(of)
  if (limits.length === 0) return <span className="dim">Pipeline’s own</span>
  return limits.map((l) => (
    <span key={l} className="num" style={{ display: 'block', whiteSpace: 'nowrap' }}>
      {l}
    </span>
  ))
}

function Reason({ of }: { of: DlqJob | ArchivedDlqJob }) {
  return (
    <>
      {of.reason ?? <span className="dim">None given</span>}
      {of.error && !of.execution_id && <span className="sub">Did not start: {of.error}</span>}
    </>
  )
}

export function Dlq() {
  const dlq = useStore((s) => s.dlq)
  const archive = useStore((s) => s.archive)
  const [params, setParams] = useSearchParams()
  const tab = params.get('tab') === 'archive' ? 'archive' : 'queue'
  const now = useNow(5000)
  const toast = useToast()
  const [confirm, setConfirm] = useState<DlqJob | null>(null)
  const [queueing, setQueueing] = useState<QueueFrom | null>(null)

  const queue = [...dlq].sort((a, b) => Date.parse(a.scheduled_for) - Date.parse(b.scheduled_for))

  return (
    <>
      <Crumbs title="DLQ" items={[{ label: 'DLQ' }]} />
      <div className="page-head">
        <div>
          <h1>DLQ</h1>
          <p>
            Runs queued for later, each with its own parameters, rate limits and reason. Despite the name it is not a failure sink: nothing lands here by itself. Due runs
            start on the scheduler’s next poll; runs of one pipeline with the same parameters and limits start as one execution.
          </p>
        </div>
        <div className="actions">
          <button className="btn btn-primary" data-guide="queue-run" onClick={() => setQueueing({ kind: 'new' })}>
            <CalendarPlus size={14} /> Queue a run
          </button>
        </div>
      </div>

      <div>
        <div className="tabs" role="tablist" aria-label="DLQ">
          <button role="tab" className="tab" aria-selected={tab === 'queue'} onClick={() => setParams({}, { replace: true })}>
            Queued <span className="count num">{dlq.length}</span>
          </button>
          <button role="tab" className="tab" aria-selected={tab === 'archive'} onClick={() => setParams({ tab: 'archive' }, { replace: true })}>
            Archive <span className="count num">{archive.length}</span>
          </button>
        </div>
        <div className="panel" role="tabpanel" style={{ borderTop: 0 }}>
          {tab === 'queue' ? (
            queue.length === 0 ? (
              <Empty
                title="Nothing queued"
                action={
                  <button className="btn" onClick={() => setQueueing({ kind: 'new' })}>
                    <CalendarPlus size={14} /> Queue a run
                  </button>
                }
              >
                Queue a run of any pipeline with its parameters and a start time, for example to re-run a tenant once an upstream fix is out.
              </Empty>
            ) : (
              <div className="table-wrap">
                <table className="table">
                  <thead>
                    <tr>
                      <th scope="col">Runs at</th>
                      <th scope="col">Pipeline</th>
                      <th scope="col">Params</th>
                      <th scope="col">Limits</th>
                      <th scope="col">Reason</th>
                      <th scope="col" className="r">
                        <span className="visually-hidden">Actions</span>
                      </th>
                    </tr>
                  </thead>
                  <tbody>
                    {queue.map((j) => {
                      const due = Date.parse(j.scheduled_for) <= now
                      return (
                        <tr key={j.job_id}>
                          <td>
                            <span className="time-cell num">{dayClock(j.scheduled_for)}</span>
                            <span className="sub" style={due ? { color: 'var(--warn)', fontWeight: 600 } : undefined}>
                              {due ? 'Due: starts on the next poll' : `in ${countdown(j.scheduled_for, now)}`}
                            </span>
                          </td>
                          <td>
                            <Link className="primary-cell" to={`/pipelines/${j.pipeline_name}`}>
                              {j.pipeline_name}
                            </Link>
                            <span className="sub">queued {ago(j.created_at)}</span>
                          </td>
                          <td>
                            <Params of={j.job_payload} />
                          </td>
                          <td>
                            <Limits of={j} />
                          </td>
                          <td className="reason-cell">
                            <Reason of={j} />
                          </td>
                          <td className="r">
                            <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
                              <button
                                className="btn btn-sm"
                                onClick={() => {
                                  dispatchDlq(j.job_id).then(
                                    (id) => toast('ok', <>Started {j.pipeline_name} now. <Link to={`/executions/${id}`}>Open execution</Link></>),
                                    (e: unknown) => toast('fail', e instanceof ActionError ? e.message : 'Could not start it.'),
                                  )
                                }}
                              >
                                <Play size={12} /> Run now
                              </button>
                              <span className="danger-sep">
                                <button className="btn btn-sm btn-ghost" onClick={() => setConfirm(j)}>
                                  <X size={12} /> Cancel…
                                </button>
                              </span>
                            </div>
                          </td>
                        </tr>
                      )
                    })}
                  </tbody>
                </table>
              </div>
            )
          ) : archive.length === 0 ? (
            <Empty title="The archive is empty">Started and cancelled DLQ runs move here.</Empty>
          ) : (
            <div className="table-wrap">
              <table className="table">
                <thead>
                  <tr>
                    <th scope="col">Archived</th>
                    <th scope="col">Pipeline</th>
                    <th scope="col">Outcome</th>
                    <th scope="col">Limits</th>
                    <th scope="col">Reason</th>
                    <th scope="col">Execution</th>
                    <th scope="col" className="r">
                      <span className="visually-hidden">Actions</span>
                    </th>
                  </tr>
                </thead>
                <tbody>
                  {archive.map((a) => (
                    <tr key={a.job_id}>
                      <td className="time-cell num">{dayClock(a.archived_at)}</td>
                      <td>
                        <span className="primary-cell">{a.pipeline_name}</span>
                        <span className="sub">
                          <Params of={a.job_payload} />
                        </span>
                      </td>
                      <td>
                        <StateBadge state={a.outcome === 'completed' ? 'completed' : a.outcome === 'failed' ? 'failed' : 'cancelled'} />
                      </td>
                      <td>
                        <Limits of={a} />
                      </td>
                      <td className="reason-cell">
                        <Reason of={a} />
                      </td>
                      <td>
                        {a.execution_id ? (
                          <Link className="mono" to={`/executions/${a.execution_id}`}>
                            {shortId(a.execution_id)}
                          </Link>
                        ) : (
                          <span className="dim">None started</span>
                        )}
                      </td>
                      <td className="r">
                        <button className="btn btn-sm" onClick={() => setQueueing({ kind: 'queued', job: a })}>
                          <RotateCcw size={12} /> Queue again…
                        </button>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </div>
      </div>

      <Dialog
        open={confirm !== null}
        onClose={() => setConfirm(null)}
        title="Cancel this queued run?"
        footer={
          <>
            <button className="btn" onClick={() => setConfirm(null)}>
              Keep it
            </button>
            <button
              className="btn btn-danger-solid"
              onClick={() => {
                if (!confirm) return
                const job = confirm
                cancelDlq(job.job_id).then(
                  () => toast('ok', `Queued ${job.pipeline_name} run cancelled and archived.`),
                  (e: unknown) => toast('fail', e instanceof ActionError ? e.message : 'Could not cancel it.'),
                )
                setConfirm(null)
              }}
            >
              Cancel run
            </button>
          </>
        }
      >
        {confirm && (
          <p>
            <strong>{confirm.pipeline_name}</strong> with <span className="mono">{stringify(confirm.job_payload)}</span> will not start. If the
            scheduler starts it in the meantime, the manager answers 400 and the run goes ahead.
          </p>
        )}
      </Dialog>

      <QueueRun from={queueing} onClose={() => setQueueing(null)} />
    </>
  )
}
