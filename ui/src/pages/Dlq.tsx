import { useState } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import { CalendarPlus, Inbox, Play, X } from 'lucide-react'
import { ActionError, cancelDlq, dispatchDlq, scheduleDlq, useStore } from '../api/store'
import type { DlqJob } from '../api/types'
import { Crumbs } from '../components/Crumbs'
import { Empty, ParamTags, StateBadge, useNow } from '../components/bits'
import { Dialog, useToast } from '../components/overlays'
import { ago, countdown, dayClock, shortId } from '../lib/format'

export function Dlq() {
  const dlq = useStore((s) => s.dlq)
  // The API keeps no note on a DLQ run yet (BACKEND_GAPS: the DLQ `reason`), so live asks for none.
  const notes = useStore((s) => s.source) !== 'live'
  const archive = useStore((s) => s.archive)
  const pipelines = useStore((s) => s.pipelines)
  const [params, setParams] = useSearchParams()
  const tab = params.get('tab') === 'archive' ? 'archive' : 'queue'
  const now = useNow(5000)
  const toast = useToast()
  const [confirm, setConfirm] = useState<DlqJob | null>(null)
  const [adding, setAdding] = useState(false)
  const [form, setForm] = useState({ pipeline: '', payload: '{\n  \n}', at: '', reason: '' })
  const [formErr, setFormErr] = useState('')

  const queue = [...dlq].sort((a, b) => Date.parse(a.scheduled_for) - Date.parse(b.scheduled_for))

  const submitNew = () => {
    let payload: unknown
    try {
      payload = JSON.parse(form.payload)
    } catch (e) {
      setFormErr(`Params are not valid JSON: ${(e as Error).message}`)
      return
    }
    if (!form.pipeline) return setFormErr('Choose a pipeline.')
    if (!form.at) return setFormErr('Choose when it should run.')
    if (typeof payload !== 'object' || payload === null || Array.isArray(payload)) return setFormErr('Params must be a JSON object.')
    scheduleDlq(form.pipeline, payload as Record<string, unknown>, new Date(form.at).toISOString(), form.reason || 'Scheduled from the console').then(
      () => {
        toast('ok', `${form.pipeline} queued for ${new Date(form.at).toLocaleString('en-GB')}.`)
        setAdding(false)
        setForm({ pipeline: '', payload: '{\n  \n}', at: '', reason: '' })
        setFormErr('')
      },
      (e: unknown) => setFormErr(e instanceof ActionError ? e.message : 'The manager did not answer.'),
    )
  }

  return (
    <>
      <Crumbs title="DLQ" items={[{ label: 'DLQ' }]} />
      <div className="page-head">
        <div>
          <h1>DLQ</h1>
          <p>
            Runs queued for later, each with its own parameters. Despite the name it is not a failure sink: nothing lands here by itself. Due runs
            start on the scheduler’s next poll; runs of one pipeline with identical params start as one execution.
          </p>
        </div>
        <div className="actions">
          <button className="btn btn-primary" data-guide="queue-run" onClick={() => setAdding(true)}>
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
                  <button className="btn" onClick={() => setAdding(true)}>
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
                      <th scope="col">Note</th>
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
                            <ParamTags params={j.job_payload} />
                          </td>
                          <td style={{ maxWidth: 280 }}>{j.reason}</td>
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
                    <th scope="col">Note</th>
                    <th scope="col">Execution</th>
                  </tr>
                </thead>
                <tbody>
                  {archive.map((a) => (
                    <tr key={a.job_id}>
                      <td className="time-cell num">{dayClock(a.archived_at)}</td>
                      <td>
                        <span className="primary-cell">{a.pipeline_name}</span>
                        <span className="sub">
                          <ParamTags params={a.job_payload} />
                        </span>
                      </td>
                      <td>
                        <StateBadge state={a.outcome === 'completed' ? 'completed' : a.outcome === 'failed' ? 'failed' : 'cancelled'} />
                      </td>
                      <td style={{ maxWidth: 360 }}>{a.reason}</td>
                      <td>
                        {a.execution_id ? (
                          <Link className="mono" to={`/executions/${a.execution_id}`}>
                            {shortId(a.execution_id)}
                          </Link>
                        ) : (
                          <span className="dim">None started</span>
                        )}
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
            <strong>{confirm.pipeline_name}</strong> with <span className="mono">{JSON.stringify(confirm.job_payload)}</span> will not start. If the
            scheduler starts it in the meantime, the manager answers 400 and the run goes ahead.
          </p>
        )}
      </Dialog>

      <Dialog
        open={adding}
        onClose={() => setAdding(false)}
        title="Queue a run for later"
        footer={
          <>
            <button className="btn" onClick={() => setAdding(false)}>
              Cancel
            </button>
            <button className="btn btn-primary" onClick={submitNew}>
              <Inbox size={14} /> Queue run
            </button>
          </>
        }
      >
        <div className="field">
          <label htmlFor="dlq-p">Pipeline</label>
          <select id="dlq-p" className="select" value={form.pipeline} onChange={(e) => setForm({ ...form, pipeline: e.target.value })}>
            <option value="">Choose a pipeline…</option>
            {pipelines.map((p) => (
              <option key={p.name} value={p.name}>
                {p.folder}/{p.name}
              </option>
            ))}
          </select>
        </div>
        <div className="field">
          <label htmlFor="dlq-at">Runs at</label>
          <input id="dlq-at" type="datetime-local" className="input" value={form.at} onChange={(e) => setForm({ ...form, at: e.target.value })} />
        </div>
        <div className="field">
          <label htmlFor="dlq-payload">
            Params <span className="req">JSON object, validated like /run</span>
          </label>
          <textarea id="dlq-payload" className="textarea" style={{ minHeight: 110 }} spellCheck={false} value={form.payload} onChange={(e) => setForm({ ...form, payload: e.target.value })} />
        </div>
        {notes && (
          <div className="field">
            <label htmlFor="dlq-reason">
              Note <span className="req">optional</span>
            </label>
            <input id="dlq-reason" className="input" value={form.reason} onChange={(e) => setForm({ ...form, reason: e.target.value })} placeholder="Why it runs later" />
          </div>
        )}
        {formErr && (
          <p className="err" role="alert" style={{ color: 'var(--fail)', fontWeight: 600, fontSize: 13 }}>
            {formErr}
          </p>
        )}
      </Dialog>
    </>
  )
}
