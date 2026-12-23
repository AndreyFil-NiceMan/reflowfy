// The side panel that queues a run in the DLQ: from nothing, from an execution, or from a run that
// was queued before.
import { useState, type FormEvent } from 'react'
import { Link } from 'react-router-dom'
import { CalendarClock, CircleAlert } from 'lucide-react'
import { ActionError, scheduleDlq, useStore, useWatchExecution } from '../api/store'
import type { ArchivedDlqJob, Execution, Pipeline } from '../api/types'
import { dayClock, shortId } from '../lib/format'
import { useRunForm, type Prefill } from '../lib/runForm'
import { Drawer, useToast } from './overlays'
import { LimitFields, ParamFields, ReasonField, WhenField } from './RunFields'
import './queue-run.css'

export type QueueFrom = { kind: 'new' } | { kind: 'execution'; execution: Execution } | { kind: 'queued'; job: ArchivedDlqJob }

const RECENT_RUNS = 50

/** `from` null: closed. */
export function QueueRun({ from, onClose }: { from: QueueFrom | null; onClose: () => void }) {
  const title = from?.kind === 'execution' ? 'Send to the DLQ' : from?.kind === 'queued' ? 'Queue again' : 'Queue a run for later'
  const sub =
    from?.kind === 'execution' ? (
      <>
        {from.execution.pipeline_name} · filled in from execution <span className="mono">{shortId(from.execution.execution_id)}</span>
      </>
    ) : from?.kind === 'queued' ? (
      `${from.job.pipeline_name} · filled in from the run archived ${dayClock(from.job.archived_at)}`
    ) : undefined
  return (
    <Drawer open={from !== null} onClose={onClose} title={title} sub={sub}>
      {from && <QueueRunForm from={from} onClose={onClose} />}
    </Drawer>
  )
}

/** The limit a run went at, as the form says it. Once planned, null is "went without one": on a
 * pipeline that has a limit of its own that is 0, while empty would bring the pipeline's back. */
const ranAt = (e: Execution, limit: number | null, own: number | null | undefined) => (limit === null && own && e.plan_complete ? 0 : limit)

/** An execution to fill the form from. Its reason was for that run, so it is not copied. */
const fromExecution = (e: Execution, p: Pipeline | undefined): Prefill => ({
  params: e.runtime_params,
  rate_limit: ranAt(e, e.rate_limit, p?.rate_limit),
  record_rate_limit: ranAt(e, e.record_rate_limit, p?.record_rate_limit),
  reason: null,
})

function QueueRunForm({ from, onClose }: { from: QueueFrom; onClose: () => void }) {
  const pipelines = useStore((s) => s.pipelines)
  const executions = useStore((s) => s.executions)
  const toast = useToast()
  const [chosen, setChosen] = useState('')
  const [copyId, setCopyId] = useState('')
  const [chooseErr, setChooseErr] = useState(false)
  const [refused, setRefused] = useState('')
  const [busy, setBusy] = useState(false)
  // A row of the list has no params: they come with the run's /stats.
  const copyRead = useWatchExecution(copyId)

  const name = from.kind === 'execution' ? from.execution.pipeline_name : from.kind === 'queued' ? from.job.pipeline_name : chosen
  const p = pipelines.find((x) => x.name === name)
  const source = from.kind === 'execution' ? from.execution : executions.find((e) => copyId !== '' && e.execution_id === copyId)
  const waiting = source !== undefined && !source.stats_read && (copyId === '' || copyRead !== 'missing')
  const prefill: Prefill | undefined = from.kind === 'queued' ? { ...from.job, params: from.job.job_payload } : source && fromExecution(source, p)
  const form = useRunForm(p, prefill, true)

  if (name && !p) {
    return (
      <div className="callout callout-warn">
        <CircleAlert size={16} />
        <div>
          <strong>{name} is not registered any more.</strong> Nothing can start it, so it cannot be queued.
        </div>
      </div>
    )
  }

  const submit = async (ev: FormEvent) => {
    ev.preventDefault()
    if (waiting) return
    setRefused('')
    setChooseErr(!p)
    if (!p) return document.getElementById('queue-pipeline')?.focus()
    if (!form.check()) return
    setBusy(true)
    const at = new Date(form.when)
    try {
      await scheduleDlq(p.name, form.params, at.toISOString(), form.options)
      toast(
        'ok',
        <>
          {p.name} queued for {at.toLocaleString('en-GB')}. <Link to="/dlq">Open DLQ</Link>
        </>,
      )
      onClose()
    } catch (e) {
      setRefused(e instanceof ActionError ? e.message : 'The manager did not answer. Nothing was queued.')
      setBusy(false)
    }
  }

  const recent = executions.filter((e) => (name ? e.pipeline_name === name : pipelines.some((x) => x.name === e.pipeline_name))).slice(0, RECENT_RUNS)
  const problem = refused || (chooseErr && !p ? 'Choose a pipeline.' : form.touched && form.errors.length > 0 ? `Fix first: ${form.errors.map((e) => e.label).join(', ')}.` : '')

  return (
    <form className="queue-run" onSubmit={(ev) => void submit(ev)} noValidate>
      {from.kind === 'new' && (
        <div className="form-row">
          <div className="field">
            <label htmlFor="queue-pipeline">Pipeline</label>
            <select
              id="queue-pipeline"
              className="select"
              value={name}
              aria-invalid={chooseErr && !p}
              onChange={(e) => {
                setChosen(e.target.value)
                setCopyId('')
                form.clear()
              }}
            >
              <option value="">Choose a pipeline…</option>
              {pipelines.map((x) => (
                <option key={x.name} value={x.name}>
                  {x.folder}/{x.name}
                </option>
              ))}
            </select>
          </div>
          <div className="field">
            <label htmlFor="queue-copy">
              Copy from an execution <span className="req">optional</span>
            </label>
            <select
              id="queue-copy"
              className="select"
              value={copyId}
              aria-describedby="queue-copy-hint"
              onChange={(e) => {
                const run = executions.find((x) => x.execution_id === e.target.value)
                setCopyId(e.target.value)
                if (run) setChosen(run.pipeline_name)
                form.clear()
              }}
            >
              <option value="">Start from the defaults</option>
              {recent.map((e) => (
                <option key={e.execution_id} value={e.execution_id}>
                  {name ? '' : `${e.pipeline_name} · `}
                  {shortId(e.execution_id)} · {dayClock(e.created_at)} · {e.state}
                </option>
              ))}
            </select>
            <span id="queue-copy-hint" className="hint">
              Fills in its parameters and limits. You can change them below.
            </span>
          </div>
        </div>
      )}

      {p && (
        <fieldset>
          <legend className="visually-hidden">Parameters</legend>
          <h3 aria-hidden="true">Parameters</h3>
          {waiting && (
            <p className="dim" role="status">
              Reading that run’s parameters…
            </p>
          )}
          <ParamFields p={p} form={form} />
        </fieldset>
      )}
      <LimitFields p={p} form={form} />
      <WhenField form={form} />
      <ReasonField form={form} />

      {problem && (
        <div className="callout callout-fail" role="alert">
          <CircleAlert size={16} />
          <div>{problem}</div>
        </div>
      )}
      <div className="queue-run-foot">
        <button type="button" className="btn" onClick={onClose}>
          Cancel
        </button>
        <button type="submit" className="btn btn-primary" disabled={busy || waiting}>
          <CalendarClock size={14} /> {busy ? 'Sending…' : 'Queue run'}
        </button>
      </div>
    </form>
  )
}
