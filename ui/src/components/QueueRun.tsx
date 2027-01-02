// The side panel that queues a run in the DLQ again: from an execution, or from a run that was queued
// before. A new one is queued where it is started: RunDrawer, with Later.
import { useEffect, useRef, useState, type FormEvent } from 'react'
import { Link } from 'react-router-dom'
import { CalendarClock, CircleAlert } from 'lucide-react'
import { failure, queuedParams, scheduleDlq, useStore } from '../api/store'
import type { ArchivedDlqJob, Execution, Pipeline } from '../api/types'
import { useLeaving } from '../lib/addressParams'
import { dayClock, plural, shortId } from '../lib/format'
import { recordCount, useRunForm, type Prefill } from '../lib/runForm'
import { Drawer, useToast, useUnsaved } from './overlays'
import { ExtraParams, LimitFields, ParamFields, ReasonField, WhenField } from './RunFields'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Button } from '@/components/ui/button'
import { SheetClose } from '@/components/ui/sheet'
import { Refusal } from './controls'

export type QueueFrom = { kind: 'execution'; execution: Execution } | { kind: 'queued'; job: ArchivedDlqJob }

/** `from` null: closed. */
export function QueueRun({ from, onClose }: { from: QueueFrom | null; onClose: () => void }) {
  const title = from?.kind === 'execution' ? 'Send to the DLQ' : 'Queue again'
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
 * pipeline that has a limit of its own, or works one out, that is 0, while empty would bring the pipeline's back. */
const ranAt = (e: Execution, limit: number | null, own: number | null | undefined, computed = false) => (limit === null && (own || computed) && e.plan_complete ? 0 : limit)

/** An execution to fill the form from. Its reason was for that run, so it is not copied. */
const fromExecution = (e: Execution, p: Pipeline | undefined): Prefill => ({
  params: e.runtime_params,
  rate_limit: ranAt(e, e.rate_limit, p?.rate_limit, p?.computes_rate_limit),
  record_rate_limit: ranAt(e, e.record_rate_limit, p?.record_rate_limit, p?.computes_record_rate_limit),
  reason: null,
})

/** What the archived run was queued with. The lists say only how many records were pushed, so those
 * are read when the form opens. Until then there are no parameters to show or change: what is typed
 * over a part of them would be sent as the whole. Without them it is not to be sent: `waiting` stays. */
function useQueued(job: ArchivedDlqJob | null): { params: Record<string, unknown> | undefined; waiting: boolean; error: string } {
  const records = job?.job_payload.records
  const count = Array.isArray(records) ? undefined : recordCount(records)
  const unread = count === undefined ? null : job
  const [whole, setWhole] = useState<Record<string, unknown> | null>(null)
  const [error, setError] = useState('')
  useEffect(() => {
    if (!unread) return
    let alive = true
    queuedParams(unread).then(
      (params) => alive && setWhole(params),
      (e: unknown) => alive && setError(failure(e)),
    )
    return () => {
      alive = false
    }
  }, [unread])
  if (!unread) return { params: job?.job_payload, waiting: false, error: '' }
  return {
    params: whole ?? {},
    waiting: !whole,
    error: error && `The ${plural(count!, 'record')} of that run could not be read: ${error.replace(/\.$/, '')}. Close this and try again.`,
  }
}

function QueueRunForm({ from, onClose }: { from: QueueFrom; onClose: () => void }) {
  const pipelines = useStore((s) => s.pipelines)
  const toast = useToast()
  const [refused, setRefused] = useState('')
  const [busy, setBusy] = useState(false)
  const leaving = useLeaving()
  // Whether the panel is still open when the answer comes: another may be by then.
  const open = useRef(true)
  useEffect(() => {
    open.current = true
    return () => {
      open.current = false
    }
  }, [])

  const name = from.kind === 'execution' ? from.execution.pipeline_name : from.job.pipeline_name
  const p = pipelines.find((x) => x.name === name)
  const queued = useQueued(from.kind === 'queued' ? from.job : null)
  const waiting = queued.waiting || (from.kind === 'execution' && !from.execution.stats_read)
  const prefill: Prefill = from.kind === 'queued' ? { ...from.job, params: queued.params! } : fromExecution(from.execution, p)
  const form = useRunForm(p, prefill, true)
  const sent = useUnsaved(form.typed && !busy)

  if (!p) {
    return (
      <Alert variant="warning">
        <CircleAlert size={16} />
        <AlertDescription>
          <strong>{name} is not registered any more.</strong> Nothing can start it, so it cannot be queued.
        </AlertDescription>
      </Alert>
    )
  }

  const submit = async (ev: FormEvent) => {
    ev.preventDefault()
    if (waiting) return
    setRefused('')
    if (!form.check()) return
    setBusy(true)
    const at = new Date(form.when)
    try {
      const warnings = await scheduleDlq(p.name, form.params, at.toISOString(), form.options)
      sent()
      toast(
        warnings.length > 0 ? 'fail' : 'ok',
        <>
          {p.name} queued for {at.toLocaleString('en-GB')}. {warnings.join(' ')} <Link to="/dlq">Open DLQ</Link>
        </>,
      )
      if (open.current) onClose()
    } catch (e) {
      if (!open.current || leaving()) toast('fail', `${p.name} was not queued: ${failure(e)}`)
      setRefused(failure(e))
      setBusy(false)
    }
  }

  const problem = refused || (form.touched && form.errors.length > 0 ? `Fix first: ${form.errors.map((e) => e.label).join(', ')}.` : '')

  return (
    <form className="queue-run" onSubmit={(ev) => void submit(ev)} noValidate>
      <fieldset>
        <legend className="sr-only">Parameters</legend>
        <h3 aria-hidden="true">Parameters</h3>
        {waiting && !queued.error && (
          <p className="dim" role="status">
            Reading that run’s parameters…
          </p>
        )}
        {queued.error && (
          <Alert variant="warning">
            <CircleAlert size={16} />
            <AlertDescription>{queued.error}</AlertDescription>
          </Alert>
        )}
        {!queued.waiting && (
          <>
            <ParamFields p={p} form={form} />
            <ExtraParams p={p} form={form} />
          </>
        )}
      </fieldset>
      <LimitFields p={p} form={form} />
      <WhenField form={form} />
      <ReasonField form={form} />

      {/* A field that is wrong has the focus and says so itself: only a refusal is brought into sight. */}
      {problem && (
        <Refusal key={refused} inSight={Boolean(refused)}>
          {problem}
        </Refusal>
      )}
      <div className="form-go queue-run-foot">
        <SheetClose render={<Button type="button" variant="outline" />}>Cancel</SheetClose>
        <Button type="submit" disabled={busy || waiting}>
          <CalendarClock /> {busy ? 'Sending…' : 'Queue run'}
        </Button>
      </div>
    </form>
  )
}
