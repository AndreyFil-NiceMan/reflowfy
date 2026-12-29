// The side panel that queues a run in the DLQ: from nothing, from an execution, or from a run that
// was queued before.
import { useEffect, useRef, useState, type FormEvent } from 'react'
import { Link } from 'react-router-dom'
import { CalendarClock, CircleAlert } from 'lucide-react'
import { failure, queuedParams, scheduleDlq, useStore, useWatchExecution } from '../api/store'
import type { ArchivedDlqJob, Execution, Pipeline } from '../api/types'
import { useLeaving } from '../lib/addressParams'
import { dayClock, plural, shortId } from '../lib/format'
import { recordCount, useRunForm, type Prefill } from '../lib/runForm'
import { startedAt } from '../lib/timeline'
import { Drawer, useToast, useUnsaved } from './overlays'
import { ExtraParams, LimitFields, ParamFields, ReasonField, WhenField } from './RunFields'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Field, FieldDescription, FieldLabel } from '@/components/ui/field'
import { Button } from '@/components/ui/button'
import { SheetClose } from '@/components/ui/sheet'
import { SearchPick } from './controls'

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
  const executions = useStore((s) => s.executions)
  const toast = useToast()
  const [chosen, setChosen] = useState('')
  const [copyId, setCopyId] = useState('')
  const [chooseErr, setChooseErr] = useState(false)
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
  // A row of the list has no params: they come with the run's /stats.
  const copyRead = useWatchExecution(copyId)

  const name = from.kind === 'execution' ? from.execution.pipeline_name : from.kind === 'queued' ? from.job.pipeline_name : chosen
  const p = pipelines.find((x) => x.name === name)
  const source = from.kind === 'execution' ? from.execution : executions.find((e) => copyId !== '' && e.execution_id === copyId)
  const queued = useQueued(from.kind === 'queued' ? from.job : null)
  const waiting = queued.waiting || (source !== undefined && !source.stats_read && (copyId === '' || copyRead !== 'missing'))
  const prefill: Prefill | undefined = from.kind === 'queued' ? { ...from.job, params: queued.params! } : source && fromExecution(source, p)
  const form = useRunForm(p, prefill, true)
  const sent = useUnsaved(form.typed && !busy)

  if (name && !p) {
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
    setChooseErr(!p)
    if (!p) return document.getElementById('queue-pipeline')?.focus()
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

  const recent = executions.filter((e) => (name ? e.pipeline_name === name : pipelines.some((x) => x.name === e.pipeline_name))).slice(0, RECENT_RUNS)
  const problem = refused || (chooseErr && !p ? 'Choose a pipeline.' : form.touched && form.errors.length > 0 ? `Fix first: ${form.errors.map((e) => e.label).join(', ')}.` : '')

  return (
    <form className="queue-run" onSubmit={(ev) => void submit(ev)} noValidate>
      {from.kind === 'new' && (
        <div className="form-row">
          <Field>
            <FieldLabel htmlFor="queue-pipeline">Pipeline</FieldLabel>
            <SearchPick
              id="queue-pipeline"
              value={name}
              aria-invalid={chooseErr && !p}
              onChange={(v) => {
                if (v === name) return
                setChosen(v)
                setCopyId('')
                form.clearParams()
              }}
              options={[{ value: '', label: 'Choose a pipeline…' }, ...pipelines.map((x) => ({ value: x.name, label: `${x.folder}/${x.name}` }))]}
            />
          </Field>
          <Field>
            <FieldLabel htmlFor="queue-copy">
              Copy from an execution <span className="font-normal text-muted-foreground">optional</span>
            </FieldLabel>
            <SearchPick
              id="queue-copy"
              value={copyId}
              aria-describedby="queue-copy-hint"
              onChange={(v) => {
                if (v === copyId) return
                const run = executions.find((x) => x.execution_id === v)
                setCopyId(v)
                if (run) setChosen(run.pipeline_name)
                form.clear()
              }}
              options={[
                { value: '', label: 'Start from the defaults' },
                ...recent.map((e) => ({
                  value: e.execution_id,
                  label: `${name ? '' : `${e.pipeline_name} · `}${shortId(e.execution_id)} · ${dayClock(startedAt(e))} · ${e.state}`,
                })),
              ]}
            />
            <FieldDescription id="queue-copy-hint">
              Fills in its parameters and limits. You can change them below.
            </FieldDescription>
          </Field>
        </div>
      )}

      {p && (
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
      )}
      <LimitFields p={p} form={form} />
      <WhenField form={form} />
      <ReasonField form={form} />

      <div className="form-go">
        {problem && (
          <Alert variant="destructive" role="alert">
            <CircleAlert size={16} />
            <AlertDescription>{problem}</AlertDescription>
          </Alert>
        )}
        <div className="queue-run-foot">
          <SheetClose render={<Button type="button" variant="outline" />}>Cancel</SheetClose>
          <Button type="submit" disabled={busy || waiting}>
            <CalendarClock /> {busy ? 'Sending…' : 'Queue run'}
          </Button>
        </div>
      </div>
    </form>
  )
}
