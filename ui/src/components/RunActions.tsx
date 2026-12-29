// What a person can do to a run: the buttons at the top of its panel, and what each asks first.
import { useEffect, useRef, useState, type MouseEvent } from 'react'
import { Ban, CalendarPlus, ChevronDown, ExternalLink, History, OctagonX, Pause, Play, RotateCcw } from 'lucide-react'
import { kibanaLogsUrl } from '../lib/kibana'
import { ActionError, cancelExecution, failure, forceFail, historyBehind, listsRead, pauseExecution, resumeExecution, retryFailed, retryFailedRecords, useStore } from '../api/store'
import type { ErrorGroup, Execution } from '../api/types'
import { num, plural } from '../lib/format'
import { isOver } from '../lib/states'
import { ActionMenu, Pick, type Action } from './controls'
import { useKibanaUrl } from './levels'
import { Dialog, keepInPanel, useToast } from './overlays'
import { QueueRun } from './QueueRun'
import { RunDrawer } from './RunDrawer'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Button } from '@/components/ui/button'
import { Field, FieldDescription, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'

/** `type`: the error type to retry (ErrorGroup.retry_type), or null for every failed job.
 * `behind`: the manager refused it, for the history does not hold those failures yet. */
export type Ask = { kind: 'cancel' | 'fail' | 'queue' | 'rerun' } | { kind: 'retry'; type: string | null; behind?: boolean }

export interface RunAct {
  /** The run has an action under way. */
  busy: boolean
  /** Does what the click (null: a choice in a menu) asked for and says what came of it (null: nothing to say). */
  send: (click: MouseEvent | null, fn: () => Promise<string | null>) => Promise<void>
}

/** The actions of the run on the screen, one at a time for each run. */
export function useRunAct(id: string | null): RunAct {
  const toast = useToast()
  const [sending] = useState(() => new Set<string>())
  const [, render] = useState(0)
  const send: RunAct['send'] = async (click, fn) => {
    // The second click of a double click was meant for the button the first one hit, which may
    // have made room for another (Pause for Resume).
    if (id === null || (click?.detail ?? 0) > 1 || sending.has(id)) return
    sending.add(id)
    render((n) => n + 1)
    try {
      const done = await fn()
      if (done !== null) toast('ok', done)
      // Until then the buttons are those of the state it was in.
      await listsRead()
    } catch (err) {
      toast('fail', failure(err))
    } finally {
      sending.delete(id)
      render((n) => n + 1)
      keepInPanel()
    }
  }
  return { busy: id !== null && sending.has(id), send }
}

export function RunActions({ e, act, ask }: { e: Execution; act: RunAct; ask: (what: Ask) => void }) {
  const registered = useStore((s) => s.pipelines.some((p) => p.name === e.pipeline_name))
  const kibana = useKibanaUrl()
  const over = isOver(e.state)
  const canRetry = e.jobs.failed > 0 && e.state !== 'paused'
  const recordsWait = e.records_failed > 0 && e.state !== 'paused' && e.plan_complete
  const retryRecords = (click: MouseEvent | null) =>
    void act.send(click, async () => {
      const { requeued, left } = await retryFailedRecords(e.execution_id)
      return `Running ${plural(requeued, 'record')} again.${left > 0 ? ` ${num(left)} more wait: retry again for those.` : ''}`
    })
  const more: (Action | false)[] = [
    !over && canRetry && { label: 'Retry failed jobs…', icon: <RotateCcw />, run: () => ask({ kind: 'retry', type: null }) },
    recordsWait && (!over || canRetry) && { label: 'Retry failed records', icon: <RotateCcw />, run: () => retryRecords(null) },
    over && (canRetry || recordsWait) && registered && { label: 'Run again…', icon: <Play />, run: () => ask({ kind: 'rerun' }) },
    { label: 'Send to DLQ…', icon: <CalendarPlus />, run: () => ask({ kind: 'queue' }) },
    kibana !== null && {
      label: 'View logs in Kibana',
      icon: <ExternalLink />,
      run: () => window.open(kibanaLogsUrl(kibana, { execution_id: e.execution_id }, e.created_at, e.completed_at), '_blank', 'noreferrer'),
    },
    !over && { label: 'Force fail…', icon: <OctagonX />, run: () => ask({ kind: 'fail' }), apart: true },
  ]
  return (
    <div className="flex shrink-0 items-center gap-2" data-guide="run-actions">
      {(e.state === 'running' || e.state === 'pending') && (
        <Button variant="outline" size="sm" disabled={act.busy} onClick={(ev) => void act.send(ev, async () => (await pauseExecution(e.execution_id), 'Paused. Jobs already in flight will finish; nothing new is sent.'))}>
          <Pause /> Pause
        </Button>
      )}
      {e.state === 'paused' && (
        <Button size="sm" disabled={act.busy} onClick={(ev) => void act.send(ev, async () => (await resumeExecution(e.execution_id), 'Resumed. A new dispatch loop picked the execution up.'))}>
          <Play /> Resume
        </Button>
      )}
      {!over && (
        <Button variant="outline" size="sm" disabled={act.busy} onClick={() => ask({ kind: 'cancel' })}>
          <Ban /> Cancel
        </Button>
      )}
      {over && canRetry && (
        <Button size="sm" data-guide="retry" disabled={act.busy} onClick={() => ask({ kind: 'retry', type: null })}>
          <RotateCcw /> Retry failed jobs
        </Button>
      )}
      {over && !canRetry && recordsWait && (
        <Button size="sm" disabled={act.busy} onClick={retryRecords}>
          <RotateCcw /> Retry failed records
        </Button>
      )}
      {over && !canRetry && !recordsWait && registered && (
        <Button size="sm" onClick={() => ask({ kind: 'rerun' })}>
          <Play /> Run again
        </Button>
      )}
      <ActionMenu
        button={
          <Button variant="outline" size="sm">
            More <ChevronDown aria-hidden="true" />
          </Button>
        }
        actions={more.filter((a) => a !== false)}
      />
    </div>
  )
}

const cancelled = (jobs: number) => `Cancelled. ${plural(jobs, 'job')} that had not started ${jobs === 1 ? 'was' : 'were'} cancelled.`

/** Rendered inside the run's panel, so each opens on top of it. */
export function RunDialogs({ e, errors, act, asked, ask }: { e: Execution; errors: ErrorGroup[]; act: RunAct; asked: Ask | null; ask: (what: Ask | null) => void }) {
  const pipeline = useStore((s) => s.pipelines.find((p) => p.name === e.pipeline_name))
  const [failMsg, setFailMsg] = useState('')
  const type = asked?.kind === 'retry' ? asked.type : null
  const behind = asked?.kind === 'retry' && asked.behind === true
  const close = () => ask(null)
  // The question open when an answer comes: the reader may have closed the one it was sent from,
  // and opened another, which must stay.
  const open = useRef<Ask | null>(null)
  useEffect(() => {
    open.current = asked
    return () => {
      open.current = null
    }
  }, [asked])
  const retry = (click: MouseEvent, force: boolean) =>
    void act.send(click, async () => {
      const still = () => open.current === asked
      try {
        const { requeued } = await retryFailed(e.execution_id, type, force)
        if (still()) close()
        return `${plural(requeued, 'job')} requeued. The execution is running again.`
      } catch (err) {
        if (historyBehind(err) && still()) {
          ask({ kind: 'retry', type, behind: true })
          return null
        }
        if (still()) close()
        // The question that offers to go on without the history is closed by now.
        if (historyBehind(err)) throw new ActionError('Not requeued: the history does not have all of these failures yet. Retry them again in a moment.', 409)
        throw err
      }
    })
  return (
    <>
      <RunDrawer name={asked?.kind === 'rerun' ? e.pipeline_name : undefined} from={e.execution_id} onClose={close} />
      <QueueRun from={asked?.kind === 'queue' ? { kind: 'execution', execution: e } : null} onClose={close} />

      <Dialog
        open={asked?.kind === 'cancel'}
        onClose={close}
        title="Cancel this execution?"
        footer={
          <>
            <Button variant="outline" onClick={close}>
              Keep running
            </Button>
            <Button
              variant="outline"
              disabled={act.busy}
              onClick={(ev) => {
                close()
                void act.send(ev, async () => cancelled((await cancelExecution(e.execution_id)).jobs_cancelled))
              }}
            >
              Cancel execution
            </Button>
          </>
        }
      >
        <p>
          Jobs no worker has started{e.stats_read && ` (${num(e.jobs.pending + e.jobs.dispatched)})`} are marked cancelled and dispatch stops within a
          second. Jobs already running{e.stats_read && ` (${num(e.jobs.running)})`} cannot be interrupted and will finish, so a few more records may
          still arrive.
        </p>
        <p>
          A cancelled execution cannot be resumed, and its cancelled jobs will not run. Jobs that failed can still be retried. For the rest,
          start a new run.
        </p>
      </Dialog>

      <Dialog
        open={asked?.kind === 'fail'}
        onClose={close}
        title="Force-fail this execution?"
        footer={
          <>
            <Button variant="outline" onClick={close}>
              Back
            </Button>
            <Button
              variant="outline"
              disabled={act.busy}
              onClick={(ev) => {
                close()
                void act.send(ev, async () => (await forceFail(e.execution_id, failMsg), pipeline?.end_hooks.includes('on_execution_failed') ? 'Marked failed. Its on_execution_failed hook will run once.' : 'Marked failed.'))
              }}
            >
              Mark failed
            </Button>
          </>
        }
      >
        <p>For a run that is stuck. The execution moves to failed with your message; jobs already running still finish.</p>
        <Field>
          <FieldLabel htmlFor="fail-msg">Error message</FieldLabel>
          <Input id="fail-msg" placeholder="e.g. Stuck after the Kafka outage, re-run tomorrow" value={failMsg} onChange={(ev) => setFailMsg(ev.target.value)} />
          <FieldDescription>Stored as error_message and shown to everyone who opens this run.</FieldDescription>
        </Field>
      </Dialog>

      <Dialog
        open={asked?.kind === 'retry'}
        onClose={close}
        title="Retry failed jobs"
        footer={
          <>
            <Button variant="outline" onClick={close}>
              Back
            </Button>
            {behind && (
              <Button variant="outline" disabled={act.busy} onClick={(ev) => retry(ev, true)}>
                Requeue without history
              </Button>
            )}
            <Button disabled={act.busy} onClick={(ev) => retry(ev, false)}>
              <RotateCcw /> {act.busy ? 'Requeuing…' : behind ? 'Try again' : `Requeue ${type === null ? 'all failed' : 'matching'} jobs`}
            </Button>
          </>
        }
      >
        {behind && (
          <Alert variant="warning">
            <History aria-hidden="true" />
            <AlertDescription>
              <strong>Not requeued: the history does not have all of these failures yet.</strong> It usually has them within a few
              seconds, so try again. Requeued without history, the failures it does not have yet are left out of it for good.
            </AlertDescription>
          </Alert>
        )}
        <p>
          Requeued jobs run from the start. A job that failed after a partial write sends those records again
          {pipeline && !pipeline.enable_duplicate_records ? ', unless content dedup drops them (it is on for this pipeline).' : '.'}
        </p>
        <Field>
          <FieldLabel htmlFor="retry-filter">Which jobs</FieldLabel>
          <Pick
            id="retry-filter"
            value={type === null ? 'any' : `type:${type}`}
            onChange={(v) => ask({ kind: 'retry', type: v === 'any' ? null : v.slice('type:'.length) })}
            options={[
              { value: 'any', label: `Any error (${plural(e.jobs.failed, 'job')})` },
              ...errors
                .filter((g) => g.retry_type !== null)
                .map((g) => ({ value: `type:${g.retry_type}`, label: `${g.retry_type || 'Stored without an error type'} (${plural(g.count, 'job')})` })),
            ]}
          />
          <FieldDescription className="wrap-anywhere">Sent as POST /executions/{e.execution_id}/retry-failed{type === null ? '' : `?error_type=${type}`}</FieldDescription>
        </Field>
      </Dialog>
    </>
  )
}
