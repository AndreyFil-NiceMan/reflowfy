// What a person can do to a run: the buttons at the top of its panel, and what each asks first.
import { useState } from 'react'
import { Ban, CalendarPlus, ChevronDown, ExternalLink, OctagonX, Pause, Play, RotateCcw } from 'lucide-react'
import { kibanaLogsUrl } from '../api/analytics'
import { cancelExecution, failure, forceFail, pauseExecution, resumeExecution, retryFailed, useStore, type errorsFor } from '../api/store'
import type { Execution } from '../api/types'
import { num, plural } from '../lib/format'
import { ActionMenu, Pick, type Action } from './controls'
import { useKibanaUrl } from './levels'
import { Dialog, useToast } from './overlays'
import { QueueRun } from './QueueRun'
import { RunDrawer } from './RunDrawer'
import { Button } from '@/components/ui/button'
import { Field, FieldDescription, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'

/** `type`: the error type to retry (ErrorGroup.retry_type), or null for every failed job. */
export type Ask = { kind: 'cancel' | 'fail' | 'queue' | 'rerun' } | { kind: 'retry'; type: string | null }

export const isOver = (e: Execution) => ['completed', 'failed', 'cancelled'].includes(e.state)

function useAct() {
  const toast = useToast()
  return async (fn: () => Promise<string>) => {
    try {
      toast('ok', await fn())
    } catch (err) {
      toast('fail', failure(err))
    }
  }
}

export function RunActions({ e, ask }: { e: Execution; ask: (what: Ask) => void }) {
  const act = useAct()
  const registered = useStore((s) => s.pipelines.some((p) => p.name === e.pipeline_name))
  const kibana = useKibanaUrl()
  const over = isOver(e)
  const canRetry = e.jobs.failed > 0 && e.state !== 'paused'
  const more: (Action | false)[] = [
    !over && canRetry && { label: 'Retry failed jobs…', icon: <RotateCcw />, run: () => ask({ kind: 'retry', type: null }) },
    over && canRetry && registered && { label: 'Run again…', icon: <Play />, run: () => ask({ kind: 'rerun' }) },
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
        <Button variant="outline" size="sm" onClick={() => void act(async () => (await pauseExecution(e.execution_id), 'Paused. Jobs already in flight will finish; nothing new is sent.'))}>
          <Pause /> Pause
        </Button>
      )}
      {e.state === 'paused' && (
        <Button size="sm" onClick={() => void act(async () => (await resumeExecution(e.execution_id), 'Resumed. A new dispatch loop picked the execution up.'))}>
          <Play /> Resume
        </Button>
      )}
      {!over && (
        <Button variant="outline" size="sm" onClick={() => ask({ kind: 'cancel' })}>
          <Ban /> Cancel
        </Button>
      )}
      {over && canRetry && (
        <Button size="sm" data-guide="retry" onClick={() => ask({ kind: 'retry', type: null })}>
          <RotateCcw /> Retry failed jobs
        </Button>
      )}
      {over && !canRetry && registered && (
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
export function RunDialogs({ e, errors, asked, ask }: { e: Execution; errors: ReturnType<typeof errorsFor>; asked: Ask | null; ask: (what: Ask | null) => void }) {
  const act = useAct()
  const pipeline = useStore((s) => s.pipelines.find((p) => p.name === e.pipeline_name))
  const [failMsg, setFailMsg] = useState('')
  const type = asked?.kind === 'retry' ? asked.type : null
  const close = () => ask(null)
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
              onClick={() => {
                close()
                void act(async () => cancelled((await cancelExecution(e.execution_id)).jobs_cancelled))
              }}
            >
              Cancel execution
            </Button>
          </>
        }
      >
        <p>
          Jobs no worker has started ({num(e.jobs.pending + e.jobs.dispatched)}) are marked cancelled and dispatch stops within a
          second. Jobs already running ({num(e.jobs.running)}) cannot be interrupted and will finish, so a few more records may
          still arrive.
        </p>
        <p>This cannot be undone. A cancelled execution can not be resumed; start a new run instead.</p>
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
              onClick={() => {
                close()
                void act(async () => (await forceFail(e.execution_id, failMsg), 'Marked failed. Its on_execution_failed hook will run once.'))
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
            <Button
              onClick={() => {
                close()
                void act(async () => `${plural((await retryFailed(e.execution_id, type)).requeued, 'job')} requeued. The execution is running again.`)
              }}
            >
              <RotateCcw /> Requeue {type === null ? 'all failed' : 'matching'} jobs
            </Button>
          </>
        }
      >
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
