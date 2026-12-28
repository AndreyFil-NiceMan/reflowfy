// Changing the rate limits of a run that is going on: a small form under the button, not a dialog over the page.
import { useState, type FormEvent } from 'react'
import { Gauge } from 'lucide-react'
import { changeLimits, failure, useStore } from '../api/store'
import type { Execution, LimitChange } from '../api/types'
import { limitText } from '../lib/limits'
import { readLimit } from '../lib/runForm'
import { useToast } from './overlays'
import { LimitField } from './RunFields'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Button } from '@/components/ui/button'
import { Popover, PopoverContent, PopoverTitle, PopoverTrigger } from '@/components/ui/popover'

/** A pending run has not worked out its own limits yet, and one that is over sends nothing more. */
export const canChangeLimits = (e: Execution) => e.state === 'running' || e.state === 'paused'

/** A deployment names the classes ("ApiDestination, KafkaDestination"), the demo the kind. */
const API = /\bapi(destination)?\b/i

const typedAs = (n: number | null) => (n ? String(n) : '')

export function ChangeLimits({ e }: { e: Execution }) {
  const toast = useToast()
  const destination = useStore((s) => s.pipelines.find((p) => p.name === e.pipeline_name)?.destination.type)
  const [open, setOpen] = useState(false)
  // What the run had when the form was opened: only what the reader changed since is sent, so a
  // limit someone else changes meanwhile is not put back.
  const [had, setHad] = useState({ jobs: '', records: '' })
  const [typed, setTyped] = useState(had)
  const [tried, setTried] = useState(false)
  const [busy, setBusy] = useState(false)

  const read = (unit: 'jobs' | 'records') => (typed[unit].trim() === had[unit] ? null : readLimit(typed[unit], unit))
  const jobs = read('jobs')
  const records = read('records')
  const wrong = Boolean(jobs?.error || records?.error)

  const send = (ev: FormEvent) => {
    ev.preventDefault()
    setTried(true)
    if (busy || wrong) return
    // Empty is no limit here: the pipeline's own was settled when the run started.
    const change: LimitChange = { ...(jobs && { rate_limit: jobs.value ?? 0 }), ...(records && { record_rate_limit: records.value ?? 0 }) }
    const said = [
      change.rate_limit !== undefined && `Job rate limit: ${limitText(change.rate_limit, 'jobs')}.`,
      change.record_rate_limit !== undefined && `Record rate limit: ${limitText(change.record_rate_limit, 'records')}.`,
    ].filter(Boolean)
    setBusy(true)
    changeLimits(e.execution_id, change)
      .then(
        () => {
          setOpen(false)
          toast('ok', `${said.join(' ')} ${e.state === 'paused' ? 'Nothing new is sent until the run is resumed.' : 'It holds within about a second.'}`)
        },
        // The form stays, with what was typed, for another try.
        (err: unknown) => toast('fail', failure(err)),
      )
      .finally(() => setBusy(false))
  }

  return (
    <Popover
      open={open}
      onOpenChange={(o) => {
        setOpen(o)
        if (o) {
          const now = { jobs: typedAs(e.rate_limit), records: typedAs(e.record_rate_limit) }
          setHad(now)
          setTyped(now)
          setTried(false)
        }
      }}
    >
      <PopoverTrigger render={<Button variant="outline" size="sm" />}>
        <Gauge /> Change limits
      </PopoverTrigger>
      <PopoverContent align="end" className="w-96 p-4">
        <form className="grid gap-4" onSubmit={send} noValidate>
          <PopoverTitle>Change this run’s rate limits</PopoverTitle>
          <LimitField
            id="new-rate"
            label="Job rate limit"
            unit="jobs per minute"
            hint="How fast jobs are sent to the workers."
            empty="Empty or 0: no limit."
            placeholder="No limit"
            value={typed.jobs}
            error={(tried && jobs?.error) || undefined}
            onChange={(v) => setTyped((t) => ({ ...t, jobs: v }))}
          />
          <LimitField
            id="new-record-rate"
            label="Record rate limit"
            unit="records per minute"
            hint="How fast records reach the destination, all workers together."
            empty="Empty or 0: no limit."
            placeholder="No limit"
            value={typed.records}
            error={(tried && records?.error) || undefined}
            onChange={(v) => setTyped((t) => ({ ...t, records: v }))}
          />
          {API.test(destination ?? '') && Boolean(records?.value) && (
            <Alert variant="warning">
              <AlertDescription>An API destination that sends each job as one request cannot keep to a record limit: its jobs would fail. Limit the jobs instead, unless it sends per record.</AlertDescription>
            </Alert>
          )}
          <p className="dim text-xs">Only this run changes. Its pipeline keeps its own limits for the next one.</p>
          <div className="flex justify-end gap-2">
            <Button type="button" variant="ghost" size="sm" onClick={() => setOpen(false)}>
              Cancel
            </Button>
            <Button type="submit" size="sm" disabled={busy || (jobs === null && records === null)}>
              {busy ? 'Changing…' : 'Change'}
            </Button>
          </div>
        </form>
      </PopoverContent>
    </Popover>
  )
}
