// Pausing and resuming a schedule, from its row or its panel: a small form under the button, not a dialog over the page.
import { useState, type FormEvent, type ReactElement, type ReactNode } from 'react'
import { Pause, Play } from 'lucide-react'
import { changeSchedules, failure, pauseSchedules, resumeSchedules } from '../api/store'
import { ActionError } from '../api/state'
import type { Schedule } from '../api/types'
import { num, plural } from '../lib/format'
import { REASON_MAX } from '../lib/runForm'
import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/checkbox'
import { Field, FieldError, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { Popover, PopoverContent, PopoverTitle, PopoverTrigger } from '@/components/ui/popover'
import { useToast } from './overlays'

const many = (n: number) => plural(n, 'schedule')

/** The form under a pause button. `pause` throws when it was refused: the form then stays, with what
 * was typed, for another try. `resume`: what the button does instead, once there is nothing to pause. */
function PauseForm({ title, about, extra, button, children, onOpen, pause, resume }: { title: string; about?: ReactNode; extra?: ReactNode; button: ReactElement; children: ReactNode; onOpen?: () => void; pause: (reason: string) => Promise<void>; resume?: () => void }) {
  const toast = useToast()
  const [open, setOpen] = useState(false)
  const [reason, setReason] = useState('')
  const [busy, setBusy] = useState(false)
  // Paused, here or by someone else: there is nothing left to ask.
  if (open && resume) setOpen(false)
  const length = [...reason.trim()].length
  const tooLong = length > REASON_MAX
  const submit = (e: FormEvent) => {
    e.preventDefault()
    if (busy || tooLong) return
    setBusy(true)
    pause(reason.trim())
      .then(() => setOpen(false), (err: unknown) => toast('fail', failure(err)))
      .finally(() => setBusy(false))
  }
  return (
    <Popover
      open={open}
      onOpenChange={(o) => {
        if (o && resume) return resume()
        setOpen(o)
        if (o) {
          setReason('')
          onOpen?.()
        }
      }}
    >
      <PopoverTrigger render={button} {...(resume && { 'aria-haspopup': undefined, 'aria-expanded': undefined })}>
        {children}
      </PopoverTrigger>
      <PopoverContent align="end" className="w-80 p-4">
        <form className="grid gap-4" onSubmit={submit}>
          <PopoverTitle>{title}</PopoverTitle>
          {about}
          <Field>
            <FieldLabel htmlFor="pause-reason">
              Reason <span className="font-normal text-muted-foreground">optional</span>
            </FieldLabel>
            <Input
              id="pause-reason"
              value={reason}
              aria-invalid={tooLong}
              aria-describedby={tooLong ? 'pause-reason-error' : undefined}
              onChange={(e) => setReason(e.target.value)}
              placeholder="e.g. CRM maintenance until 14:00"
            />
            {tooLong && (
              <FieldError id="pause-reason-error">
                Keep it to {REASON_MAX} characters; this is {num(length)}.
              </FieldError>
            )}
          </Field>
          {extra}
          <div className="flex justify-end gap-2">
            <Button type="button" variant="ghost" size="sm" onClick={() => setOpen(false)}>
              Cancel
            </Button>
            <Button type="submit" size="sm" disabled={busy || tooLong}>
              {busy ? 'Pausing…' : 'Pause'}
            </Button>
          </div>
        </form>
      </PopoverContent>
    </Popover>
  )
}

/** Pause, or Resume once it is paused. One button for both: the one that was pressed keeps the focus.
 * `others`: how many more schedules of its pipeline are active, which the same click can pause. */
export function PauseSchedule({ schedule: s, others, button }: { schedule: Schedule; others: number; button: ReactElement }) {
  const resume = useResume()
  const toast = useToast()
  const [all, setAll] = useState(false)
  return (
    <PauseForm
      title={`Pause ${s.pipeline_name} / ${s.schedule_name}`}
      button={button}
      onOpen={() => setAll(false)}
      extra={
        others > 0 && (
          <label className="flex items-center gap-2">
            <Checkbox checked={all} onCheckedChange={setAll} />
            {others === 1 ? 'Also its other schedule' : `Also its ${others} other schedules`}
          </label>
        )
      }
      pause={async (reason) => {
        const n = await pauseSchedules(s.pipeline_name, all ? null : s.schedule_name, reason)
        toast('ok', `${many(n)} paused. Manual runs still work.`)
      }}
      resume={s.paused ? () => void resume(s) : undefined}
    >
      {s.paused ? <Play /> : <Pause />} {s.paused ? 'Resume' : 'Pause'}
    </PauseForm>
  )
}

const nameOf = (s: Schedule) => `${s.pipeline_name} / ${s.schedule_name}`

/** What can be done with the ticked schedules. `hidden`: how many of them the list does not show now.
 * `untick`: those that are done with. */
export function TickedSchedules({ ticked, hidden, untick }: { ticked: Schedule[]; hidden: number; untick: (some: Schedule[]) => void }) {
  const toast = useToast()
  const [busy, setBusy] = useState(false)
  const active = ticked.filter((s) => !s.paused)
  const paused = ticked.filter((s) => s.paused)
  /** Those refused stay ticked, for another try. Throws when that is all of them. */
  const change = async (picked: Schedule[], reason: string | null) => {
    const refused = await changeSchedules(picked, reason)
    const done = picked.filter((s) => !refused.some((r) => r.schedule === s))
    const why = `${many(refused.length)} not ${reason === null ? 'resumed' : 'paused'}: ${refused.map((r) => `${nameOf(r.schedule)} (${r.why})`).join(', ')}`
    if (done.length === 0) throw new ActionError(why)
    toast('ok', reason === null ? `${many(done.length)} resumed. Each runs at its next cron time, not at once.` : `${many(done.length)} paused. Manual runs still work.`)
    if (refused.length > 0) toast('fail', why)
    untick(done)
  }
  return (
    <div className="ml-auto flex items-center gap-2" role="group" aria-label="Ticked schedules">
      <span className="num text-sm text-muted-foreground">
        {num(ticked.length)} selected{hidden > 0 && `, ${num(hidden)} not shown`}
      </span>
      {active.length > 0 && (
        <PauseForm
          title={`Pause ${many(active.length)}`}
          about={
            <ul className="max-h-40 overflow-y-auto text-xs text-muted-foreground">
              {active.map((s) => (
                <li key={nameOf(s)}>{nameOf(s)}</li>
              ))}
            </ul>
          }
          button={<Button size="sm" />}
          pause={(reason) => change(active, reason)}
        >
          <Pause /> Pause {num(active.length)}
        </PauseForm>
      )}
      {paused.length > 0 && (
        <Button
          variant="outline"
          size="sm"
          disabled={busy}
          onClick={() => {
            setBusy(true)
            change(paused, null)
              .catch((err: unknown) => toast('fail', failure(err)))
              .finally(() => setBusy(false))
          }}
        >
          <Play /> Resume {num(paused.length)}
        </Button>
      )}
      <Button variant="ghost" size="sm" onClick={() => untick(ticked)}>
        Clear
      </Button>
    </div>
  )
}

/** Resume a schedule, or with `all` every paused one of its pipeline. */
export function useResume() {
  const toast = useToast()
  return (s: Schedule, all = false) =>
    resumeSchedules(s.pipeline_name, all ? null : s.schedule_name).then(
      (n) => toast('ok', all ? `${many(n)} of ${s.pipeline_name} resumed.` : `${s.pipeline_name} / ${s.schedule_name} resumed. It runs at its next cron time, not at once.`),
      (err: unknown) => toast('fail', failure(err)),
    )
}
