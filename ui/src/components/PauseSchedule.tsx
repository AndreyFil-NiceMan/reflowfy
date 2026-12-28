// Pausing and resuming a schedule, from its row or its panel: a small form under the button, not a dialog over the page.
import { useState, type FormEvent, type ReactElement, type ReactNode } from 'react'
import { failure, pauseSchedules, resumeSchedules } from '../api/store'
import type { Schedule } from '../api/types'
import { num, plural } from '../lib/format'
import { REASON_MAX } from '../lib/runForm'
import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/checkbox'
import { Field, FieldError, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { Popover, PopoverContent, PopoverTitle, PopoverTrigger } from '@/components/ui/popover'
import { Pause, Play } from 'lucide-react'
import { scheduleStanding } from '../lib/pipelines'
import { useToast } from './overlays'

const many = (n: number) => plural(n, 'schedule')

/** `others`: how many more schedules of its pipeline are active, which the same click can pause. */
export function PauseSchedule({ schedule: s, others, button, children }: { schedule: Schedule; others: number; button: ReactElement; children: ReactNode }) {
  const toast = useToast()
  const [open, setOpen] = useState(false)
  const [reason, setReason] = useState('')
  const [all, setAll] = useState(false)
  const [busy, setBusy] = useState(false)
  const length = [...reason.trim()].length
  const tooLong = length > REASON_MAX
  const pause = (e: FormEvent) => {
    e.preventDefault()
    if (busy || tooLong) return
    setBusy(true)
    pauseSchedules(s.pipeline_name, all ? null : s.schedule_name, reason.trim())
      .then(
        (n) => {
          setOpen(false)
          toast('ok', `${many(n)} paused. Manual runs still work.`)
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
          setReason('')
          setAll(false)
        }
      }}
    >
      <PopoverTrigger render={button}>{children}</PopoverTrigger>
      <PopoverContent align="end" className="w-80 p-4">
        <form className="grid gap-4" onSubmit={pause}>
          <PopoverTitle>
            Pause {s.pipeline_name} / {s.schedule_name}
          </PopoverTitle>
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
          {others > 0 && (
            <label className="flex items-center gap-2">
              <Checkbox checked={all} onCheckedChange={setAll} />
              {others === 1 ? 'Also its other schedule' : `Also its ${others} other schedules`}
            </label>
          )}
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

/** Resume a schedule, or with `all` every paused one of its pipeline. */
export function useResume() {
  const toast = useToast()
  return (s: Schedule, all = false) =>
    resumeSchedules(s.pipeline_name, all ? null : s.schedule_name).then(
      (n) => toast('ok', all ? `${many(n)} of ${s.pipeline_name} resumed.` : `${s.pipeline_name} / ${s.schedule_name} resumed. It runs at its next cron time, not at once.`),
      (err: unknown) => toast('fail', failure(err)),
    )
}

/** Pauses or resumes every schedule the list shows, with one reason. */
export function ManySchedules({ rows, some }: { rows: Schedule[]; some: boolean }) {
  const toast = useToast()
  const [open, setOpen] = useState(false)
  const [reason, setReason] = useState('')
  const active = rows.filter((s) => scheduleStanding(s) === 'active')
  const paused = rows.filter((s) => scheduleStanding(s) === 'paused')
  const which = some ? 'these' : 'all'
  const pause = async (e: FormEvent) => {
    e.preventDefault()
    for (const s of active) await pauseSchedules(s.pipeline_name, s.schedule_name, reason.trim())
    setOpen(false)
    toast('ok', `${many(active.length)} paused. Manual runs still work.`)
  }
  const resume = async () => {
    for (const s of paused) await resumeSchedules(s.pipeline_name, s.schedule_name)
    toast('ok', `${many(paused.length)} resumed. Each runs at its next cron time.`)
  }
  return (
    <div className="ml-auto flex gap-2">
      {active.length > 1 && (
        <Popover open={open} onOpenChange={(o) => { setOpen(o); if (o) setReason('') }}>
          <PopoverTrigger render={<Button variant="outline" size="sm" />}>
            <Pause /> Pause {which} {num(active.length)}
          </PopoverTrigger>
          <PopoverContent align="end" className="w-96 p-4">
            <form className="grid gap-4" onSubmit={(e) => void pause(e)}>
              <PopoverTitle>Pause {many(active.length)}</PopoverTitle>
              <p className="text-xs text-muted-foreground">{active.map((s) => `${s.pipeline_name} / ${s.schedule_name}`).join(', ')}</p>
              <Field>
                <FieldLabel htmlFor="many-reason">Reason <span className="font-normal text-muted-foreground">optional</span></FieldLabel>
                <Input id="many-reason" value={reason} onChange={(e) => setReason(e.target.value)} placeholder="e.g. Kafka outage, INC-3001" />
              </Field>
              <div className="flex justify-end gap-2">
                <Button type="button" variant="ghost" size="sm" onClick={() => setOpen(false)}>Cancel</Button>
                <Button type="submit" size="sm">Pause {num(active.length)}</Button>
              </div>
            </form>
          </PopoverContent>
        </Popover>
      )}
      {paused.length > 1 && (
        <Button variant="outline" size="sm" onClick={() => void resume()}>
          <Play /> Resume {which} {num(paused.length)}
        </Button>
      )}
    </div>
  )
}
