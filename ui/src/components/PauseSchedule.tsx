// Pausing and resuming a schedule, from its row or its panel: a small form under the button, not a dialog over the page.
import { useState, type FormEvent, type ReactElement, type ReactNode } from 'react'
import { failure, pauseSchedules, resumeSchedules } from '../api/store'
import type { Schedule } from '../api/types'
import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/checkbox'
import { Field, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { Popover, PopoverContent, PopoverTitle, PopoverTrigger } from '@/components/ui/popover'
import { useToast } from './overlays'

const many = (n: number) => `${n} ${n === 1 ? 'schedule' : 'schedules'}`

/** `others`: how many more schedules of its pipeline are active, which the same click can pause. */
export function PauseSchedule({ schedule: s, others, button, children }: { schedule: Schedule; others: number; button: ReactElement; children: ReactNode }) {
  const toast = useToast()
  const [open, setOpen] = useState(false)
  const [reason, setReason] = useState('')
  const [all, setAll] = useState(false)
  const pause = (e: FormEvent) => {
    e.preventDefault()
    setOpen(false)
    pauseSchedules(s.pipeline_name, all ? null : s.schedule_name, reason).then(
      (n) => toast('ok', `${many(n)} paused. Manual runs still work.`),
      (err: unknown) => toast('fail', failure(err)),
    )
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
            <Input id="pause-reason" value={reason} onChange={(e) => setReason(e.target.value)} placeholder="e.g. CRM maintenance until 14:00" />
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
            <Button type="submit" size="sm">
              Pause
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
