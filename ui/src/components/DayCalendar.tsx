// The calendar of a field that holds a day, or a day and a time.
import { useState } from 'react'
import { dayText } from '../lib/day'
import { Later } from './Later'
import { calendar } from './parts'

const YEARS = 20

/** Open on the day the field holds, also when another is typed; else on this month. */
export function DayCalendar({ day, onDay }: { day: Date | null; onDay: (d: Date) => void }) {
  const today = new Date()
  const from = day ? dayText(day) : ''
  const [turned, setTurned] = useState<{ from: string; to: Date } | null>(null)
  return (
    <Later
      of={calendar}
      waiting={<div className="h-75 w-62" />}
      with={{
        mode: 'single',
        className: 'p-3 [--cell-size:--spacing(8)]',
        captionLayout: 'dropdown',
        weekStartsOn: 1,
        month: turned?.from === from ? turned.to : (day ?? today),
        onMonthChange: (to: Date) => setTurned({ from, to }),
        startMonth: new Date(Math.min(today.getFullYear() - YEARS, day?.getFullYear() ?? Infinity), 0),
        endMonth: new Date(Math.max(today.getFullYear() + YEARS, day?.getFullYear() ?? 0), 11),
        selected: day ?? undefined,
        required: true,
        onSelect: onDay,
      }}
    />
  )
}
