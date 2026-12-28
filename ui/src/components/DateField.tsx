// A day: typed as YYYY-MM-DD, or picked in a calendar. What it holds is that text.
import { useState } from 'react'
import { Calendar as CalendarIcon } from 'lucide-react'
import { dayOf, dayText } from '../lib/day'
import { Later } from './Later'
import { calendar } from './parts'
import { Button } from '@/components/ui/button'
import { InputGroup, InputGroupAddon, InputGroupButton, InputGroupInput } from '@/components/ui/input-group'
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover'

const YEARS = 20

export function DateField({ name, value, placeholder, onChange, ...input }: { id: string; name: string; value: string; placeholder: string; onChange: (v: string) => void; 'aria-invalid': boolean; 'aria-describedby': string }) {
  const [open, setOpen] = useState(false)
  const day = dayOf(value.trim())
  const today = new Date()
  const yesterday = new Date(today.getFullYear(), today.getMonth(), today.getDate() - 1)
  const put = (v: string) => {
    onChange(v)
    setOpen(false)
  }
  return (
    <InputGroup>
      <InputGroupInput {...input} className="num" value={value} placeholder={placeholder} onChange={(e) => onChange(e.target.value)} />
      <InputGroupAddon align="inline-end">
        <Popover open={open} onOpenChange={setOpen}>
          <PopoverTrigger render={<InputGroupButton size="icon-xs" aria-label={`Pick a day: ${name}`} />}>
            <CalendarIcon aria-hidden="true" />
          </PopoverTrigger>
          <PopoverContent aria-label={`Day of ${name}`} align="end" className="w-auto gap-0 p-0">
            <Later
              of={calendar}
              waiting={<div className="h-75 w-62" />}
              with={{
                mode: 'single',
                className: 'p-3 [--cell-size:--spacing(8)]',
                captionLayout: 'dropdown',
                weekStartsOn: 1,
                defaultMonth: day ?? today,
                startMonth: new Date(Math.min(today.getFullYear() - YEARS, day?.getFullYear() ?? Infinity), 0),
                endMonth: new Date(Math.max(today.getFullYear() + YEARS, day?.getFullYear() ?? 0), 11),
                selected: day ?? undefined,
                required: true,
                onSelect: (d: Date) => put(dayText(d)),
              }}
            />
            <div className="flex gap-2 border-t p-3">
              <Button type="button" variant="outline" size="sm" onClick={() => put(dayText(today))}>
                Today
              </Button>
              <Button type="button" variant="outline" size="sm" onClick={() => put(dayText(yesterday))}>
                Yesterday
              </Button>
              <Button type="button" variant="ghost" size="sm" className="ml-auto" disabled={!value} onClick={() => put('')}>
                Clear
              </Button>
            </div>
          </PopoverContent>
        </Popover>
      </InputGroupAddon>
    </InputGroup>
  )
}
