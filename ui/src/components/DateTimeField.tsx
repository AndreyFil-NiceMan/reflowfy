// A moment, on the reader's clock: typed as YYYY-MM-DD HH:MM:SS, or picked as in Kibana, from a
// calendar, a list of half hours and a field for the exact time.
import { useEffect, useRef, useState, type KeyboardEvent } from 'react'
import { Calendar as CalendarIcon, Clock, X } from 'lucide-react'
import { atTime, fieldText, momentOf, partsOf, timeOf, zoneText } from '../lib/day'
import { DayCalendar } from './DayCalendar'
import { Button } from '@/components/ui/button'
import { InputGroup, InputGroupAddon, InputGroupButton, InputGroupInput } from '@/components/ui/input-group'
import { Popover, PopoverContent } from '@/components/ui/popover'

const HALF_HOURS = Array.from({ length: 48 }, (_, i) => `${String(Math.floor(i / 2)).padStart(2, '0')}:${i % 2 ? '30' : '00'}`)
/** Where the list opens when the field is empty. */
const NINE = 18

/** `at`: HH:MM:SS, or nothing. One of the times is a tab stop, and the arrow keys move from it. */
function TimeList({ at, onTime }: { at: string; onTime: (t: string) => void }) {
  const list = useRef<HTMLDivElement>(null)
  const near = at ? HALF_HOURS.findLastIndex((t) => t <= at) : NINE
  useEffect(() => {
    const box = list.current!
    const one = box.children[near] as HTMLElement
    const seen = box.scrollTop > 0 && one.offsetTop >= box.scrollTop && one.offsetTop + one.offsetHeight <= box.scrollTop + box.clientHeight
    if (!seen) box.scrollTop = one.offsetTop - (box.clientHeight - one.offsetHeight) / 2
  }, [near])
  const move = (e: KeyboardEvent<HTMLButtonElement>, i: number) => {
    const to = { ArrowDown: i + 1, ArrowUp: i - 1, Home: 0, End: HALF_HOURS.length - 1 }[e.key]
    if (to === undefined) return
    e.preventDefault()
    ;(list.current!.children[to] as HTMLElement | undefined)?.focus()
  }
  return (
    <div className="relative w-24 border-l">
      <div ref={list} role="group" aria-label="Times" className="absolute inset-0 flex flex-col overflow-y-auto p-2">
        {HALF_HOURS.map((t, i) => (
          <Button
            key={t}
            type="button"
            size="sm"
            variant="ghost"
            tabIndex={i === near ? 0 : -1}
            aria-pressed={at === `${t}:00`}
            className="num shrink-0 font-normal aria-pressed:bg-main-soft aria-pressed:font-medium aria-pressed:text-link"
            onKeyDown={(e) => move(e, i)}
            onClick={() => onTime(`${t}:00`)}
          >
            {t}
          </Button>
        ))}
      </div>
    </div>
  )
}

/** The exact time. Taken when it is whole, or when the field is left; the up and down arrows step
 * the part the caret is in. */
function TimeInput({ at, onTime }: { at: string; onTime: (t: string) => void }) {
  const [draft, setDraft] = useState<string | null>(null)
  const part = (el: HTMLInputElement) => Math.min(2, Math.floor((el.selectionStart ?? 0) / 3))
  const take = () => {
    const time = draft && timeOf(draft)
    if (time) onTime(time)
    setDraft(null)
  }
  const step = (e: KeyboardEvent<HTMLInputElement>) => {
    if (e.key === 'Enter') take()
    const by = { ArrowUp: 1, ArrowDown: -1 }[e.key]
    const from = timeOf(draft ?? at)
    if (!by || !from) return
    e.preventDefault()
    const el = e.currentTarget
    const i = part(el)
    const most = i === 0 ? 24 : 60
    const parts = from.split(':')
    parts[i] = String((Number(parts[i]) + by + most) % most).padStart(2, '0')
    setDraft(null)
    onTime(parts.join(':'))
    requestAnimationFrame(() => el.setSelectionRange(i * 3, i * 3 + 2))
  }
  return (
    <InputGroup className="w-36">
      <InputGroupAddon>
        <Clock aria-hidden="true" />
      </InputGroupAddon>
      <InputGroupInput
        aria-label="Time"
        className="num"
        placeholder="HH:MM:SS"
        value={draft ?? at}
        onKeyDown={step}
        onChange={(e) => {
          const text = e.target.value
          setDraft(text)
          if (/^\d\d:\d\d:\d\d$/.test(text) && timeOf(text)) onTime(text)
        }}
        onBlur={take}
      />
    </InputGroup>
  )
}

export function DateTimeField({ name, value, placeholder, onChange, ...input }: { id: string; name: string; value: string; placeholder: string; onChange: (v: string) => void; 'aria-invalid': boolean; 'aria-describedby': string }) {
  /** How it was opened: from the button the keyboard goes into it, from the text it stays there. */
  const [open, setOpen] = useState<'text' | 'button' | null>(null)
  const field = useRef<HTMLDivElement>(null)
  const at = momentOf(value.trim())
  const { day, time } = partsOf(value.trim())
  const put = (d: Date, t: string) => onChange(fieldText(atTime(d, t)))
  const setTime = (t: string) => put(day ?? new Date(), t)
  // The button goes with the value, so the keyboard goes back to the text.
  const clear = () => {
    onChange('')
    setOpen(null)
    field.current!.querySelector('input')!.focus()
  }
  // Its own Escape: the side panel under it would take the key, and ask to discard the form.
  const escape = (e: KeyboardEvent) => {
    if (e.key !== 'Escape' || !open) return
    e.stopPropagation()
    setOpen(null)
  }
  return (
    <Popover
      open={open !== null}
      onOpenChange={(next, { reason, event }) => {
        if (!next && !(reason === 'outside-press' && field.current!.contains(event.target as Node))) setOpen(null)
      }}
    >
      <InputGroup ref={field}>
        <InputGroupInput {...input} className="num" autoComplete="off" value={value} placeholder={placeholder} onClick={() => setOpen('text')} onKeyDown={escape} onChange={(e) => onChange(e.target.value)} />
        <InputGroupAddon align="inline-end">
          {value && (
            <InputGroupButton size="icon-xs" aria-label={`Clear ${name}`} onClick={clear}>
              <X aria-hidden="true" />
            </InputGroupButton>
          )}
          <InputGroupButton size="icon-xs" aria-label={`Pick a date and time: ${name}`} aria-expanded={open !== null} onClick={() => setOpen(open ? null : 'button')} onKeyDown={escape}>
            <CalendarIcon aria-hidden="true" />
          </InputGroupButton>
        </InputGroupAddon>
      </InputGroup>
      <PopoverContent anchor={field} initialFocus={open !== 'text'} aria-label={`Date and time of ${name}`} align="start" className="w-auto gap-0 p-0">
        <div className="flex">
          <DayCalendar day={day} onDay={(d) => put(d, time || '00:00:00')} />
          <TimeList at={time} onTime={setTime} />
        </div>
        <div className="flex items-center gap-2 border-t p-3">
          <TimeInput at={time} onTime={setTime} />
          <span className="text-xs text-muted-foreground">{zoneText(at ?? new Date())}</span>
          <Button type="button" variant="outline" size="sm" className="ml-auto" onClick={() => onChange(fieldText(new Date()))}>
            Now
          </Button>
        </div>
      </PopoverContent>
    </Popover>
  )
}
