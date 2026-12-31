import { useRef, useState } from 'react'
import { Pause, Search } from 'lucide-react'
import { useStore } from '../api/store'
import type { Schedule } from '../api/types'
import { Crumbs } from '../components/Crumbs'
import { Empty, StateBadge, TimeText } from '../components/bits'
import { Segmented } from '../components/controls'
import { PauseSchedule, TickedSchedules } from '../components/PauseSchedule'
import { RunLink } from '../components/RunLink'
import { SchedulePanel } from '../components/SchedulePanel'
import { useAddressParams } from '../lib/addressParams'
import { ago, countdown, cronText, dayClock } from '../lib/format'
import { lastRunState, scheduleStanding } from '../lib/pipelines'
import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/checkbox'
import { Card } from '@/components/ui/card'
import { InputGroup, InputGroupAddon, InputGroupInput } from '@/components/ui/input-group'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'

const ORDER = { active: 0, paused: 1, undeclared: 2 }
const idOf = (s: Schedule) => `${s.pipeline_name}/${s.schedule_name}`

export function Schedules() {
  const schedules = useStore((s) => s.schedules)
  // Not before the API has said so: a question it has not answered is no "off".
  const historyOff = useStore((s) => s.history_asked && !s.history_unread && s.history === null)
  const runs = useStore((s) => s.executions)
  const [address, changeAddress] = useAddressParams()
  const [q, setQ] = useState('')
  const [filter, setFilter] = useState<'all' | 'active' | 'paused'>('all')
  const asked = address.get('schedule')
  const open = schedules.find((s) => idOf(s) === asked) ?? null
  const show = (s: Schedule | null) => changeAddress((p) => (s ? p.set('schedule', idOf(s)) : p.delete('schedule')))

  const count = (as: 'active' | 'paused') => schedules.filter((s) => scheduleStanding(s) === as).length
  const text = q.trim().toLowerCase()
  // What runs next is first; those that do not run are last.
  const rows = schedules
    .filter((s) => filter === 'all' || scheduleStanding(s) === filter)
    .filter((s) => `${idOf(s)} ${s.description} ${s.paused_reason ?? ''}`.toLowerCase().includes(text))
    .sort((a, b) => ORDER[scheduleStanding(a)] - ORDER[scheduleStanding(b)] || Date.parse(a.next_run_at) - Date.parse(b.next_run_at))
  // Kept while the list is narrowed, so that several searches can add to it.
  const [picked, setPicked] = useState<string[]>([])
  const canTick = (s: Schedule) => scheduleStanding(s) !== 'undeclared'
  const ticked = schedules.filter((s) => canTick(s) && picked.includes(idOf(s)))
  const shown = rows.filter(canTick)
  const shownTicked = shown.filter((s) => ticked.includes(s)).length
  const tick = (some: Schedule[], on: boolean) =>
    setPicked((all) => (on ? [...new Set([...all, ...some.map(idOf)])] : all.filter((id) => !some.some((s) => idOf(s) === id))))
  const every = useRef<HTMLElement>(null)
  const search = useRef<HTMLInputElement>(null)
  const untick = (some: Schedule[]) => {
    // The button that was pressed is gone: the keyboard goes on from the box above the list, or the filter when that is empty.
    ;(every.current ?? search.current)?.focus()
    tick(some, false)
  }
  const activeBeside = (s: Schedule) => schedules.filter((x) => x.pipeline_name === s.pipeline_name && x !== s && scheduleStanding(x) === 'active').length

  return (
    <>
      <Crumbs title="Schedules" items={[{ label: 'Schedules' }]} />
      <div className="page-head">
        <h1>Schedules</h1>
      </div>

      <Card render={<section />} aria-label="Schedules" className="[&>[data-slot=table-container]]:border-t-0!" data-guide="schedules">
        <div className="filters" role="search">
          <InputGroup className="w-80">
            <InputGroupInput ref={search} placeholder="Pipeline, schedule or pause reason" aria-label="Filter schedules" value={q} onChange={(e) => setQ(e.target.value)} />
            <InputGroupAddon>
              <Search aria-hidden="true" />
            </InputGroupAddon>
          </InputGroup>
          <Segmented
            aria-label="Show"
            value={filter}
            onChange={setFilter}
            choices={[
              { value: 'all', label: 'All', count: schedules.length },
              { value: 'active', label: 'Active', count: count('active') },
              { value: 'paused', label: 'Paused', count: count('paused') },
            ]}
          />
          {ticked.length > 0 && <TickedSchedules ticked={ticked} hidden={ticked.length - shownTicked} untick={untick} />}
        </div>
        {rows.length === 0 ? (
          <Empty title={schedules.length === 0 ? 'No pipeline has a schedule' : filter === 'paused' && !text ? 'No schedule is paused' : 'No schedule matches'} />
        ) : (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead scope="col">
                  <span className="flex items-center gap-3">
                    {shown.length > 0 && (
                      <Checkbox
                        ref={every}
                        aria-label="Select every schedule shown"
                        checked={shownTicked === shown.length}
                        indeterminate={shownTicked > 0 && shownTicked < shown.length}
                        onCheckedChange={(on) => tick(shown, on)}
                      />
                    )}
                    Schedule
                  </span>
                </TableHead>
                <TableHead scope="col">Repeats</TableHead>
                <TableHead scope="col">Next run</TableHead>
                <TableHead scope="col">Last run</TableHead>
                <TableHead scope="col">
                  <span className="sr-only">Actions</span>
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {rows.map((s) => {
                const last = lastRunState(s, runs)
                return (
                  <TableRow key={idOf(s)} className="h-12 cursor-pointer data-open:bg-(--main-soft)" data-open={s === open || undefined} onClick={() => show(s)}>
                    <TableCell>
                      <span className="flex items-center">
                        {/* A click beside the box must not open the schedule. */}
                        <span className="-my-3 -ml-3 flex w-10 py-3 pl-3" onClick={(e) => e.stopPropagation()}>
                          {canTick(s) && <Checkbox aria-label={`Select ${idOf(s)}`} checked={ticked.includes(s)} onCheckedChange={(on) => tick([s], on)} />}
                        </span>
                        <button type="button" className="primary-cell cursor-pointer hover:underline" aria-haspopup="dialog">
                          {s.pipeline_name}
                        </button>
                        <span className="ml-2 text-muted-foreground">{s.schedule_name}</span>
                      </span>
                    </TableCell>
                    <TableCell>{cronText(s.cron, s.timezone)}</TableCell>
                    <TableCell>
                      {scheduleStanding(s) === 'undeclared' ? (
                        <span className="dim">Not in the code any more</span>
                      ) : s.paused ? (
                        <span className="flex items-center gap-1.5">
                          <Pause size={13} className="shrink-0 text-warn" aria-hidden="true" />
                          <span className="text-warn">Paused</span>
                          {s.paused_reason && (
                            <span className="max-w-64 truncate text-muted-foreground" title={s.paused_reason}>
                              {s.paused_reason}
                            </span>
                          )}
                        </span>
                      ) : (
                        <span className="num">
                          in <TimeText of={s.next_run_at} as={countdown} /> <span className="ml-1.5 text-muted-foreground"><TimeText of={s.next_run_at} as={dayClock} /></span>
                        </span>
                      )}
                    </TableCell>
                    <TableCell>
                      {!s.last_execution_id ? (
                        <span className="dim">Not yet</span>
                      ) : last || !historyOff ? (
                        <RunLink id={s.last_execution_id} className="inline-flex items-center gap-2" onClick={(e) => e.stopPropagation()}>
                          {last && <StateBadge state={last} />}
                          <span className="dim"><TimeText of={s.last_run_at ?? ''} as={ago} /></span>
                        </RunLink>
                      ) : (
                        // Without a state Postgres has deleted the run, and no other store has it.
                        <span className="dim"><TimeText of={s.last_run_at ?? ''} as={ago} />, no longer kept</span>
                      )}
                    </TableCell>
                    {/* The pause form is a child of the cell for React, so its clicks come through here too. */}
                    <TableCell className="text-right" onClick={(e) => e.stopPropagation()}>
                      {scheduleStanding(s) !== 'undeclared' && <PauseSchedule schedule={s} others={activeBeside(s)} button={<Button variant="outline" size="sm" />} />}
                    </TableCell>
                  </TableRow>
                )
              })}
            </TableBody>
          </Table>
        )}
      </Card>

      <SchedulePanel asked={asked} schedule={open} onOpen={show} onClose={() => show(null)} />
    </>
  )
}
