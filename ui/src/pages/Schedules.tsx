import { useState } from 'react'
import { Link } from 'react-router-dom'
import { Pause, Play, Search } from 'lucide-react'
import { useStore } from '../api/store'
import type { Schedule } from '../api/types'
import { Crumbs } from '../components/Crumbs'
import { Empty, StateBadge, useNow } from '../components/bits'
import { Segmented } from '../components/controls'
import { PauseSchedule, useResume } from '../components/PauseSchedule'
import { SchedulePanel } from '../components/SchedulePanel'
import { useAddressParams } from '../lib/addressParams'
import { ago, countdown, cronText, dayClock } from '../lib/format'
import { Button } from '@/components/ui/button'
import { Card } from '@/components/ui/card'
import { InputGroup, InputGroupAddon, InputGroupInput } from '@/components/ui/input-group'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'

const idOf = (s: Schedule) => `${s.pipeline_name}/${s.schedule_name}`

export function Schedules() {
  const schedules = useStore((s) => s.schedules)
  const now = useNow(1000)
  const resume = useResume()
  const [address, changeAddress] = useAddressParams()
  const [q, setQ] = useState('')
  const [filter, setFilter] = useState<'all' | 'active' | 'paused'>('all')
  const open = schedules.find((s) => idOf(s) === address.get('schedule')) ?? null
  const show = (s: Schedule | null) => changeAddress((p) => (s ? p.set('schedule', idOf(s)) : p.delete('schedule')))

  const paused = schedules.filter((s) => s.paused).length
  const text = q.trim().toLowerCase()
  // What runs next is first; paused ones, which do not run, are last.
  const rows = schedules
    .filter((s) => filter === 'all' || s.paused === (filter === 'paused'))
    .filter((s) => `${idOf(s)} ${s.description}`.toLowerCase().includes(text))
    .sort((a, b) => Number(a.paused) - Number(b.paused) || Date.parse(a.next_run_at) - Date.parse(b.next_run_at))
  const activeBeside = (s: Schedule) => schedules.filter((x) => x.pipeline_name === s.pipeline_name && x !== s && !x.paused).length

  return (
    <>
      <Crumbs title="Schedules" items={[{ label: 'Schedules' }]} />
      <div className="page-head">
        <h1>Schedules</h1>
      </div>

      <Card render={<section />} aria-label="Schedules" className="[&>[data-slot=table-container]]:border-t-0!" data-guide="schedules">
        <div className="filters" role="search">
          <InputGroup className="w-72">
            <InputGroupInput placeholder="Pipeline or schedule" aria-label="Filter schedules" value={q} onChange={(e) => setQ(e.target.value)} />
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
              { value: 'active', label: 'Active', count: schedules.length - paused },
              { value: 'paused', label: 'Paused', count: paused },
            ]}
          />
        </div>
        {rows.length === 0 ? (
          <Empty title={schedules.length === 0 ? 'No pipeline has a schedule' : filter === 'paused' && !text ? 'No schedule is paused' : 'No schedule matches'} />
        ) : (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead scope="col">Schedule</TableHead>
                <TableHead scope="col">Repeats</TableHead>
                <TableHead scope="col">Next run</TableHead>
                <TableHead scope="col">Last run</TableHead>
                <TableHead scope="col">
                  <span className="sr-only">Actions</span>
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {rows.map((s) => (
                <TableRow key={idOf(s)} className="h-12 cursor-pointer data-open:bg-(--main-soft)" data-open={s === open || undefined} onClick={() => show(s)}>
                  <TableCell>
                    <button type="button" className="primary-cell cursor-pointer hover:underline" aria-haspopup="dialog">
                      {s.pipeline_name}
                    </button>
                    <span className="ml-2 text-muted-foreground">{s.schedule_name}</span>
                  </TableCell>
                  <TableCell>{cronText(s.cron)}</TableCell>
                  <TableCell>
                    {s.paused ? (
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
                        in {countdown(s.next_run_at, now)} <span className="ml-1.5 text-muted-foreground">{dayClock(s.next_run_at)}</span>
                      </span>
                    )}
                  </TableCell>
                  <TableCell>
                    {s.last_execution_id ? (
                      <Link className="inline-flex items-center gap-2" to={`/executions/${s.last_execution_id}`} onClick={(e) => e.stopPropagation()}>
                        {s.last_state && <StateBadge state={s.last_state} />}
                        <span className="dim">{ago(s.last_run_at, now)}</span>
                      </Link>
                    ) : (
                      <span className="dim">Not yet</span>
                    )}
                  </TableCell>
                  {/* The pause form is a child of the cell for React, so its clicks come through here too. */}
                  <TableCell className="text-right" onClick={(e) => e.stopPropagation()}>
                    {s.paused ? (
                      <Button variant="outline" size="sm" onClick={() => resume(s)}>
                        <Play /> Resume
                      </Button>
                    ) : (
                      <PauseSchedule schedule={s} others={activeBeside(s)} button={<Button variant="ghost" size="icon-sm" aria-label={`Pause ${idOf(s)}`} title="Pause" />}>
                        <Pause />
                      </PauseSchedule>
                    )}
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        )}
      </Card>

      <SchedulePanel schedule={open} now={now} onOpen={show} onClose={() => show(null)} />
    </>
  )
}
