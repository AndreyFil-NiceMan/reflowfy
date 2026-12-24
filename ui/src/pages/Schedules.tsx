import { useState } from 'react'
import { Link } from 'react-router-dom'
import { Pause, Play } from 'lucide-react'
import { failure, pauseSchedules, resumeSchedules, useStore } from '../api/store'
import { Crumbs } from '../components/Crumbs'
import { Flap, StateBadge, useNow } from '../components/bits'
import { Dialog, useToast } from '../components/overlays'
import { ago, clock, countdown, cronText, dayWord } from '../lib/format'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { Card, CardDescription, CardFooter, CardHeader, CardTitle } from '@/components/ui/card'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { Field, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { Segmented } from '../components/controls'

export function Schedules() {
  const schedules = useStore((s) => s.schedules)
  const now = useNow(1000)
  const toast = useToast()
  const [target, setTarget] = useState<{ pipeline: string; schedule: string | null } | null>(null)
  const [reason, setReason] = useState('')
  const ask = (pipeline: string, schedule: string | null) => {
    setReason('')
    setTarget({ pipeline, schedule })
  }
  const [filter, setFilter] = useState<'all' | 'active' | 'paused'>('all')

  const rows = [...schedules]
    .filter((s) => (filter === 'all' ? true : filter === 'paused' ? s.paused : !s.paused))
    .sort((a, b) => Date.parse(a.next_run_at) - Date.parse(b.next_run_at))
  const paused = schedules.filter((s) => s.paused).length
  const pipelines = [...new Set(schedules.map((s) => s.pipeline_name))]

  return (
    <>
      <Crumbs title="Schedules" items={[{ label: 'Schedules' }]} />
      <div className="page-head">
        <div>
          <h1>Schedules</h1>
          <p>
            Cron schedules declared on pipeline classes. Pausing one keeps it paused across restarts; a manual run of the pipeline still
            works.
          </p>
        </div>
        <div className="actions">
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
      </div>

      <Card render={<section />} aria-labelledby="h-next" data-guide="schedules">
        <CardHeader>
          <CardTitle>
            <h2 id="h-next">Next scheduled runs</h2>
          </CardTitle>
          <CardDescription>times local, cron in UTC · {new Date(now).toLocaleTimeString('en-GB')}</CardDescription>
        </CardHeader>
        {rows.length === 0 ? (
          <p className="empty">{filter === 'paused' ? 'No schedule is paused.' : 'No schedules declared.'}</p>
        ) : (
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead scope="col">Time</TableHead>
                  <TableHead scope="col">Pipeline</TableHead>
                  <TableHead scope="col">Runs</TableHead>
                  <TableHead scope="col">Last run</TableHead>
                  <TableHead scope="col">Departs in</TableHead>
                  <TableHead scope="col">
                    <span className="sr-only">Actions</span>
                  </TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {rows.map((s) => (
                  <TableRow key={`${s.pipeline_name}/${s.schedule_name}`}>
                    <TableCell>
                      <span className={`num font-medium ${s.paused ? 'text-muted-foreground line-through' : ''}`}>
                        {clock(s.next_run_at)}
                      </span>
                      {dayWord(s.next_run_at) && <span className="sub">{dayWord(s.next_run_at)}</span>}
                    </TableCell>
                    <TableCell>
                      <Link className="primary-cell" to={`/pipelines/${s.pipeline_name}`}>
                        {s.pipeline_name}
                      </Link>
                      <span className="sub">
                        {s.schedule_name} · {s.description}
                      </span>
                    </TableCell>
                    <TableCell>
                      <span style={{ fontWeight: 600 }}>{cronText(s.cron)}</span>
                      <span className="sub mono">{s.cron}</span>
                    </TableCell>
                    <TableCell>
                      {s.last_execution_id ? (
                        <Link className="inline-flex items-center gap-2" to={`/executions/${s.last_execution_id}`}>
                          {s.last_state && <StateBadge state={s.last_state} />}
                          <span className="dim">{ago(s.last_run_at)}</span>
                        </Link>
                      ) : (
                        <span className="dim">Not yet</span>
                      )}
                    </TableCell>
                    <TableCell>
                      {s.paused ? (
                        <div>
                          <Badge variant="outline" className="border-warn/30 bg-warn-soft text-warn">
                            <Pause size={13} aria-hidden="true" /> Paused {ago(s.paused_at)}
                          </Badge>
                          {s.paused_reason && <span className="sub max-w-72">{s.paused_reason}</span>}
                        </div>
                      ) : (
                        <div>
                          <span className="num font-medium">
                            <Flap value={countdown(s.next_run_at, now)} />
                          </span>
                          {(s.upcoming_runs?.length ?? 0) > 1 && (
                            <span className="sub num">then {s.upcoming_runs!.slice(1).map((at) => `${dayWord(at)} ${clock(at)}`.trim()).join(', ')}</span>
                          )}
                        </div>
                      )}
                    </TableCell>
                    <TableCell className="text-right">
                      {s.paused ? (
                        <Button
                          size="sm"
                          onClick={() => {
                            resumeSchedules(s.pipeline_name, s.schedule_name).then(
                              () => toast('ok', `${s.pipeline_name} / ${s.schedule_name} resumed. It runs at its next cron time, not at once.`),
                              (err: unknown) => toast('fail', failure(err)),
                            )
                          }}
                        >
                          <Play /> Resume
                        </Button>
                      ) : (
                        <Button variant="outline" size="sm" onClick={() => ask(s.pipeline_name, s.schedule_name)}>
                          <Pause /> Pause
                        </Button>
                      )}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
        )}
        <CardFooter className="flex-wrap justify-between gap-x-6 gap-y-1 text-xs text-muted-foreground">
          <span>A paused schedule shows its next cron time struck through.</span>
          <span>Resume picks the next cron time from now, so a missed run does not fire at once.</span>
        </CardFooter>
      </Card>

      <Card render={<section />} aria-labelledby="h-by-pipeline">
        <CardHeader>
          <CardTitle><h2 id="h-by-pipeline">Pause every schedule of a pipeline</h2></CardTitle>
          <CardDescription>POST /schedules/&#123;pipeline&#125;/pause</CardDescription>
        </CardHeader>
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead scope="col">Pipeline</TableHead>
              <TableHead scope="col">Schedules</TableHead>
              <TableHead scope="col" className="text-right">
                <span className="sr-only">Actions</span>
              </TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {pipelines.map((name) => {
              const own = schedules.filter((s) => s.pipeline_name === name)
              const p = own.filter((s) => s.paused).length
              return (
                <TableRow key={name}>
                  <TableCell>
                    <Link className="primary-cell" to={`/pipelines/${name}`}>
                      {name}
                    </Link>
                  </TableCell>
                  <TableCell>
                    {own.length} · {p === 0 ? 'all active' : p === own.length ? 'all paused' : `${p} paused`}
                  </TableCell>
                  <TableCell className="text-right" style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
                    <Button variant="outline" size="sm" disabled={p === own.length} onClick={() => ask(name, null)}>
                      <Pause /> Pause all
                    </Button>
                    <Button
                      variant="outline" size="sm"
                      disabled={p === 0}
                      onClick={() => {
                        resumeSchedules(name, null).then(
                          (n) => toast('ok', `${n} ${n === 1 ? 'schedule' : 'schedules'} of ${name} resumed.`),
                          (err: unknown) => toast('fail', failure(err)),
                        )
                      }}
                    >
                      <Play /> Resume all
                    </Button>
                  </TableCell>
                </TableRow>
              )
            })}
          </TableBody>
        </Table>
      </Card>

      <Dialog
        open={target !== null}
        onClose={() => setTarget(null)}
        title={target?.schedule ? `Pause ${target.pipeline} / ${target.schedule}?` : `Pause every schedule of ${target?.pipeline}?`}
        footer={
          <>
            <Button variant="outline" onClick={() => setTarget(null)}>
              Back
            </Button>
            <Button
              onClick={() => {
                if (!target) return
                pauseSchedules(target.pipeline, target.schedule, reason).then(
                  (n) => toast('ok', `${n} ${n === 1 ? 'schedule' : 'schedules'} paused. Manual runs still work.`),
                  (err: unknown) => toast('fail', failure(err)),
                )
                setTarget(null)
              }}
            >
              <Pause /> Pause
            </Button>
          </>
        }
      >
        <p>The scheduler skips it until someone resumes it. Runs already started are not affected.</p>
        <Field>
          <FieldLabel htmlFor="sched-reason">
            Reason <span className="font-normal text-muted-foreground">optional, shown to everyone</span>
          </FieldLabel>
          <Input id="sched-reason" value={reason} onChange={(e) => setReason(e.target.value)} placeholder="e.g. CRM maintenance until 14:00, INC-2291" />
        </Field>
      </Dialog>
    </>
  )
}
