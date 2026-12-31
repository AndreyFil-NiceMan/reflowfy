// What one schedule does, when it runs next and how its last runs went.
import { Link } from 'react-router-dom'
import { ArrowUpRight, CalendarClock, CalendarOff, Pause } from 'lucide-react'
import { useExecutionPage, useStore } from '../api/store'
import { EVERY_RUN } from '../api/executionQuery'
import type { Schedule } from '../api/types'
import { ago, clock, countdown, cronText, dayClock, dayWord, duration, plural } from '../lib/format'
import { scheduleStanding } from '../lib/pipelines'
import { lengthOf, startedAt } from '../lib/timeline'
import { Empty, ParamTags, Skeleton, StateBadge, TimeText } from './bits'
import { RunLink } from './RunLink'
import { ExecutionPanel } from './ExecutionPanel'
import { Drawer } from './overlays'
import { PauseSchedule, useResume } from './PauseSchedule'
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert'
import { Button, buttonVariants } from '@/components/ui/button'
import { Table, TableBody, TableCell, TableRow } from '@/components/ui/table'

const NEXT_SHOWN = 5
const RUNS_SHOWN = 5

/** `asked`: the pipeline/schedule the address names; `schedule` is null when there is none. */
export function SchedulePanel({ asked, schedule: s, onOpen, onClose }: { asked: string | null; schedule: Schedule | null; onOpen: (s: Schedule) => void; onClose: () => void }) {
  return (
    <Drawer
      open={asked !== null}
      onClose={onClose}
      title={s?.schedule_name ?? asked}
      sub={s && `${s.pipeline_name} · ${cronText(s.cron, s.timezone)}`}
      actions={
        s && (
          <Link className={buttonVariants({ variant: 'outline', size: 'sm' })} to={`/pipelines/${s.pipeline_name}`}>
            Open pipeline <ArrowUpRight />
          </Link>
        )
      }
    >
      {s ? (
        <Details key={`${s.pipeline_name}/${s.schedule_name}`} s={s} onOpen={onOpen} />
      ) : (
        <Empty title={`No schedule named ${asked}`}>The manager knows no such schedule. It may have been renamed.</Empty>
      )}
      {/* A run opened from here, on top. */}
      <ExecutionPanel />
    </Drawer>
  )
}

function Details({ s, onOpen }: { s: Schedule; onOpen: (s: Schedule) => void }) {
  const resume = useResume()
  const schedules = useStore((x) => x.schedules)
  const siblings = schedules.filter((x) => x.pipeline_name === s.pipeline_name && x.schedule_name !== s.schedule_name)
  const beside = (as: 'active' | 'paused') => siblings.filter((x) => scheduleStanding(x) === as).length
  const alsoPaused = beside('paused')
  // A run does not say which schedule of its pipeline started it.
  const page = useExecutionPage({ ...EVERY_RUN, pipelines: [s.pipeline_name], triggers: ['schedule'] }, RUNS_SHOWN)
  const next = s.upcoming_runs?.length ? s.upcoming_runs.slice(0, NEXT_SHOWN) : [s.next_run_at]

  return (
    <>
      {scheduleStanding(s) === 'undeclared' ? (
        <Alert className="flex items-center gap-3">
          <CalendarOff size={16} className="shrink-0" aria-hidden="true" />
          <div>
            <AlertTitle>Not in the code any more</AlertTitle>
            <AlertDescription>The manager did not find it in the project when it last started, so it does not run. It was removed or renamed, or its file did not load.</AlertDescription>
          </div>
        </Alert>
      ) : s.paused ? (
        <Alert className="flex items-center gap-3 border-warn/30 bg-warn-soft">
          <Pause size={16} className="shrink-0 text-warn" aria-hidden="true" />
          <div className="mr-auto">
            <AlertTitle>Paused <TimeText of={s.paused_at ?? ''} as={ago} /></AlertTitle>
            <AlertDescription>{s.paused_reason ?? 'No reason given'}</AlertDescription>
          </div>
          {alsoPaused > 0 && (
            <Button variant="outline" size="sm" onClick={() => resume(s, true)}>
              Resume all {alsoPaused + 1}
            </Button>
          )}
          <PauseSchedule key="pause" schedule={s} others={0} button={<Button size="sm" />} />
        </Alert>
      ) : (
        <Alert className="flex items-center gap-3">
          <CalendarClock size={16} className="shrink-0" aria-hidden="true" />
          <div className="mr-auto">
            <AlertTitle className="num">Runs in <TimeText of={s.next_run_at} as={countdown} /></AlertTitle>
            <AlertDescription className="num"><TimeText of={s.next_run_at} as={dayClock} /></AlertDescription>
          </div>
          {/* The key of the one above, so that it stays the same button. */}
          <PauseSchedule key="pause" schedule={s} others={beside('active')} button={<Button variant="outline" size="sm" />} />
        </Alert>
      )}

      <dl className="kv border-t pt-5">
        {s.description && (
          <>
            <dt>Description</dt>
            <dd>{s.description}</dd>
          </>
        )}
        <dt>Cron</dt>
        <dd>
          <span className="mono">{s.cron}</span> <span className="dim ml-1">{s.timezone}</span>
        </dd>
        <dt>Parameters</dt>
        <dd>
          <ParamTags params={s.params} />
        </dd>
        {scheduleStanding(s) === 'active' && (
          <>
            <dt>Next runs</dt>
            <dd className="num whitespace-normal"><TimeText of={next.join(' ')} as={(all) => all.split(' ').map((at) => `${dayWord(at)} ${clock(at)}`.trim()).join(', ')} /></dd>
          </>
        )}
      </dl>

      <section className="section" aria-labelledby="h-runs">
        <h3 id="h-runs" style={{ fontSize: 14 }}>
          Recent runs {siblings.length > 0 && <span className="font-normal text-muted-foreground">from all schedules of this pipeline</span>}
        </h3>
        {page.error ? (
          <p className="fail-text" role="alert">
            The runs could not be read: {page.error}
          </p>
        ) : page.loading ? (
          <Skeleton rows={3} />
        ) : page.rows.length === 0 ? (
          <p className="dim">No scheduled run is kept.</p>
        ) : (
          <div className="overflow-hidden rounded-lg border">
            <Table>
              <TableBody>
                {page.rows.map((e) => (
                  <TableRow key={e.execution_id}>
                    <TableCell>
                      <RunLink id={e.execution_id} className="primary-cell num">
                        <TimeText of={startedAt(e)} as={dayClock} />
                      </RunLink>
                    </TableCell>
                    <TableCell>
                      <StateBadge state={e.state} />
                    </TableCell>
                    <TableCell className="num text-right">{e.records_known ? plural(e.records_out, 'record') : ''}</TableCell>
                    <TableCell className="num text-right text-muted-foreground">
                      {e.completed_at ? duration(lengthOf(e, Date.parse(e.completed_at))) : 'Not finished'}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </div>
        )}
      </section>

      {siblings.length > 0 && (
        <section className="section" aria-labelledby="h-siblings">
          <h3 id="h-siblings" style={{ fontSize: 14 }}>
            Other schedules of this pipeline
          </h3>
          <div className="grid gap-2">
            {siblings.map((x) => (
              <Button key={x.schedule_name} variant="outline" className="h-10 justify-start" onClick={() => onOpen(x)}>
                {x.schedule_name}
                <span className="font-normal text-muted-foreground">{cronText(x.cron, x.timezone)}</span>
                {scheduleStanding(x) === 'undeclared' ? (
                  <span className="ml-auto font-normal text-muted-foreground">Not in the code any more</span>
                ) : (
                  <span className={`ml-auto font-normal ${x.paused ? 'text-warn' : 'num'}`}>{x.paused ? 'Paused' : <>in <TimeText of={x.next_run_at} as={countdown} /></>}</span>
                )}
              </Button>
            ))}
          </div>
        </section>
      )}
    </>
  )
}
