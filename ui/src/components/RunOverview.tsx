// The first tab of a run's panel: how it goes, why it failed, and what it was started with.
import type { ReactNode } from 'react'
import { Link } from 'react-router-dom'
import { ChevronRight, CircleAlert, Pause } from 'lucide-react'
import { useStore, type useErrorGroups } from '../api/store'
import { JOB_STATES, type Execution, type IdlePeriod } from '../api/types'
import { ago, dayClock, duration, num, plural, scheduleOf, short, shortId, triggerLabel } from '../lib/format'
import { limitText } from '../lib/limits'
import { noJobs } from '../lib/noJobs'
import { onlyJobs } from '../lib/runAddress'
import { isOver } from '../lib/states'
import { finishAt, goesOf, lengthOf, startedAt, type Go } from '../lib/timeline'
import { Capacity, Empty, Flap, JobFlow, NoJobsCallout, ParamTags, Skeleton, stateLabel, useNow } from './bits'
import { canChangeLimits, ChangeLimits } from './ChangeLimits'
import { at } from './chartParts'
import type { SetSpot } from './ExecutionPanel'
import type { Ask } from './RunActions'
import { RunLink } from './RunLink'
import { Alert, AlertAction, AlertDescription, AlertTitle } from '@/components/ui/alert'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { Button } from '@/components/ui/button'
import { Card, CardAction, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'

const ERRORS_SHOWN = 3
const DAY = 24 * 3_600_000
const records = (n: number) => (n === 1 ? 'record' : 'records')
/** One square each: more than this fit no line. */
const CHECKPOINTS_SHOWN = 30

/** Why the run ended as it did. */
export function EndedAlert({ state, message, note, action }: { state: string; message: string; note?: ReactNode; action?: ReactNode }) {
  return (
    <Alert variant={state === 'cancelled' ? 'warning' : 'destructive'}>
      <CircleAlert aria-hidden="true" />
      <AlertTitle>{state === 'cancelled' ? 'Cancelled' : 'Failed'}</AlertTitle>
      <AlertDescription>
        {message}
        {note && <p>{note}</p>}
      </AlertDescription>
      {action && <AlertAction>{action}</AlertAction>}
    </Alert>
  )
}

export function Fact({ name, value, note }: { name: string; value: ReactNode; note?: ReactNode }) {
  return (
    <div>
      <dt>{name}</dt>
      <dd className="num">{value}</dd>
      <dd>{note}</dd>
    </div>
  )
}

/** In place of what only the run's /stats says, until it has been read. */
export function Unread({ failed }: { failed: boolean }) {
  return failed ? <Empty title="This could not be read">The API or its manager did not answer. The console keeps asking.</Empty> : <Skeleton rows={4} />
}

/** The same for one value in a line. */
export const UnreadValue = ({ failed }: { failed: boolean }) => <span className="dim">{failed ? 'Could not be read' : 'Reading…'}</span>

/** What a retry ran again. */
export function askedFor({ jobs_requeued, jobs_failed, records_requeued, error_type }: IdlePeriod): string {
  const some = jobs_requeued! < jobs_failed! ? `${num(jobs_requeued!)} of ${num(jobs_failed!)} failed jobs` : 'all failed jobs'
  const jobs = error_type === null ? some : error_type === '' ? 'only jobs without an error type' : `only ${error_type}`
  return [jobs_requeued! > 0 && jobs, records_requeued! > 0 && plural(records_requeued!, 'failed record')].filter(Boolean).join(' and ')
}

/** The first run and each retry, with what it ran and how that ended. */
function Retries({ goes }: { goes: Go[] }) {
  return (
    <Card className="gap-1 pb-1" render={<section />} aria-labelledby="h-retries">
      <CardHeader>
        <CardTitle><h3 id="h-retries">Retries</h3></CardTitle>
        <CardDescription className="num">{goes.length === 2 ? 'retried once' : `retried ${goes.length - 1} times`}</CardDescription>
      </CardHeader>
      <CardContent>
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Run</TableHead>
              <TableHead>Started</TableHead>
              <TableHead className="text-right">Took</TableHead>
              <TableHead className="text-right">Jobs</TableHead>
              <TableHead className="text-right">Completed</TableHead>
              <TableHead className="text-right">Failed</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {goes.map((g, nth) => (
              <TableRow key={g.start}>
                <TableCell>
                  {nth === 0 ? 'First run' : `Retry ${nth}`}
                  <span className="dim block text-xs whitespace-normal wrap-anywhere">{[g.asked && askedFor(g.asked), g.stood.kind === 'cancelled' && 'cancelled'].filter(Boolean).join(', ')}</span>
                </TableCell>
                <TableCell className="num">{dayClock(new Date(g.start).toISOString())}</TableCell>
                <TableCell className="num text-right">{duration(g.end - g.start)}</TableCell>
                <TableCell className="num text-right">{num(g.jobs)}</TableCell>
                <TableCell className="num text-right">{num(g.completed)}</TableCell>
                <TableCell className={g.failed > 0 ? 'num text-right text-fail' : 'num text-right'}>{num(g.failed)}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </CardContent>
    </Card>
  )
}

/** The states its jobs are in. Until /stats is read, only those of the jobs that have ended are known. */
export const jobStates = (e: Execution) => JOB_STATES.filter((s) => e.jobs[s] > 0 && (e.stats_read || isOver(e.state) || ['completed', 'failed', 'deduplicated'].includes(s)))

export function RunOverview({ e, unread, errors, set, ask }: { e: Execution; unread: boolean; errors: ReturnType<typeof useErrorGroups>; set: SetSpot; ask: (what: Ask) => void }) {
  const pipeline = useStore((s) => s.pipelines.find((p) => p.name === e.pipeline_name))
  const parent = useStore((s) => s.executions.find((x) => x.execution_id === e.parent_execution_id))
  const clock = useNow(1000)
  const begun = startedAt(e)
  // This computer's clock may be behind the manager's: a run never starts in the future.
  const now = Math.max(clock, Date.parse(begun))
  const done = e.jobs.completed + e.jobs.failed + e.jobs.deduplicated
  const over = isOver(e.state)
  const goes = goesOf(e, now)
  const empty = noJobs(e)
  const end = finishAt(e, now)
  const unplanned = e.state === 'failed' && !e.plan_complete
  const waited = e.record_rate?.jobs_waited ?? 0
  const again = (label: string) =>
    pipeline && (
      <Button variant="outline" size="sm" onClick={() => ask({ kind: 'rerun' })}>
        {label}
      </Button>
    )
  return (
    <>
      {e.error_message && (
        <EndedAlert
          state={e.state}
          message={e.error_message}
          note={unplanned && 'The source position is not saved, so a plan cannot be continued.'}
          action={unplanned && again('Run again with the same params')}
        />
      )}
      {e.records_failed > 0 && (
        <Alert variant="warning">
          <CircleAlert aria-hidden="true" />
          <AlertDescription>
            <strong>{plural(e.records_failed, 'record')} failed.</strong> {e.records_failed === 1 ? 'Its job went on without it' : 'Their jobs went on without them'}. {e.state === 'paused' && 'Once the run is resumed, '}“Retry failed records” runs only{' '}
            {e.records_failed === 1 ? 'this one' : 'these'} again.
          </AlertDescription>
          <AlertAction>
            <Button variant="outline" size="sm" onClick={() => set({ view: 'errors' })}>
              See {e.records_failed === 1 ? 'it' : 'them'}
            </Button>
          </AlertAction>
        </Alert>
      )}
      {empty === 'none' && <NoJobsCallout state={e.state} action={over && again('Change parameters and run again')} />}
      {e.state === 'paused' && !empty && (
        <Alert variant="warning">
          <Pause size={16} aria-hidden="true" />
          <AlertDescription>
            <strong>Paused.</strong> {!e.stats_read ? 'Unfinished jobs wait' : e.jobs.pending === 1 ? '1 job waits' : `${num(e.jobs.pending)} jobs wait`} as pending. Resume starts a new dispatch loop; nothing is lost.
          </AlertDescription>
        </Alert>
      )}

      <Card render={<section />} aria-labelledby="h-jobs-state" data-guide="job-states">
        <CardHeader>
          <CardTitle><h3 id="h-jobs-state">Jobs</h3></CardTitle>
          <CardDescription className="num">
            {empty === 'none' ? (
              'none created · plan complete'
            ) : (
              <>
                {e.total_jobs > 0 && (
                  <>
                    <Flap value={num(done)} /> of {num(e.total_jobs)} finished ·{' '}
                  </>
                )}
                {e.plan_complete ? 'plan complete' : over ? 'plan incomplete' : 'planning…'}
              </>
            )}
          </CardDescription>
          <CardAction>
            <Button variant="ghost" size="sm" onClick={() => set({ view: 'jobs' })}>
              See jobs <ChevronRight />
            </Button>
          </CardAction>
        </CardHeader>
        <CardContent className="grid gap-4">
          <JobFlow e={e} large />
          <ul className="run-states" aria-label="Jobs by state">
            {jobStates(e).map((s) => (
              <li key={s}>
                <button type="button" onClick={() => set(onlyJobs(s))}>
                  <i className={`seg-${s}`} aria-hidden="true" />
                  {stateLabel(s)} <b className={s === 'failed' ? 'num text-fail' : 'num'}>{num(e.jobs[s])}</b>
                </button>
              </li>
            ))}
          </ul>
          {!over && e.stats_read && <Capacity used={e.in_flight} max={e.max_in_flight} />}
          {canChangeLimits(e) && (
            <div className="flex flex-wrap items-center gap-3 text-xs">
              <span className="dim">Rate limits</span>
              <span className="num">{e.rate_limit || e.record_rate_limit ? [e.rate_limit && limitText(e.rate_limit, 'jobs'), e.record_rate_limit && limitText(e.record_rate_limit, 'records')].filter(Boolean).join(' · ') : e.plan_complete ? 'None' : 'None so far'}</span>
              <span className="ml-auto">
                <ChangeLimits e={e} />
              </span>
            </div>
          )}
          {!over && e.checkpoints_total > 1 && (
            <div className="flex items-center gap-3">
              <span className="dim text-xs">Checkpoints</span>
              <div className="checkpoints" role="img" aria-label={`${e.checkpoints_done} of ${e.checkpoints_total} checkpoints done`}>
                {Array.from({ length: Math.min(e.checkpoints_total, CHECKPOINTS_SHOWN) }, (_, i) => (
                  <i key={i} className={i < e.checkpoints_done ? 'done' : i === e.checkpoints_done ? 'now' : undefined} />
                ))}
              </div>
              <span className="dim num text-xs">
                {num(e.checkpoints_done)} of {num(e.checkpoints_total)}
              </span>
            </div>
          )}
          {(e.records_skipped > 0 || e.records_deduplicated > 0) && (
            <p className="dim num text-xs">
              {[e.records_skipped > 0 && `${num(e.records_skipped)} ${records(e.records_skipped)} skipped by its steps`, e.records_deduplicated > 0 && `${num(e.records_deduplicated)} ${records(e.records_deduplicated)} already sent before`].filter(Boolean).join(' · ')}
            </p>
          )}
          {waited > 0 && (
            <p className="dim num text-xs">
              {num(waited)} {waited === 1 ? 'job' : 'jobs'} waited for the record rate limit, {duration(e.record_rate!.wait_seconds * 1000)} in all
            </p>
          )}
          {e.jobs_retry_scheduled > 0 && <p className="dim num text-xs">{plural(e.jobs_retry_scheduled, 'retry', 'retries')} scheduled by job_retry</p>}
        </CardContent>
      </Card>

      <dl className="pipeline-facts">
        <Fact name="Started" value={dayClock(begun)} note={ago(begun, now)} />
        <Fact
          name={e.completed_at ? 'Took' : 'Running for'}
          value={e.state === 'pending' ? '—' : duration(lengthOf(e, now))}
          note={end === null ? (e.mode ?? '') : `done at about ${at(end)}${end - now > DAY ? `, ${ago(new Date(end).toISOString(), now)}` : ''}`}
        />
        <Fact name="Records in" value={e.records_known ? short(e.records_in) : '—'} note={`from ${pipeline?.source.type ?? 'the source'}`} />
        <Fact name="Records out" value={e.records_known ? short(e.records_out) : '—'} note={`to ${pipeline?.destination.type ?? 'the destination'}`} />
      </dl>

      {goes.length > 0 && <Retries goes={goes} />}

      {e.jobs.failed > 0 && errors.groups?.length !== 0 && (
        <Card className="gap-1 pb-1" render={<section />} aria-labelledby="h-errors">
          <CardHeader>
            <CardTitle><h3 id="h-errors">Errors</h3></CardTitle>
            <CardDescription className="num">{plural(e.jobs.failed, 'failed job')}</CardDescription>
            <CardAction>
              <Button variant="ghost" size="sm" onClick={() => set({ view: 'errors' })}>
                All errors <ChevronRight />
              </Button>
            </CardAction>
          </CardHeader>
          {errors.groups === null && (
            <CardContent className="pb-3 text-sm">
              <UnreadValue failed={errors.failed} />
            </CardContent>
          )}
          <ul className="err-list">
            {errors.groups?.slice(0, ERRORS_SHOWN).map((r) => (
              <li key={`${r.error_type}:${r.message}`} className="p-0!">
                <button type="button" onClick={() => set(onlyJobs('failed', r.retry_type))}>
                  <span className="error-type">
                    <i aria-hidden="true" />
                    {r.error_type}
                  </span>
                  <span className="num flex items-center gap-1 text-link">
                    {plural(r.count, 'job')} <ChevronRight size={14} aria-hidden="true" />
                  </span>
                  <span className="sub mono">{r.message}</span>
                </button>
              </li>
            ))}
          </ul>
        </Card>
      )}

      <Card render={<section />} aria-labelledby="h-about">
        <CardHeader>
          <CardTitle><h3 id="h-about">Started with</h3></CardTitle>
        </CardHeader>
        <CardContent>
          <dl className="kv">
            <dt>Pipeline</dt>
            <dd>
              <Link to={`/pipelines/${e.pipeline_name}`}>{e.pipeline_name}</Link>
            </dd>
            <dt>Trigger</dt>
            <dd>
              {[triggerLabel(e.triggered_by), scheduleOf(e.execution_id)].filter(Boolean).join(' · ')}
              {e.parent_execution_id && (
                <>
                  {' of '}
                  <RunLink id={e.parent_execution_id}>
                    {parent && `${parent.pipeline_name} · `}
                    {shortId(e.parent_execution_id)}
                  </RunLink>
                </>
              )}
            </dd>
            {e.reason && (
              <>
                <dt>Reason</dt>
                <dd className="whitespace-pre-wrap">{e.reason}</dd>
              </>
            )}
            <dt>Parameters</dt>
            <dd>
              {e.stats_read ? <ParamTags params={e.runtime_params} /> : <UnreadValue failed={unread} />}
            </dd>
          </dl>
        </CardContent>
      </Card>
    </>
  )
}
