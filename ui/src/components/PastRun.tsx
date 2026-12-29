// A run Postgres no longer holds (purged after its retention), in the same panel, read from
// ClickHouse history: `GET /analytics/executions/{id}` and its jobs, one row per finished attempt.
// Nothing here changes the run: retry and the other actions need the Postgres rows.
import { useState } from 'react'
import { Link } from 'react-router-dom'
import { ChevronRight, History } from 'lucide-react'
import { call } from '../api/client'
import type { Answers } from '../api/schema'
import { jobAttempts } from '../api/history'
import { useHistory } from '../api/useHistory'
import { useAddressParams } from '../lib/addressParams'
import { ago, dayClock, duration, fullTime, num, short, shortId, triggerLabel } from '../lib/format'
import { viewOf } from '../lib/runAddress'
import { lengthOf, startedAt } from '../lib/timeline'
import { Empty, NoJobsCallout, Skeleton, useNow } from './bits'
import { Pick } from './controls'
import type { SetSpot } from './ExecutionPanel'
import { JobDetail } from './JobDetail'
import { JobLogs, SyncedAgo } from './levels'
import { Drawer } from './overlays'
import { RunLink } from './RunLink'
import { EndedAlert, Fact } from './RunOverview'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardAction, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'

const PAGE = 25
const OUTCOMES = ['all', 'completed', 'failed', 'deduplicated', 'skipped', 'cancelled']

type Run = Answers['GET /analytics/executions/{execution_id}']

export function PastRun({ run, set }: { run: Run; set: SetSpot }) {
  const [params] = useAddressParams()
  const e = run.execution
  // The address may come from the run as it was in Postgres: with a tab for its errors, and with
  // states that no job of the history is in, or several, where the history is asked for one.
  const asked = viewOf(params)
  const view = asked === 'jobs' || asked === 'errors' ? 'jobs' : 'overview'
  const states = (params.get('jstate') ?? '').split(',')
  const picked = OUTCOMES.filter((o) => states.includes(o))
  const outcome = asked === 'errors' ? 'failed' : picked.length === 1 ? picked[0] : 'all'
  return (
    <>
      <Tabs value={view} onValueChange={(v: 'overview' | 'jobs') => set({ view: v })} className="gap-5">
        <TabsList variant="line" aria-label="Execution details" className="pipeline-tabs w-full *:px-2 justify-start px-0">
          <TabsTrigger value="overview">Overview</TabsTrigger>
          <TabsTrigger value="jobs">
            Jobs {jobsOf(run) > 0 && <Badge variant="secondary">{short(jobsOf(run))}</Badge>}
          </TabsTrigger>
        </TabsList>
        <TabsContent value="overview" className="grid gap-5">
          <Overview run={run} set={set} />
        </TabsContent>
        <TabsContent value="jobs" className="grid gap-5">
          <Jobs key={outcome} id={e.execution_id} outcome={outcome} set={set} />
        </TabsContent>
      </Tabs>
      <PastJob id={e.execution_id} pipelineName={e.pipeline_name} set={set} />
    </>
  )
}

/** A run whose planning failed has jobs, but its total was never written. */
const jobsOf = (run: Run) => Math.max(run.execution.total_jobs ?? 0, Object.values(run.jobs_by_outcome).reduce((a, b) => a + b, 0))

function Overview({ run, set }: { run: Run; set: SetSpot }) {
  const { execution: e, jobs_by_outcome: byOutcome, durations, slowest_jobs: slowest, failures } = run
  const begun = startedAt(e)
  const now = useNow(1000)
  // A run only completes on a whole plan: this one's held no job.
  const none = e.state === 'completed' && !e.total_jobs
  // A cancelled job took no time: it never ran.
  const slow = slowest.find((j) => j.outcome !== 'cancelled')
  return (
    <>
      <Alert variant="warning" role="note">
        <History size={16} aria-hidden="true" />
        <AlertDescription>
          <strong>Shown from history.</strong> Postgres no longer holds this run, so it cannot be retried or changed. <SyncedAgo />
        </AlertDescription>
      </Alert>
      {none && <NoJobsCallout state={e.state} />}
      {e.error_message && <EndedAlert state={e.state} message={e.error_message} />}

      <Card render={<section />} aria-labelledby="h-past-jobs">
        <CardHeader>
          <CardTitle><h3 id="h-past-jobs">Jobs</h3></CardTitle>
          <CardDescription className="num">{none ? 'none created' : `${num(jobsOf(run))} in all`}</CardDescription>
          <CardAction>
            <Button variant="ghost" size="sm" onClick={() => set({ view: 'jobs' })}>
              See jobs <ChevronRight />
            </Button>
          </CardAction>
        </CardHeader>
        <CardContent className="grid gap-4">
          <ul className="run-states" aria-label="Jobs by outcome">
            {Object.entries(byOutcome).map(([o, n]) => (
              <li key={o}>
                <button type="button" onClick={() => set({ view: 'jobs', jstate: o })}>
                  <i className={o === 'skipped' ? 'seg-pending' : `seg-${o}`} aria-hidden="true" />
                  <span className="capitalize">{o}</span> <b className={o === 'failed' ? 'num text-fail' : 'num'}>{num(n)}</b>
                </button>
              </li>
            ))}
          </ul>
          <dl className="kv">
            <dt>Failed attempts</dt>
            <dd className="num">{num(failures)}, retried ones too</dd>
            <dt>A job took</dt>
            <dd className="num">
              {durations.p50_ms === null ? 'No job finished' : `${duration(durations.p50_ms)} (median) · p99 ${duration(durations.p99_ms ?? 0)} · longest ${duration(durations.max_ms ?? 0)}`}
            </dd>
            {(e.records_skipped ?? 0) > 0 && (
              <>
                <dt>Skipped records</dt>
                <dd className="num">{num(e.records_skipped ?? 0)}</dd>
              </>
            )}
            {slow && (
              <>
                <dt>Slowest job</dt>
                <dd>
                  <RunLink id={e.execution_id} spot={{ job: slow.job_id }} className="mono">
                    {shortId(slow.job_id)}
                  </RunLink>
                </dd>
              </>
            )}
          </dl>
        </CardContent>
      </Card>

      <dl className="pipeline-facts">
        <Fact name="Started" value={dayClock(begun)} note={ago(begun, now)} />
        <Fact name="Took" value={e.completed_at ? duration(lengthOf(e, now)) : '—'} note={e.mode ?? ''} />
        <Fact name="Records in" value={short(e.records_in ?? 0)} note="from the source" />
        <Fact name="Records out" value={short(e.records_out ?? 0)} note="to the destination" />
      </dl>

      <Card render={<section />} aria-labelledby="h-past-about">
        <CardHeader>
          <CardTitle><h3 id="h-past-about">Started with</h3></CardTitle>
        </CardHeader>
        <CardContent>
          <dl className="kv">
            <dt>Pipeline</dt>
            <dd>
              <Link to={`/pipelines/${e.pipeline_name}`}>{e.pipeline_name}</Link>
            </dd>
            <dt>Trigger</dt>
            <dd>{triggerLabel(e.triggered_by ?? null)}</dd>
          </dl>
        </CardContent>
      </Card>
    </>
  )
}

function Jobs({ id, outcome, set }: { id: string; outcome: string; set: SetSpot }) {
  // The cursors that led here, newest page first in time: [] is the first page.
  const [cursors, setCursors] = useState<string[]>([])
  const cursor = cursors.at(-1) ?? null
  const jobs = useHistory(
    `jobs ${id} ${outcome} ${cursor}`,
    () => call('GET /analytics/executions/{execution_id}/jobs', { execution_id: id }, { query: { outcome: outcome === 'all' ? null : outcome, cursor, limit: PAGE } }),
    () => null,
  )
  const next = jobs.data?.next_cursor
  return (
    <Card className="pb-0" render={<section />} aria-labelledby="h-hist-jobs">
      <CardHeader>
        <CardTitle><h3 id="h-hist-jobs">Jobs</h3></CardTitle>
        <CardDescription>one row per finished attempt, newest first</CardDescription>
        <CardAction>
          <Pick
            label="Outcome"
            value={outcome}
            onChange={(v) => set({ view: 'jobs', jstate: v === 'all' ? null : v })}
            options={OUTCOMES.map((o) => ({ value: o, label: o === 'all' ? 'Every outcome' : o }))}
          />
        </CardAction>
      </CardHeader>
      {jobs.error ? (
        <Empty title="The jobs could not be read">{jobs.error}</Empty>
      ) : !jobs.data ? (
        <Skeleton rows={5} />
      ) : jobs.data.jobs.length === 0 ? (
        <p className="empty">No {outcome === 'all' ? '' : `${outcome} `}job in the history of this run.</p>
      ) : (
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead scope="col">Job</TableHead>
              <TableHead scope="col">Outcome</TableHead>
              <TableHead scope="col" className="text-right">
                Records out
              </TableHead>
              <TableHead scope="col" className="text-right">
                Took
              </TableHead>
              <TableHead scope="col">Error</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {jobs.data.jobs.map((j) => (
              <TableRow key={`${j.job_id} ${j.completed_at}`} className="cursor-pointer" onClick={() => set({ job: j.job_id })}>
                <TableCell>
                  <button
                    className="copy primary-cell mono"
                    onClick={(ev) => {
                      ev.stopPropagation()
                      set({ job: j.job_id })
                    }}
                    aria-label={`Open job ${shortId(j.job_id)}`}
                  >
                    {shortId(j.job_id)}
                  </button>
                  <span className="sub num">{fullTime(j.completed_at)}</span>
                </TableCell>
                <TableCell>
                  {j.outcome}
                  {j.retry_count > 0 && <span className="sub">retry {j.retry_count}</span>}
                </TableCell>
                <TableCell className="num text-right">{num(j.records_output)}</TableCell>
                <TableCell className="num text-right">{duration(j.duration_ms)}</TableCell>
                <TableCell className="whitespace-normal">
                  {j.error_type ? (
                    <>
                      <span className="font-semibold text-fail">{j.error_type}</span>
                      <span className="sub mono">{j.error_message}</span>
                    </>
                  ) : (
                    (j.skip_reason ?? j.error_message ?? <span className="dim">—</span>)
                  )}
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      )}
      <div className="table-foot -mt-4">
        <div className="right">
          <Button variant="outline" size="sm" disabled={cursors.length === 0} onClick={() => setCursors((c) => c.slice(0, -1))}>
            Newer
          </Button>
          <Button variant="outline" size="sm" disabled={!next} onClick={() => next && setCursors((c) => [...c, next])}>
            Older
          </Button>
        </div>
      </div>
    </Card>
  )
}

function PastJob({ id, pipelineName, set }: { id: string; pipelineName: string; set: SetSpot }) {
  const [params] = useAddressParams()
  const jobId = params.get('job')
  // Every finished attempt of the open job, newest first.
  const read = useHistory(`job ${jobId}`, () => jobAttempts(jobId ?? '', id), () => [], jobId !== null)
  const attempts = read.data ?? []
  return (
    <Drawer
      open={jobId !== null}
      onClose={() => set({ job: null })}
      title={jobId ? <span>Job <span className="mono">{shortId(jobId)}</span></span> : ''}
      copy={jobId ?? undefined}
      sub={`${pipelineName} · from history`}
      actions={attempts.length > 0 && <JobLogs executionId={id} jobId={attempts[0].job_id} from={attempts.at(-1)!.created_at} to={attempts[0].updated_at} />}
    >
      {read.error ? (
        <Empty title="The job could not be read">{read.error}</Empty>
      ) : attempts.length > 0 ? (
        <JobDetail key={jobId} runs={attempts} pipelineName={pipelineName} />
      ) : (
        <Skeleton rows={6} />
      )}
    </Drawer>
  )
}
