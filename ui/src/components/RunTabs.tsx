// The other tabs of a run's panel, and the panel of one of its jobs.
import { ArrowRight, ChevronLeft, ChevronRight, RotateCcw } from 'lucide-react'
import * as live from '../api/live'
import { jobTotal, mockFindJob, useJobs, useStore, type useErrorGroups } from '../api/store'
import { JOB_STATES, type Execution, type Job } from '../api/types'
import { useHistory } from '../api/useHistory'
import { useAddressParams } from '../lib/addressParams'
import { neverRetried } from '../lib/errorTypes'
import { stringify } from '../lib/exactJson'
import { ago, duration, fullTime, num, plural, short, shortId } from '../lib/format'
import { limitText } from '../lib/limits'
import { noJobs, type NoJobs } from '../lib/noJobs'
import { endHook } from '../lib/pipelines'
import { viewOf } from '../lib/runAddress'
import { isJobOver } from '../lib/states'
import { Empty, Skeleton, StateBadge, stateLabel, useNow } from './bits'
import { Segmented } from './controls'
import { canChangeLimits, ChangeLimits } from './ChangeLimits'
import type { SetSpot } from './ExecutionPanel'
import { JobDetail } from './JobDetail'
import { JobLogs } from './levels'
import { Drawer } from './overlays'
import type { Ask } from './RunActions'
import { RunLink } from './RunLink'
import { jobStates, Unread, UnreadValue } from './RunOverview'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardAction, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'

const JOB_PAGE = 20

const NO_JOBS: Record<NoJobs, { title: string; text: string }> = {
  planning: {
    title: 'No jobs planned yet',
    text: 'The manager is running the source to plan this execution. Jobs appear here as they are saved.',
  },
  none: { title: 'This run has no jobs', text: 'The source had nothing to process, so planning created none.' },
  unplanned: { title: 'Planning did not finish', text: 'The run ended before all its jobs were created, and none was saved.' },
}

/** The page of jobs the address asks for, or the last one there is by now. Read only while the list
 * or a job of it is on the screen. */
export function useJobPage(e: Execution) {
  const [params] = useAddressParams()
  const filter = JOB_STATES.find((s) => s === params.get('jobs')) ?? 'all'
  const shown = viewOf(params) === 'jobs' || params.has('job')
  const pages = Math.max(1, Math.ceil(jobTotal(e, filter) / JOB_PAGE))
  const page = Math.min(pages, Math.max(1, Math.trunc(Number(params.get('jp'))) || 1))
  return { filter, page, pages, ...useJobs(shown ? e : undefined, filter, (page - 1) * JOB_PAGE, JOB_PAGE) }
}

type JobPage = ReturnType<typeof useJobPage>

export function JobsTab({ e, read, unread, set }: { e: Execution; read: JobPage; unread: boolean; set: SetSpot }) {
  const { filter, page, pages, jobs, total, loading, error, again } = read
  const empty = noJobs(e)
  return (
    <Card className="gap-0 py-0" render={<section />} aria-label="Jobs">
      <div className="filters">
        <Segmented
          aria-label="Job state"
          value={filter}
          onChange={(v) => set({ jobs: v === 'all' ? null : v, jp: null })}
          choices={[
            { value: 'all', label: 'All', count: e.stats_read || e.plan_complete ? short(e.total_jobs) : undefined },
            ...jobStates(e).map((s) => ({ value: s, label: stateLabel(s), count: short(e.jobs[s]) })),
          ]}
        />
      </div>
      {total === 0 && !e.stats_read && empty !== 'none' ? (
        <Unread failed={unread} />
      ) : total === 0 ? (
        <Empty title={empty ? NO_JOBS[empty].title : `No ${filter} jobs`}>{empty ? NO_JOBS[empty].text : 'Pick another state above.'}</Empty>
      ) : loading ? (
        <Skeleton rows={6} />
      ) : error ? (
        <Empty title="The jobs could not be read">
          {error}{' '}
          <Button variant="outline" size="sm" onClick={again}>
            Try again
          </Button>
        </Empty>
      ) : (
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead scope="col">Job</TableHead>
              <TableHead scope="col">State</TableHead>
              <TableHead scope="col" className="text-right">
                Records
              </TableHead>
              <TableHead scope="col" className="text-right">
                Took
              </TableHead>
              <TableHead scope="col">Error</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {jobs.map((j) => (
              <TableRow key={j.job_id} className="cursor-pointer" onClick={() => set({ job: j.job_id })}>
                <TableCell>
                  <button
                    className="copy primary-cell mono"
                    onClick={(ev) => {
                      ev.stopPropagation()
                      set({ job: j.job_id })
                    }}
                  >
                    {shortId(j.job_id)}
                  </button>
                  <span className="sub num">batch {j.batch_number}</span>
                </TableCell>
                <TableCell>
                  <StateBadge state={j.state} />
                </TableCell>
                <TableCell className="num text-right">{j.stats.records_fetched ? `${num(j.stats.records_fetched)} → ${num(j.stats.records_sent)}` : '—'}</TableCell>
                <TableCell className="num text-right">{j.duration_ms ? duration(j.duration_ms) : j.state === 'running' ? 'running' : '—'}</TableCell>
                <TableCell>
                  {j.error_type ? (
                    <span className="font-semibold text-fail">{j.error_type}</span>
                  ) : (j.stats.records_failed ?? 0) > 0 ? (
                    <span className="num text-fail">{plural(j.stats.records_failed ?? 0, 'record')} failed</span>
                  ) : j.stats.records_skipped > 0 ? (
                    <span className="dim num">{num(j.stats.records_skipped)} skipped</span>
                  ) : null}
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      )}
      <div className="table-foot">
        <span className="num">{total === 0 ? '' : `${num((page - 1) * JOB_PAGE + 1)}–${num(Math.min(page * JOB_PAGE, total))} of ${num(total)} · oldest first`}</span>
        <div className="right">
          <Button variant="outline" size="icon-sm" aria-label="Previous page" disabled={page <= 1} onClick={() => set({ jp: String(page - 1) })}>
            <ChevronLeft />
          </Button>
          <span className="num">
            Page {num(page)} of {num(pages)}
          </span>
          <Button variant="outline" size="icon-sm" aria-label="Next page" disabled={page >= pages} onClick={() => set({ jp: String(page + 1) })}>
            <ChevronRight />
          </Button>
        </div>
      </div>
    </Card>
  )
}

export function ErrorsTab({ e, errors, ask, set }: { e: Execution; errors: ReturnType<typeof useErrorGroups>; ask: (what: Ask) => void; set: SetSpot }) {
  const now = useNow(1000)
  if (errors.failed) {
    return (
      <Empty title="The errors could not be read">
        <Button variant="outline" size="sm" onClick={errors.again}>
          Try again
        </Button>
      </Empty>
    )
  }
  if (errors.groups === null) return <Unread failed={false} />
  if (errors.groups.length === 0) {
    return <Empty title="No failed jobs">Every job of this execution that finished, finished without an error.</Empty>
  }
  return errors.groups.map((g) => (
    <Card key={`${g.error_type}:${g.message}`} render={<section />} aria-label={g.error_type}>
      <CardHeader>
        <CardTitle className="error-type">
          <i aria-hidden="true" />
          <h3>{g.error_type}</h3>
          {neverRetried(g.error_type) && <Badge variant="secondary">never retried by job_retry</Badge>}
        </CardTitle>
        <CardDescription className="num">
          <b className="text-fail">{num(g.count)}</b> {g.count === 1 ? 'job' : 'jobs'} · first {ago(g.first_seen, now)} · last {ago(g.last_seen, now)}
        </CardDescription>
      </CardHeader>
      <CardContent className="grid gap-3">
        <p className="error-msg">{g.message}</p>
        <div className="flex gap-2">
          {e.state !== 'paused' && (
            <Button variant="outline" size="sm" onClick={() => ask({ kind: 'retry', type: g.retry_type })}>
              <RotateCcw /> Retry these {num(g.count)}
            </Button>
          )}
          {g.sample_job_id && (
            <Button variant="ghost" size="sm" onClick={() => set({ job: g.sample_job_id })}>
              Open a sample job <ArrowRight />
            </Button>
          )}
          <Button variant="ghost" size="sm" onClick={() => set({ view: 'jobs', jobs: 'failed', jp: null })}>
            List failed jobs
          </Button>
        </div>
      </CardContent>
    </Card>
  ))
}

/** Every run its jobs asked for; /stats lists only the first of them. */
export const childTotal = (e: Execution) => Object.values(e.child_counts).reduce((a, b) => a + b, 0)

export function ChildrenTab({ e, unread }: { e: Execution; unread: boolean }) {
  const parent = useStore((s) => s.executions.find((x) => x.execution_id === e.parent_execution_id))
  const total = childTotal(e)
  const failed = e.child_counts.failed ?? 0
  if (!e.parent_execution_id && !e.stats_read) return <Unread failed={unread} />
  if (!e.parent_execution_id && total === 0) {
    return (
      <Empty title="No child pipelines">
        A job starts one with <span className="mono">start_pipeline()</span> or a <span className="mono">pipeline_destination</span>. Children
        are started by the manager once the job that asked completes.
      </Empty>
    )
  }
  return (
    <Card className="gap-0 py-0" render={<section />} aria-label="Child runs">
      <div className="lineage">
        {e.parent_execution_id && (
          <div className="lineage-node">
            <span className="rail-line" aria-hidden="true" />
            <div>
              <RunLink id={e.parent_execution_id} className="primary-cell font-semibold">
                {parent?.pipeline_name ?? shortId(e.parent_execution_id)}
              </RunLink>
              <div className="dim text-xs">Parent · depth {e.depth - 1}</div>
            </div>
            {parent && <StateBadge state={parent.state} />}
          </div>
        )}
        <div className="lineage-node self" style={{ paddingLeft: e.parent_execution_id ? 40 : undefined }}>
          <span className="rail-line" aria-hidden="true" />
          <div>
            <b>{e.pipeline_name}</b>
            <div className="dim text-xs">This execution · depth {e.depth}</div>
          </div>
          <StateBadge state={e.state} />
        </div>
        {e.children.map((c) => (
          <div key={c.execution_id} className="lineage-node" style={{ paddingLeft: e.parent_execution_id ? 64 : 40 }}>
            <span className="rail-line" aria-hidden="true" />
            <div>
              {c.status === 'started' ? (
                <RunLink id={c.execution_id} className="primary-cell font-semibold">
                  {c.pipeline_name}
                </RunLink>
              ) : (
                <b>{c.pipeline_name}</b>
              )}
              <div className="dim num text-xs">
                {c.records === null ? 'parameters only' : `${plural(c.records, 'record')} pushed`} · depth {c.depth} · <span className="mono">{shortId(c.execution_id)}</span>
                {c.status === 'pending' && ' · waiting for the start poller'}
                {c.status === 'failed' && ` · could not start: ${c.error ?? 'no reason was kept'}`}
              </div>
            </div>
            {c.state ? <StateBadge state={c.state} /> : <Badge variant={c.status === 'failed' ? 'destructive' : 'outline'}>{c.status === 'failed' ? 'Start failed' : 'Not started'}</Badge>}
          </div>
        ))}
      </div>
      {!e.stats_read && <Unread failed={unread} />}
      {(total > e.children.length || failed > 0) && (
        <div className="table-foot">
          <span className="num">
            {[
              total > e.children.length ? `The first ${num(e.children.length)} of ${num(total)} child runs are listed` : `${num(total)} child runs`,
              failed > 0 && `${num(failed)} could not start`,
            ]
              .filter(Boolean)
              .join(' · ')}
          </span>
        </div>
      )}
    </Card>
  )
}

export function ConfigurationTab({ e, unread }: { e: Execution; unread: boolean }) {
  return (
    <>
      <Card render={<section />} aria-labelledby="h-params">
        <CardHeader>
          <CardTitle><h3 id="h-params">Runtime parameters</h3></CardTitle>
          <CardDescription>credentials are masked; a push run shows how many records, not the records</CardDescription>
        </CardHeader>
        <CardContent>
          {e.stats_read ? <pre className="code">{stringify(e.runtime_params, 2)}</pre> : <UnreadValue failed={unread} />}
        </CardContent>
      </Card>
      <Card render={<section />} aria-labelledby="h-plan">
        <CardHeader>
          <CardTitle><h3 id="h-plan">Plan and limits</h3></CardTitle>
          {canChangeLimits(e) && (
            <CardAction>
              <ChangeLimits e={e} />
            </CardAction>
          )}
        </CardHeader>
        <CardContent>
          <dl className="kv">
            <dt>Mode</dt>
            <dd>{e.mode === null ? 'Not recorded' : e.mode === 'distributed' ? 'Distributed (Kafka + workers)' : 'Local (in-process)'}</dd>
            <dt>Job rate limit</dt>
            <dd className="num">{limitText(e.rate_limit, 'jobs')}</dd>
            <dt>Record rate limit</dt>
            <dd className="num">{limitText(e.record_rate_limit, 'records')}</dd>
            <dt>In-flight window</dt>
            <dd className="num">{e.stats_read ? plural(e.max_in_flight, 'job') : <UnreadValue failed={unread} />}</dd>
            <dt>Total jobs</dt>
            <dd className="num">{e.stats_read || e.plan_complete ? num(e.total_jobs) : <UnreadValue failed={unread} />}</dd>
            <dt>Plan complete</dt>
            <dd>{e.plan_complete ? 'Yes' : 'No'}</dd>
            <dt>Checkpoints</dt>
            <dd className="num">
              {e.stats_read ? `${num(e.checkpoints_done)} of ${num(e.checkpoints_total)}` : <UnreadValue failed={unread} />}
            </dd>
          </dl>
        </CardContent>
      </Card>
    </>
  )
}

/** The manager marks every ended run's hooks as fired, whether or not there was one to call. */
export function TimelineTab({ e }: { e: Execution }) {
  // null: the pipeline is no longer registered, so nothing says.
  const defined = useStore((s) => s.pipelines.find((p) => p.name === e.pipeline_name)?.end_hooks ?? null)
  const called = endHook(e.state)
  const none = defined === null ? false : defined.length === 0 || (e.completed_at !== null && !defined.includes(called))
  const hooks = none ? null : e.hooks
  const events: { at: string | null; text: string; tone?: 'fail' | 'warn' }[] = [
    { at: e.created_at, text: `Execution created (${e.triggered_by === 'api' ? 'POST /run' : e.triggered_by})` },
    { at: e.started_at, text: 'Planning started: source split into jobs' },
    ...(e.plan_complete ? [{ at: e.started_at, text: e.total_jobs === 0 ? 'Plan complete: no jobs' : `Plan complete: ${plural(e.total_jobs, 'job')}${e.stats_read ? ` in ${plural(e.checkpoints_total, 'checkpoint')}` : ''}` }] : []),
    ...(e.state === 'paused' ? [{ at: null, text: 'Paused by operator', tone: 'warn' as const }] : []),
    ...(e.completed_at ? [{ at: e.completed_at, text: `Execution ${e.state}`, tone: e.state === 'failed' ? ('fail' as const) : undefined }] : []),
    ...(hooks?.fired_at ? [{ at: hooks.fired_at, text: `${called} fired` }] : []),
    ...(hooks?.finished_at
      ? [{ at: hooks.finished_at, text: hooks.error ? `Hook failed: ${hooks.error}` : 'Hook finished', tone: hooks.error ? ('fail' as const) : undefined }]
      : []),
  ]
  return (
    <>
      <Card render={<section />} aria-labelledby="h-timeline">
        <CardHeader>
          <CardTitle><h3 id="h-timeline">Timeline</h3></CardTitle>
        </CardHeader>
        <CardContent>
          <ol className="run-events">
            {events.map((ev) => (
              <li key={ev.text} data-tone={ev.tone}>
                <span className="num">{ev.at ? fullTime(ev.at) : '—'}</span>
                <span>{ev.text}</span>
              </li>
            ))}
          </ol>
        </CardContent>
      </Card>
      <Card render={<section />} aria-labelledby="h-hook">
        <CardHeader>
          <CardTitle><h3 id="h-hook">End hook</h3></CardTitle>
        </CardHeader>
        <CardContent>
          {hooks ? (
            <dl className="kv">
              <dt>Fired</dt>
              <dd className="num">{fullTime(hooks.fired_at)}</dd>
              <dt>Finished</dt>
              <dd className="num">{fullTime(hooks.finished_at)}</dd>
              <dt>Result</dt>
              <dd>{hooks.error ? <span className="text-fail">{hooks.error}</span> : 'Returned normally'}</dd>
            </dl>
          ) : (
            <p className="dim">
              {none
                ? `This pipeline defines no ${defined?.length ? called : 'on_execution_*'} hook.`
                : 'Hooks run once, when the execution ends. A hook error never changes the execution’s state.'}
            </p>
          )}
        </CardContent>
      </Card>
    </>
  )
}

/** One job, over its run's panel. */
export function JobPanel({ e, page, set }: { e: Execution; page: JobPage; set: SetSpot }) {
  const [params] = useAddressParams()
  const id = params.get('job')
  const onPage = page.jobs.find((j) => j.job_id === id)
  // A job of another page or filter (a sample, a link): read on its own, again while it runs.
  const elsewhere = useHistory<Job | null>(
    `job ${e.execution_id} ${id}`,
    () => live.read.job(e.execution_id, id ?? ''),
    () => (id ? mockFindJob(e, id) : null),
    id !== null && !page.loading && !onPage,
    (j) => (j && !isJobOver(j.state) ? 3000 : null),
  )
  const job = onPage ?? elsewhere.data
  return (
    <Drawer
      open={id !== null}
      onClose={() => set({ job: null })}
      title={id ? <span>Job <span className="mono">{shortId(id)}</span></span> : ''}
      copy={id ?? undefined}
      sub={job ? `${e.pipeline_name} · batch ${job.batch_number}` : undefined}
      actions={
        job && (
          <JobLogs
            executionId={job.execution_id}
            jobId={job.job_id}
            from={job.created_at}
            to={isJobOver(job.state) ? job.updated_at : null}
          />
        )
      }
    >
      {job ? (
        <JobDetail key={job.job_id} runs={[job]} pipelineName={e.pipeline_name} />
      ) : elsewhere.loading || page.loading ? (
        <Skeleton rows={6} />
      ) : (
        <Empty title="The job could not be read">{elsewhere.error ?? `This execution has no job ${id}.`}</Empty>
      )}
    </Drawer>
  )
}
