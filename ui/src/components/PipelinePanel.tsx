// A pipeline beside the list it was opened from: what it does, how it goes, its runs, schedules and settings.
import { useState, type ReactNode } from 'react'
import { Link, useLocation, useNavigate } from 'react-router-dom'
import { ArrowRight, CircleAlert, List, Pause } from 'lucide-react'
import { dailyRuns, skipReasons, slowestSteps } from '../api/analytics'
import { errorsExplorer } from '../api/errorsOfRuns'
import { rangeAllowed, rereadAfter, type RangeKey } from '../lib/range'
import * as historyRead from '../api/history'
import type { LastRuns } from '../api/lastRuns'
import type { PipelineHistory as Rates } from '../api/schema'
import { serverNow } from '../api/client'
import { useErrors, useExecutionPage, useMaxRangeDays, useStore } from '../api/store'
import { EVERY_RUN } from '../api/executionQuery'
import type { Execution, Pipeline } from '../api/types'
import { useHistory, type HistoryRead } from '../api/useHistory'
import { useAddressParams } from '../lib/addressParams'
import { stringify } from '../lib/exactJson'
import { ago, countdown, cronText, dayClock, duration, num, plural, rate, scheduleOf, stepModeLabel, triggerLabel } from '../lib/format'
import { limitText } from '../lib/limits'
import { lastRunState, nextSchedule, noRoute, type LastRun } from '../lib/pipelines'
import { endOf, lengthOf, startOf, startedAt } from '../lib/timeline'
import { CopyText, Empty, JobBars, JobsCell, Skeleton, StateBadge, TimeText } from './bits'
import { DayNotRead } from './DayNotRead'
import { ConnectorIcon, StepIcon } from './ConnectorIcon'
import { NeedsLevel, RangePicker, SyncedAgo, useLevel } from './levels'
import { LoadProblems } from './LoadProblems'
import { RunLink } from './RunLink'
import { runAddress } from '../lib/runAddress'
import { RunPipelineLink } from './RunPipelineLink'
import { ExecutionPanel } from './ExecutionPanel'
import { Fact } from './RunOverview'
import { Drawer } from './overlays'
import { PauseSchedule } from './PauseSchedule'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Badge } from '@/components/ui/badge'
import { Button, buttonVariants } from '@/components/ui/button'
import { Card, CardAction, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'

/** Its recent runs: the rates are over all of them. */
const RUNS_READ = 50
const SKIPS_SHOWN = 8
const ERRORS_SHOWN = 4

const TABS = ['overview', 'runs', 'performance', 'schedules', 'configuration']

/** What the list read, and its range: the panel over it reads none of it again, so the two agree. */
interface OfList {
  lastRuns: LastRuns
  past: HistoryRead<Map<string, Rates>>
  range: RangeKey
}

export function PipelinePanel({ name, onClose, ...list }: OfList & { name: string | undefined; onClose: () => void }) {
  const { pathname, search } = useLocation()
  const p = useStore((s) => s.pipelines.find((x) => x.name === name))
  const problems = useStore((s) => s.problems)
  const last = list.lastRuns.of.get(name ?? '')?.last
  return (
    <Drawer
      open={name !== undefined}
      onClose={onClose}
      title={p?.name ?? name ?? ''}
      sub={
        p && (
          <span className="mt-1 flex items-center gap-2">
            {last?.state && <StateBadge state={last.state} />}
            <span>{p.folder}</span>
            <span aria-hidden="true">·</span>
            <span>{p.kind === 'push' ? 'Records are pushed to it' : 'Pulls from its source'}</span>
          </span>
        )
      }
      actions={
        p && (
          <RunPipelineLink p={p} className={buttonVariants({ size: 'sm' })} state={{ back: pathname + search }} />
        )
      }
    >
      {p ? (
        <Body key={p.name} p={p} {...list} />
      ) : (
        <>
          <Empty title={`No pipeline named ${name}`}>{problems.length === 0 ? 'No file of the project registers it.' : 'It may be in one of the files that did not load.'}</Empty>
          <LoadProblems problems={problems} />
        </>
      )}
      {/* A run opened from here, on top. */}
      <ExecutionPanel />
    </Drawer>
  )
}

function Body({ p, lastRuns, past, range }: OfList & { p: Pipeline }) {
  const [params, change] = useAddressParams()
  const page = useExecutionPage({ ...EVERY_RUN, pipelines: [p.name] }, RUNS_READ)
  const tab = TABS.find((t) => t === params.get('tab')) ?? 'overview'
  const show = (to: string) => change((q) => (to === 'overview' ? q.delete('tab') : q.set('tab', to)))
  const paused = p.schedules.filter((s) => s.paused).length
  const last = lastRuns.of.get(p.name)?.last
  const none = lastRuns.known ? lastRuns.none : 'Not known'
  // When the last run was is known for longer than the run is kept.
  const noRuns = !last ? `${none}. Use Run to start one.` : last.kept ? 'Reading the runs' : `No run is kept any more: the last was ${ago(last.at, serverNow())}.`
  return (
    <Tabs value={tab} onValueChange={(v) => show(String(v))} className="gap-5">
      <TabsList variant="line" aria-label="Pipeline details" className="pipeline-tabs w-full justify-start px-0">
        <TabsTrigger value="overview">Overview</TabsTrigger>
        <TabsTrigger value="runs">Runs</TabsTrigger>
        <TabsTrigger value="performance">Performance</TabsTrigger>
        <TabsTrigger value="schedules">
          Schedules {p.schedules.length > 0 && <Badge variant="secondary">{p.schedules.length}</Badge>}
          {paused > 0 && <Pause className="text-warn" aria-label={`${paused} paused`} />}
        </TabsTrigger>
        <TabsTrigger value="configuration">Configuration</TabsTrigger>
      </TabsList>
      <TabsContent value="overview" className="grid gap-5">
        <Overview p={p} page={page} last={last} noRuns={noRuns} none={none} past={past} range={range} showRuns={() => show('runs')} />
      </TabsContent>
      <TabsContent value="runs" className="grid gap-5">
        <Runs p={p} page={page} noRuns={noRuns} />
      </TabsContent>
      <TabsContent value="performance" className="grid gap-5">
        <PipelineHistory p={p} />
      </TabsContent>
      <TabsContent value="schedules" className="grid gap-5">
        <Schedules p={p} />
      </TabsContent>
      <TabsContent value="configuration" className="grid gap-5">
        <Configuration p={p} />
      </TabsContent>
    </Tabs>
  )
}

type RunsPage = ReturnType<typeof useExecutionPage>

function Node({ icon, name, note, end }: { icon: ReactNode; name: string; note: string; end?: boolean }) {
  return (
    <li className={end ? 'flow-node flow-node-end' : 'flow-node'}>
      <span className="flow-node-icon">{icon}</span>
      <b title={name}>{name}</b>
      <small title={note}>{note}</small>
    </li>
  )
}

const parts = (summary: string) => {
  const [first, ...rest] = summary.split(' · ')
  return { first, rest: rest.join(' · ') }
}

interface OverviewProps extends Omit<OfList, 'lastRuns'> {
  p: Pipeline
  page: RunsPage
  last: LastRun | undefined
  noRuns: string
  none: string
  showRuns: () => void
}

function Overview({ p, page, last, noRuns, none, past, range, showRuns }: OverviewProps) {
  const { history } = useLevel()
  const of: Rates | undefined = past.data?.get(p.name)
  const now = serverNow()
  // Postgres keeps a failed run longer than the others: the newest it holds may not be the last. A run
  // it has purged may still be a row here, from the history.
  const gone = last && !last.kept && page.rows.every((r) => Date.parse(last.at) > (last.ended ? endOf(r, now) : startOf(r)))
  const newest = gone ? undefined : page.rows[0]
  const failed = newest !== undefined && newest.jobs.failed > 0 ? newest : undefined
  const took = page.rows.filter((r) => r.completed_at).map((r) => lengthOf(r, now)).sort((a, b) => a - b)
  const next = nextSchedule(p)
  const from = parts(p.source.summary)
  const to = parts(p.destination.summary)
  return (
    <>
      {p.description && <p className="text-sm">{p.description}</p>}

      <Card render={<section />} aria-labelledby="h-flow">
        <CardHeader>
          <CardTitle><h3 id="h-flow">What a job does</h3></CardTitle>
        </CardHeader>
        <CardContent>
          <ol className="flow-graph">
            <Node end icon={<ConnectorIcon of={p.source} />} name={from.first} note={from.rest} />
            {p.transformations.map((t) => (
              <Node key={t.name} icon={<StepIcon mode={t.mode} />} name={t.name} note={stepModeLabel(t.mode)} />
            ))}
            <Node end icon={<ConnectorIcon of={p.destination} />} name={to.first} note={to.rest} />
          </ol>
        </CardContent>
      </Card>

      {failed && <Failure e={failed} />}

      <dl className="pipeline-facts">
        <Fact
          name="Last run"
          value={newest ? ago(startedAt(newest), now) : last ? ago(last.at, now) : page.loading || page.error ? '—' : none}
          note={newest ? triggerLabel(newest.triggered_by) : last ? (last.kept ? 'Reading' : 'No longer kept') : page.error ? 'Could not be read' : page.loading ? 'Reading' : 'Use Run to start it'}
        />
        {history && (
          <Fact
            name={`Runs succeeded, ${range === '7d' ? '7 days' : '24 h'}`}
            value={of && of.runs > 0 ? rate(of.success_rate) : '—'}
            note={past.error && !past.data ? 'Could not be read' : of ? plural(of.runs, 'run') : past.loading ? 'Reading' : 'No finished run'}
          />
        )}
        <Fact
          name="A run takes"
          value={took.length > 0 ? duration(took[Math.floor(took.length / 2)]) : '—'}
          note={took.length > 0 ? took.length === 1 ? gone ? 'the last run kept' : 'the last run' : `typical of the last ${num(took.length)}` : 'No finished run'}
        />
        <Fact
          name="Next run"
          value={next ? `in ${countdown(next.next_run_at, now)}` : p.schedules.length > 0 ? 'Paused' : 'On demand'}
          note={next ? cronText(next.cron, next.timezone) : p.schedules.length > 0 ? 'Resume it in Schedules' : 'No schedule'}
        />
      </dl>

      <Card className="pb-0" render={<section />} aria-labelledby="h-recent">
        <CardHeader>
          <CardTitle><h3 id="h-recent">Recent runs</h3></CardTitle>
          <CardAction>
            <Button variant="ghost" size="sm" onClick={showRuns}>
              More runs <ArrowRight />
            </Button>
          </CardAction>
        </CardHeader>
        <RunsTable page={page} show={5} none={noRuns} />
      </Card>
    </>
  )
}

function Failure({ e }: { e: Execution }) {
  const [top] = useErrors(e)
  return (
    <Alert variant="destructive">
      <CircleAlert size={16} aria-hidden="true" />
      <AlertDescription className="job-error">
        <strong>
          {num(e.jobs.failed)} {e.jobs.failed === 1 ? 'job' : 'jobs'} failed in the last run{top ? `, most with ${top.error_type}` : ''}
        </strong>
        {top && <p className="mono mb-1!">{top.message}</p>}
        <RunLink id={e.execution_id} spot={{ view: 'errors' }}>See the errors</RunLink>
      </AlertDescription>
    </Alert>
  )
}

function RunsTable({ page, show, none }: { page: RunsPage; show: number; none: string }) {
  const navigate = useNavigate()
  const at = useLocation()
  const open = new URLSearchParams(at.search).get('run')
  if (page.error) return <p className="empty" role="alert">The runs could not be read: {page.error}</p>
  if (page.loading) return <Skeleton rows={3} />
  if (page.rows.length === 0) return <p className="empty">{none}</p>
  return (
    <Table>
      <TableHeader>
        <TableRow>
          <TableHead scope="col">Started</TableHead>
          <TableHead scope="col">Jobs</TableHead>
          <TableHead scope="col" className="text-right">Records out</TableHead>
          <TableHead scope="col" className="text-right">Took</TableHead>
          <TableHead scope="col">State</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {page.rows.slice(0, show).map((r) => (
          <TableRow key={r.execution_id} className="run-row cursor-pointer" data-open={r.execution_id === open || undefined} onClick={() => navigate(runAddress(at, r.execution_id))}>
            <TableCell>
              <RunLink id={r.execution_id} className="primary-cell" onClick={(ev) => ev.stopPropagation()}>
                {dayClock(startedAt(r))}
              </RunLink>
              <span className="sub">{[triggerLabel(r.triggered_by), scheduleOf(r.execution_id)].filter(Boolean).join(' · ')}</span>
            </TableCell>
            <TableCell style={{ minWidth: 160 }}>
              <JobsCell e={r} />
            </TableCell>
            <TableCell className="text-right num">{r.records_known ? num(r.records_out) : <span className="dim">—</span>}</TableCell>
            <TableCell className="text-right num">
              {r.state === 'pending' ? <span className="dim">—</span> : duration(lengthOf(r, serverNow()))}
              {!r.completed_at && r.state !== 'pending' && <span className="sub">so far</span>}
            </TableCell>
            <TableCell>
              <StateBadge state={r.state} />
            </TableCell>
          </TableRow>
        ))}
      </TableBody>
    </Table>
  )
}

function Runs({ p, page, noRuns }: { p: Pipeline; page: RunsPage; noRuns: string }) {
  return (
    <Card className="pb-0" render={<section />} aria-labelledby="h-runs">
      <CardHeader>
        <CardTitle><h3 id="h-runs">Runs</h3></CardTitle>
        <CardDescription className="num">{page.more ? `Newest ${num(page.rows.length)}` : num(page.rows.length)}</CardDescription>
        <CardAction>
          <Link className={buttonVariants({ variant: 'outline', size: 'sm' })} to={`/executions?pipeline=${p.name}`}>
            <List /> Open in Executions
          </Link>
        </CardAction>
      </CardHeader>
      <RunsTable page={page} show={RUNS_READ} none={noRuns} />
    </Card>
  )
}

function Schedules({ p }: { p: Pipeline }) {
  const runs = useStore((s) => s.executions)
  const now = serverNow()
  const active = p.schedules.filter((s) => !s.paused).length
  return (
    <Card className="pb-0" render={<section />} aria-labelledby="h-sched">
      <CardHeader>
        <CardTitle><h3 id="h-sched">Schedules</h3></CardTitle>
        <CardDescription>declared in code; a pause survives restarts</CardDescription>
      </CardHeader>
      {p.schedules.length === 0 ? (
        <p className="empty">Runs only on demand. Declare a schedule on the pipeline class to run it on cron.</p>
      ) : (
        <ul className="err-list">
          {p.schedules.map((s) => {
            const last = lastRunState(s, runs)
            return (
              <li key={s.schedule_name} className="items-center">
                <div>
                  <span className="primary-cell">{s.schedule_name}</span>
                  {s.paused && <Badge variant="outline" className="ml-2 border-warn/30 bg-warn-soft text-warn">Paused</Badge>}
                  <p>
                    {cronText(s.cron, s.timezone)} <span className="mono dim">{s.cron}</span>
                    {!s.paused && <span> · next {dayClock(s.next_run_at)}, in {countdown(s.next_run_at, now)}</span>}
                  </p>
                  <span className="sub">{s.paused ? `${s.paused_reason ?? 'No reason given'} · ${ago(s.paused_at, now)}` : s.description}</span>
                  {s.last_execution_id && last && (
                    <RunLink id={s.last_execution_id} className="mt-2 inline-flex items-center gap-2 no-underline">
                      <StateBadge state={last} /> <span className="dim">{ago(s.last_run_at, now)}</span>
                    </RunLink>
                  )}
                </div>
                <PauseSchedule schedule={s} others={active - 1} button={<Button variant="outline" size="sm" />} />
              </li>
            )
          })}
        </ul>
      )}
    </Card>
  )
}


function Configuration({ p }: { p: Pipeline }) {
  return (
    <>
      <Card className="pb-0" render={<section />} aria-labelledby="h-params">
        <CardHeader>
          <CardTitle><h3 id="h-params">Parameters</h3></CardTitle>
          <CardDescription>{p.kind === 'push' ? 'plus records, the pushed list' : `${p.parameters.length} declared`}</CardDescription>
        </CardHeader>
        {p.parameters.length === 0 && p.kind !== 'push' ? (
          <p className="empty">This pipeline takes no parameters.</p>
        ) : (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead scope="col">Name</TableHead>
                <TableHead scope="col">Type</TableHead>
                <TableHead scope="col">Default</TableHead>
                <TableHead scope="col">Description</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {p.kind === 'push' && (
                <TableRow>
                  <TableCell className="mono">
                    records <Badge variant="secondary">required</Badge>
                  </TableCell>
                  <TableCell>list</TableCell>
                  <TableCell className="dim">—</TableCell>
                  <TableCell>The pushed records, split into jobs of {p.records_per_job}.</TableCell>
                </TableRow>
              )}
              {p.parameters.map((x) => (
                <TableRow key={x.name}>
                  <TableCell className="mono">
                    {x.name} {x.required && <Badge variant="secondary">required</Badge>}
                  </TableCell>
                  <TableCell>{x.choices ? x.choices.join(' | ') : x.type}</TableCell>
                  <TableCell className="mono">{x.default === undefined ? <span className="dim">—</span> : typeof x.default === 'object' ? stringify(x.default) : String(x.default)}</TableCell>
                  <TableCell>{x.description}</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        )}
      </Card>
      <Card render={<section />} aria-labelledby="h-settings">
        <CardHeader>
          <CardTitle><h3 id="h-settings">Settings</h3></CardTitle>
        </CardHeader>
        <CardContent>
          <dl className="kv">
            <dt>Job rate limit</dt>
            <dd className="num">{p.computes_rate_limit ? 'Decided for each run (define_rate_limit)' : limitText(p.rate_limit, 'jobs')}</dd>
            <dt>Record rate limit</dt>
            <dd className="num">{p.computes_record_rate_limit ? 'Decided for each run (define_record_rate_limit)' : limitText(p.record_rate_limit, 'records')}</dd>
            <dt>Kind</dt>
            <dd>{p.kind === 'push' ? `PushPipeline, ${plural(p.records_per_job!, 'record')} per job` : 'Pulls from its source'}</dd>
            <dt>Content dedup</dt>
            <dd>{p.enable_duplicate_records ? 'Off (duplicates allowed)' : `On, by ${p.dedup_key ?? 'record content'}`}</dd>
            <dt>job_retry</dt>
            <dd>
              {p.job_retry
                ? `${plural(p.job_retry.max_retries, 'retry', 'retries')}, ${p.job_retry.backoff_seconds}s × ${p.job_retry.multiplier} up to ${p.job_retry.max_backoff_seconds}s`
                : 'Off: failed jobs stay failed'}
            </dd>
            <dt>End hook</dt>
            <dd>{p.end_hooks.join(', ') || 'None'}</dd>
            <dt>Run path</dt>
            <dd>{p.run_path === null ? noRoute(p.name) : <CopyText text={p.run_path} />}</dd>
            <dt>Try it locally</dt>
            <dd><CopyText text={`reflowfy test ${p.name}`} /></dd>
          </dl>
        </CardContent>
      </Card>
    </>
  )
}

/** GET /analytics/pipelines/{name}/timeseries, /steps and /errors: ClickHouse history. */
function PipelineHistory({ p }: { p: Pipeline }) {
  const { name } = p
  const executions = useStore((s) => s.executions)
  const { history } = useLevel()
  const maxDays = useMaxRangeDays()
  const [picked, setRange] = useState<RangeKey>('7d')
  const range: RangeKey = rangeAllowed(picked, history, maxDays) ? picked : '24h'
  const read = useHistory(
    `pipeline ${name} ${range}`,
    async () => {
      const [days, steps, skips, errors] = await Promise.all([
        historyRead.daily(name, range, maxDays),
        historyRead.steps(name, range, maxDays),
        historyRead.skipReasons(name, range, maxDays),
        historyRead.pipelineErrors(name, range, maxDays),
      ])
      return { days, steps, skips, errors }
    },
    () => ({
      days: dailyRuns(p, range),
      steps: slowestSteps(p, range),
      skips: skipReasons(p, range),
      errors: errorsExplorer(executions, range).filter((r) => r.pipelines.includes(name)),
    }),
    history,
    () => rereadAfter(range),
  )
  if (!history) {
    return (
      <Card render={<section />} aria-labelledby="h-hist">
        <CardHeader>
          <CardTitle><h3 id="h-hist">History</h3></CardTitle>
        </CardHeader>
        <NeedsLevel need="history">Trends, the slowest steps and this pipeline’s top errors over 30 days.</NeedsLevel>
      </Card>
    )
  }
  const bar = (
    <div className="section-bar">
      <h2>Performance</h2>
      <SyncedAgo />
      <div className="right">
        <RangePicker value={range} onChange={setRange} />
      </div>
    </div>
  )
  if (!read.data) {
    return (
      <>
        {bar}
        <Card render={<section />} aria-label="History">
          {read.error ? (
            <Empty title="The history could not be read">{read.error}</Empty>
          ) : (
            <CardContent>
              <Skeleton rows={5} />
            </CardContent>
          )}
        </Card>
      </>
    )
  }
  const { days, steps, skips, errors } = read.data
  const totalJobs = days.reduce((a, d) => a + d.jobs, 0)
  const totalFailed = days.reduce((a, d) => a + d.failed, 0)
  const allErrors = `/errors?${new URLSearchParams({ pipeline: name, range })}`
  const moreErrors = errors.slice(ERRORS_SHOWN)
  const maxP95 = Math.max(1, ...steps.map((s) => s.p95_ms))
  return (
    <>
      {bar}
      <DayNotRead what="The history" error={read.error} again />
      <div className="grid gap-5">
        <Card render={<section />} aria-labelledby="h-steps">
          <CardHeader>
            <CardTitle><h3 id="h-steps">Slowest steps</h3></CardTitle>
            <CardDescription>p95 per job, from reflowfy.job_steps (never sampled)</CardDescription>
          </CardHeader>
          {steps.length === 0 && <p className="empty">No job ran a step in this range.</p>}
          <Table hidden={steps.length === 0}>
            <TableHeader>
              <TableRow>
                <TableHead scope="col">Step</TableHead>
                <TableHead scope="col">p95</TableHead>
                <TableHead scope="col" className="text-right">
                  p50
                </TableHead>
                <TableHead scope="col" className="text-right">
                  p99
                </TableHead>
                <TableHead scope="col" className="text-right">
                  Skipped
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {steps.map((s) => (
                <TableRow key={s.step}>
                  <TableCell>
                    <strong>{s.step}</strong>
                    <span className="sub">{stepModeLabel(s.mode)} · {plural(s.runs, 'attempt')}</span>
                  </TableCell>
                  <TableCell style={{ minWidth: 140 }}>
                    <div className="hbar">
                      <span style={{ width: `${(s.p95_ms / maxP95) * 100}%` }} />
                    </div>
                    <span className="num" style={{ fontSize: 12 }}>
                      {duration(s.p95_ms)}
                    </span>
                  </TableCell>
                  <TableCell className="num text-right">{duration(s.p50_ms)}</TableCell>
                  <TableCell className="num text-right">{duration(s.p99_ms)}</TableCell>
                  <TableCell className="num text-right">{s.skipped ? num(s.skipped) : '—'}</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </Card>
        {skips.length > 0 && (
          <Card className="gap-1 pb-1" render={<section />} aria-labelledby="h-skips">
            <CardHeader>
              <CardTitle><h3 id="h-skips">Why records were skipped</h3></CardTitle>
              <CardDescription>Most frequent first</CardDescription>
            </CardHeader>
            <ul className="err-list">
              {skips.slice(0, SKIPS_SHOWN).map((s) => (
                <li key={`${s.step}:${s.reason}`}>
                  <span className="wrap-anywhere">{s.reason || 'No reason given'}</span>
                  <span className="num">{plural(s.count, s.step === null ? 'whole job' : 'record')}</span>
                  <span className="sub">{s.step ?? 'SkipJob'} · last <TimeText of={s.last_seen} as={ago} /></span>
                </li>
              ))}
            </ul>
            {skips.length > SKIPS_SHOWN && <p className="empty">{plural(skips.length - SKIPS_SHOWN, 'more reason')}</p>}
          </Card>
        )}
        <div className="grid gap-5">
          <Card render={<section />} aria-labelledby="h-trend">
            <CardHeader>
              <CardTitle><h3 id="h-trend">Jobs ended per {range === '24h' ? 'hour' : 'day'}</h3></CardTitle>
              <CardDescription className="num">
                {plural(totalJobs, 'job')} · {num(totalFailed)} failed
              </CardDescription>
            </CardHeader>
            <CardContent>
              <JobBars days={days} per={range === '24h' ? 'hour' : 'day'} />
            </CardContent>
          </Card>
          <Card className={errors.length > 0 ? 'gap-1 pb-1' : undefined} render={<section />} aria-labelledby="h-perr">
            <CardHeader>
              <CardTitle><h3 id="h-perr">Top errors</h3></CardTitle>
              <CardAction>
                <Link to={allErrors} className={buttonVariants({ variant: 'ghost', size: 'sm' })}>
                  All errors <ArrowRight />
                </Link>
              </CardAction>
            </CardHeader>
            {errors.length === 0 ? (
              <p className="empty">No failed job in this range.</p>
            ) : (
              <ul className="err-list">
                {errors.slice(0, ERRORS_SHOWN).map((r) => (
                  <li key={r.error_type}>
                    <span className="error-type">
                      <i aria-hidden="true" />
                      {r.error_type}
                    </span>
                    <span className="num">{plural(r.failed_jobs, 'job')}</span>
                    <span className="sub mono">{r.message}</span>
                  </li>
                ))}
              </ul>
            )}
            {moreErrors.length > 0 && (
              <p className="empty">
                <Link to={allErrors} className="text-link hover:underline">
                  {plural(moreErrors.length, 'more type')}, {plural(moreErrors.reduce((n, r) => n + r.failed_jobs, 0), 'job')}
                </Link>
              </p>
            )}
          </Card>
        </div>
      </div>
    </>
  )
}
