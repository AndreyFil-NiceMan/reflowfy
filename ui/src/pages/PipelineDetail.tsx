import { useState } from 'react'
import { Link, useParams } from 'react-router-dom'
import { ArrowRight, Pause, Play } from 'lucide-react'
import { failure, pauseSchedules, resumeSchedules, useExecutionPage, useMaxRangeDays, useStore } from '../api/store'
import { Crumbs } from '../components/Crumbs'
import { Empty, JobBars, JobsCell, Plate, Skeleton, StateBadge } from '../components/bits'
import { LoadProblems } from '../components/LoadProblems'
import { Dialog, useToast } from '../components/overlays'
import { dailyRuns, errorsExplorer, rangeAllowed, slowestSteps, type RangeKey } from '../api/analytics'
import * as historyRead from '../api/history'
import { useHistory } from '../api/useHistory'
import { NeedsLevel, RangePicker, SyncedAgo, useLevel } from '../components/levels'
import { stringify } from '../lib/exactJson'
import { ago, countdown, cronText, dayClock, duration, num, stepModeLabel, triggerLabel } from '../lib/format'
import { limitText } from '../lib/limits'
import { Button, buttonVariants } from '@/components/ui/button'
import { Card, CardAction, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { Badge } from '@/components/ui/badge'
import { Field, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'

/** Its recent runs: eight are listed, the rates are over all of them. */
const RUNS_READ = 50

export function PipelineDetail() {
  const { name = '' } = useParams()
  const p = useStore((s) => s.pipelines.find((x) => x.name === name))
  const problems = useStore((s) => s.problems)
  const page = useExecutionPage({ state: 'all', pipeline: name, trigger: '', hours: null, before: null }, RUNS_READ)
  const runs = page.rows
  const toast = useToast()
  const [pausing, setPausing] = useState<string | null>(null)
  const [reason, setReason] = useState('')

  if (!p) {
    return (
      <>
        <Crumbs title="Pipeline not found" items={[{ label: 'Pipelines', to: '/pipelines' }, { label: name }]} />
        <Empty title={`No pipeline named ${name}`} action={<Link className={buttonVariants({ variant: 'outline' })} to="/pipelines">All pipelines</Link>}>
          {problems.length === 0 ? 'No file of the project registers it.' : 'It may be in one of the files that did not load.'}
        </Empty>
        <LoadProblems problems={problems} />
      </>
    )
  }

  const finished = runs.filter((r) => r.completed_at)
  const okRate = finished.length ? Math.round((finished.filter((r) => r.state === 'completed').length / finished.length) * 100) : null
  const avg = finished.length ? finished.reduce((a, r) => a + (Date.parse(r.completed_at!) - Date.parse(r.created_at)), 0) / finished.length : null

  return (
    <>
      <Crumbs title={p.name} items={[{ label: 'Pipelines', to: '/pipelines' }, { label: `${p.folder}/`, to: '/pipelines' }, { label: p.name }]} />
      <div className="page-head">
        <div>
          <Plate p={p} link={false} />
          <p>{p.description}</p>
        </div>
        <div className="actions">
          <Link className={buttonVariants({ variant: 'outline' })} to={`/executions?pipeline=${p.name}`}>
            All runs
          </Link>
          <Link className={buttonVariants()} to={`/pipelines/${p.name}/run`}>
            <Play /> Run {p.name}
          </Link>
        </div>
      </div>

      <Card render={<section />} aria-labelledby="h-chain">
        <CardHeader>
          <CardTitle><h2 id="h-chain">What a job does</h2></CardTitle>
          <CardDescription>source → transformations → destination, in order</CardDescription>
          <CardDescription className="right">
            Preview locally: <code className="mono">reflowfy test {p.name}</code>
          </CardDescription>
        </CardHeader>
        <CardContent>
          <div className="chain">
            <span className="link ends">
              {p.source.summary.split(' · ')[0]}
              <small>{p.source.summary.split(' · ').slice(1).join(' · ')}</small>
            </span>
            {p.transformations.map((t) => (
              <span key={t.name} style={{ display: 'contents' }}>
                <ArrowRight size={14} aria-hidden="true" />
                <span className="link">
                  {t.name}
                  <small>{t.mode === 'per_record' ? 'per record' : t.mode}</small>
                </span>
              </span>
            ))}
            <ArrowRight size={14} aria-hidden="true" />
            <span className="link ends">
              {p.destination.summary.split(' · ')[0]}
              <small>{p.destination.summary.split(' · ').slice(1).join(' · ')}</small>
            </span>
          </div>
        </CardContent>
      </Card>

      <PipelineHistory name={p.name} />

      <div className="grid-2">
        <Card render={<section />} aria-labelledby="h-params">
          <CardHeader>
            <CardTitle><h2 id="h-params">Parameters</h2></CardTitle>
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
            <CardTitle><h2 id="h-settings">Settings</h2></CardTitle>
          </CardHeader>
          <CardContent>
            <dl className="kv">
              <dt>Job rate limit</dt>
              <dd className="num">{limitText(p.rate_limit, 'jobs')}</dd>
              <dt>Record rate limit</dt>
              <dd className="num">{limitText(p.record_rate_limit, 'records')}</dd>
              <dt>Kind</dt>
              <dd>{p.kind === 'push' ? `PushPipeline, ${p.records_per_job} records per job` : 'Pulls from its source'}</dd>
              <dt>Content dedup</dt>
              <dd>{p.enable_duplicate_records ? 'Off (duplicates allowed)' : `On, by ${p.dedup_key ?? 'record content'}`}</dd>
              <dt>job_retry</dt>
              <dd>
                {p.job_retry
                  ? `${p.job_retry.max_retries} retries, ${p.job_retry.backoff_seconds}s × ${p.job_retry.multiplier} up to ${p.job_retry.max_backoff_seconds}s`
                  : 'Off: failed jobs stay failed'}
              </dd>
              <dt>End hook</dt>
              <dd>{p.has_end_hook ? 'on_execution_complete / _failed' : 'None'}</dd>
              <dt>Run path</dt>
              <dd className="mono">{p.run_path}</dd>
            </dl>
          </CardContent>
        </Card>
      </div>

      <Card render={<section />} aria-labelledby="h-sched">
        <CardHeader>
          <CardTitle><h2 id="h-sched">Schedules</h2></CardTitle>
          <CardDescription>declared in code; pause survives restarts</CardDescription>
        </CardHeader>
        {p.schedules.length === 0 ? (
          <p className="empty">Runs only on demand. Declare a schedule on the pipeline class to run it on cron.</p>
        ) : (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead scope="col">Schedule</TableHead>
                <TableHead scope="col">Cron</TableHead>
                <TableHead scope="col">Next run</TableHead>
                <TableHead scope="col">Last run</TableHead>
                <TableHead scope="col" className="text-right">
                  <span className="sr-only">Actions</span>
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {p.schedules.map((s) => (
                <TableRow key={s.schedule_name}>
                  <TableCell>
                    <span className="primary-cell">{s.schedule_name}</span>
                    <span className="sub">{s.description}</span>
                  </TableCell>
                  <TableCell>
                    <span className="mono">{s.cron}</span>
                    <span className="sub">{cronText(s.cron)}</span>
                  </TableCell>
                  <TableCell className="num">
                    {s.paused ? (
                      <>
                        <Badge variant="outline" className="border-warn/30 bg-warn-soft text-warn">Paused</Badge>
                        <span className="sub">{s.paused_reason ?? 'No reason given'} · {ago(s.paused_at)}</span>
                      </>
                    ) : (
                      <>
                        <span>{dayClock(s.next_run_at)}</span> <span className="dim">in {countdown(s.next_run_at)}</span>
                      </>
                    )}
                  </TableCell>
                  <TableCell>
                    {s.last_execution_id && s.last_state ? (
                      <Link to={`/executions/${s.last_execution_id}`} className="inline-flex items-center gap-2 no-underline">
                        <StateBadge state={s.last_state} /> <span className="dim">{ago(s.last_run_at)}</span>
                      </Link>
                    ) : (
                      <span className="dim">Not yet</span>
                    )}
                  </TableCell>
                  <TableCell className="text-right">
                    {s.paused ? (
                      <Button variant="outline" size="sm" onClick={() => resumeSchedules(p.name, s.schedule_name).then(() => toast('ok', `${s.schedule_name} resumed. It runs at its next cron time, not at once.`), (err: unknown) => toast('fail', failure(err)))}>
                        <Play /> Resume
                      </Button>
                    ) : (
                      <Button variant="outline" size="sm" onClick={() => {
                        setReason('')
                        setPausing(s.schedule_name)
                      }}>
                        <Pause /> Pause
                      </Button>
                    )}
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        )}
      </Card>

      <Card render={<section />} aria-labelledby="h-runs">
        <CardHeader>
          <CardTitle><h2 id="h-runs">Recent runs</h2></CardTitle>
          <CardDescription className="num">
            {page.more ? `Newest ${num(runs.length)}` : num(runs.length)} {runs.length === 1 ? 'run' : 'runs'}
            {okRate !== null && ` · ${okRate}% of finished runs completed`}
            {avg !== null && ` · typically ${duration(avg)}`}
          </CardDescription>
          <CardAction>
            <Link className={buttonVariants({ variant: 'ghost', size: 'sm' })} to={`/executions?pipeline=${p.name}`}>
              All runs <ArrowRight />
            </Link>
          </CardAction>
        </CardHeader>
        {page.error ? (
          <p className="empty" role="alert">The runs could not be read: {page.error}</p>
        ) : page.loading ? (
          <CardContent>
            <Skeleton rows={3} />
          </CardContent>
        ) : runs.length === 0 ? (
          <p className="empty">Never run here. Use Run to start the first execution.</p>
        ) : (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead scope="col">Started</TableHead>
                <TableHead scope="col">Jobs</TableHead>
                <TableHead scope="col" className="text-right">Records out</TableHead>
                <TableHead scope="col">State</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {runs.slice(0, 8).map((r) => (
                <TableRow key={r.execution_id}>
                  <TableCell>
                    <Link className="primary-cell" to={`/executions/${r.execution_id}`}>
                      {dayClock(r.created_at)}
                    </Link>
                    <span className="sub">{triggerLabel(r.triggered_by)}</span>
                  </TableCell>
                  <TableCell style={{ minWidth: 180 }}>
                    <JobsCell e={r} />
                  </TableCell>
                  <TableCell className="text-right">
                    {r.records_known ? num(r.records_out) : <span className="dim">—</span>}
                  </TableCell>
                  <TableCell>
                    <StateBadge state={r.state} />
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        )}
      </Card>

      <Dialog
        open={pausing !== null}
        onClose={() => setPausing(null)}
        title={`Pause ${pausing ?? ''}?`}
        footer={
          <>
            <Button variant="outline" onClick={() => setPausing(null)}>
              Back
            </Button>
            <Button
              onClick={() => {
                const name = pausing
                pauseSchedules(p.name, name, reason).then(
                  () => toast('ok', `${name} paused. A manual run still works.`),
                  (err: unknown) => toast('fail', failure(err)),
                )
                setPausing(null)
              }}
            >
              <Pause /> Pause schedule
            </Button>
          </>
        }
      >
        <p>The scheduler skips it until you resume. Runs already started are not affected.</p>
        <Field>
          <FieldLabel htmlFor="pause-reason">
            Reason <span className="font-normal text-muted-foreground">optional, shown to everyone</span>
          </FieldLabel>
          <Input id="pause-reason" value={reason} onChange={(e) => setReason(e.target.value)} placeholder="e.g. CRM maintenance until 14:00, INC-2291" />
        </Field>
      </Dialog>
    </>
  )
}

/** GET /analytics/pipelines/{name}/timeseries, /steps and /errors: ClickHouse history. */
function PipelineHistory({ name }: { name: string }) {
  const p = useStore((s) => s.pipelines.find((x) => x.name === name))!
  const executions = useStore((s) => s.executions)
  const { history } = useLevel()
  const maxDays = useMaxRangeDays()
  const [picked, setRange] = useState<RangeKey>('7d')
  const range: RangeKey = rangeAllowed(picked, history, maxDays) ? picked : '24h'
  const read = useHistory(
    `pipeline ${name} ${range}`,
    async () => {
      const [days, steps, errors] = await Promise.all([
        historyRead.daily(name, range, maxDays),
        historyRead.steps(name, range, maxDays),
        historyRead.pipelineErrors(name, range, maxDays),
      ])
      return { days, steps, errors: errors.slice(0, 4) }
    },
    () => ({
      days: dailyRuns(p, range),
      steps: slowestSteps(p, range),
      errors: errorsExplorer(executions, range).filter((r) => r.pipelines.includes(name)).slice(0, 4),
    }),
    history,
  )
  if (!history) {
    return (
      <Card render={<section />} aria-labelledby="h-hist">
        <CardHeader>
          <CardTitle><h2 id="h-hist">History</h2></CardTitle>
        </CardHeader>
        <NeedsLevel need="history">Trends, the slowest steps and this pipeline’s top errors over 30 days.</NeedsLevel>
      </Card>
    )
  }
  const bar = (
    <div className="section-bar">
      <h2>History</h2>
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
  const { days, steps, errors } = read.data
  const totalJobs = days.reduce((a, d) => a + d.jobs, 0)
  const totalFailed = days.reduce((a, d) => a + d.failed, 0)
  const maxP95 = Math.max(1, ...steps.map((s) => s.p95_ms))
  return (
    <>
      {bar}
      <div className="grid-2">
        <Card render={<section />} aria-labelledby="h-steps">
          <CardHeader>
            <CardTitle><h2 id="h-steps">Slowest steps</h2></CardTitle>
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
                    <span className="sub">{stepModeLabel(s.mode)} · {num(s.runs)} jobs</span>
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
        <div style={{ display: 'grid', gap: 24 }}>
          <Card render={<section />} aria-labelledby="h-trend">
            <CardHeader>
              <CardTitle><h2 id="h-trend">Jobs per {range === '24h' ? 'hour' : 'day'}</h2></CardTitle>
              <CardDescription className="num">
                {num(totalJobs)} jobs · {num(totalFailed)} failed
              </CardDescription>
            </CardHeader>
            <CardContent>
              <JobBars days={days} per={range === '24h' ? 'hour' : 'day'} />
            </CardContent>
          </Card>
          <Card className={errors.length > 0 ? 'gap-1 pb-1' : undefined} render={<section />} aria-labelledby="h-perr">
            <CardHeader>
              <CardTitle><h2 id="h-perr">Top errors</h2></CardTitle>
              <CardAction>
                <Link to="/errors" className={buttonVariants({ variant: 'ghost', size: 'sm' })}>
                  All errors <ArrowRight />
                </Link>
              </CardAction>
            </CardHeader>
            {errors.length === 0 ? (
              <p className="empty">No failed job in this range.</p>
            ) : (
              <ul className="err-list">
                {errors.map((r) => (
                  <li key={r.error_type}>
                    <span className="error-type">
                      <i aria-hidden="true" />
                      {r.error_type}
                    </span>
                    <span className="num">{num(r.failed_jobs)} jobs</span>
                    <span className="sub mono">{r.message}</span>
                  </li>
                ))}
              </ul>
            )}
          </Card>
        </div>
      </div>
    </>
  )
}
