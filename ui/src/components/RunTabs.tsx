// The other tabs of a run's panel, and the panel of one of its jobs.
import { useState } from 'react'
import { ArrowRight, ChevronLeft, ChevronRight, RotateCcw, Search } from 'lucide-react'
import type { JobFilters, JobSort } from '../api/jobQuery'
import { call } from '../api/client'
import * as live from '../api/live'
import { countsOf, mockFindJob, useJobs, useStore, type useErrorGroups } from '../api/store'
import { JOB_STATES, type Execution, type ExecutionState, type Job } from '../api/types'
import { useHistory } from '../api/useHistory'
import { useAddressParams } from '../lib/addressParams'
import { neverRetried } from '../lib/errorTypes'
import { stringify } from '../lib/exactJson'
import { ago, duration, fullTime, num, plural, shortId, triggerLabel } from '../lib/format'
import { underWay } from '../lib/jobSteps'
import { limitText } from '../lib/limits'
import { noJobs, type NoJobs } from '../lib/noJobs'
import { endHook } from '../lib/pipelines'
import { NO_TYPE, onlyJobs } from '../lib/runAddress'
import { useSettled } from '../lib/settled'
import { isJobOver } from '../lib/states'
import { Empty, Skeleton, StateBadge, stateLabel, useNow } from './bits'
import { canChangeLimits, ChangeLimits } from './ChangeLimits'
import { Choice, ColumnHeader, FilterChips, toggled, type ColumnSort, type Direction } from './ColumnHeader'
import type { SetSpot } from './ExecutionPanel'
import { JobDetail } from './JobDetail'
import { JobLogs } from './levels'
import { Drawer } from './overlays'
import type { Ask } from './RunActions'
import { RunLink } from './RunLink'
import { askedFor, jobStates, Unread, UnreadValue } from './RunOverview'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardAction, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { InputGroup, InputGroupAddon, InputGroupInput } from '@/components/ui/input-group'
import { Table, TableBody, TableCell, TableHeader, TableRow } from '@/components/ui/table'

const JOB_PAGE = 20

const NO_JOBS: Record<NoJobs, { title: string; text: string }> = {
  planning: {
    title: 'No jobs planned yet',
    text: 'The manager is running the source to plan this execution. Jobs appear here as they are saved.',
  },
  none: { title: 'This run has no jobs', text: 'The source had nothing to process, so planning created none.' },
  unplanned: { title: 'Planning did not finish', text: 'The run ended before all its jobs were created, and none was saved.' },
}

/** What the foot calls each order, descending and ascending. */
const SORTS: Record<JobSort, { name: string; desc: string; asc: string }> = {
  created_at: { name: 'creation', desc: 'newest first', asc: 'oldest first' },
  records: { name: 'records read', desc: 'most records first', asc: 'fewest records first' },
  duration: { name: 'time taken', desc: 'slowest first', asc: 'fastest first' },
}
const JOB_FILTERS = ['jid', 'jstate', 'jerr']

/** The states and the error types the address holds. */
function picked(params: URLSearchParams) {
  const listed = (name: string) => (params.get(name) ?? '').split(',').filter(Boolean)
  const states = listed('jstate')
  return { jstate: JOB_STATES.filter((s) => states.includes(s)), jerr: [...new Set(listed('jerr'))] }
}

/** The page of jobs the address asks for, or the last one there is by now. */
export function useJobPage(e: Execution, enabled: boolean) {
  const [params] = useAddressParams()
  const { jstate: states, jerr } = picked(params)
  const typed = params.get('jid') ?? ''
  const settled = useSettled(typed.trim(), 300)
  const sort = (Object.keys(SORTS) as JobSort[]).find((s) => s === params.get('jsort')) ?? 'created_at'
  const order: Direction = params.get('jorder') === 'desc' ? 'desc' : 'asc'
  const filters: JobFilters = { states, errors: jerr.map((t) => (t === NO_TYPE ? '' : t)), job: typed.trim() && settled, sort, order }
  const asked = Math.max(1, Math.trunc(Number(params.get('jp'))) || 1)
  const [known, setKnown] = useState<number | null>(null)
  const page = known === null ? asked : Math.min(asked, Math.max(1, Math.ceil(known / JOB_PAGE)))
  const list = useJobs(e, filters, (page - 1) * JOB_PAGE, JOB_PAGE, enabled)
  // How many jobs the filters leave says which page is the last one.
  if (list.total !== known) setKnown(list.total)
  return { ...list, filters, typed, page, pages: list.total === null ? null : Math.max(1, Math.ceil(list.total / JOB_PAGE)) }
}

export type JobPage = ReturnType<typeof useJobPage>

const typeName = (type: string) => (type === '' ? 'Stored without a type' : type)

export function JobsTab({ e, list, unread, set }: { e: Execution; list: JobPage; unread: boolean; set: SetSpot }) {
  const { filters, typed, page, pages, total, loading, error, again } = list
  const [, change] = useAddressParams()
  const empty = noJobs(e)
  const pick = (name: string, value = '') =>
    change((p) => {
      if (value) p.set(name, value)
      else p.delete(name)
      p.delete('jp')
    }, name === 'jid')
  /** Ticks a choice, or takes the tick away: of the choices as the last click left them. */
  const toggle = (name: 'jstate' | 'jerr', one: string) =>
    change((p) => {
      p.set(name, toggled<string>(picked(p)[name], one).join(','))
      if (!p.get(name)) p.delete(name)
      p.delete('jp')
    })
  const clear = () => change((p) => [...JOB_FILTERS, 'jp'].forEach((name) => p.delete(name)))
  const sortBy = (key: JobSort): ColumnSort => {
    const now = key === filters.sort ? filters.order : null
    const next: Direction = now === 'desc' ? 'asc' : 'desc'
    return {
      now,
      says: `Sort by ${SORTS[key].name}, ${SORTS[key][next]}`,
      onPress: () =>
        change((p) => {
          for (const name of ['jsort', 'jorder', 'jp']) p.delete(name)
          if (key !== 'created_at') p.set('jsort', key)
          if (next === 'desc') p.set('jorder', next)
        }),
    }
  }
  if (e.total_jobs === 0) {
    return (
      <Card className="gap-0 py-0" render={<section />} aria-label="Jobs">
        {empty && (e.stats_read || empty === 'none') ? <Empty title={NO_JOBS[empty].title}>{NO_JOBS[empty].text}</Empty> : <Unread failed={unread} />}
      </Card>
    )
  }

  const chips = [
    { name: 'Job', param: 'jid', text: typed.trim() },
    { name: 'State', param: 'jstate', text: filters.states.map(stateLabel).join(', ') },
    { name: 'Error', param: 'jerr', text: filters.errors.map(typeName).join(', ') },
  ].filter((c) => c.text)
  // Until the next answer is here the last one stays, dimmed, so the table does not jump.
  const jobs = error ? [] : loading ? list.old : list.jobs
  const states = JOB_STATES.filter((s) => filters.states.includes(s) || jobStates(e).includes(s))
  // A picked type keeps its place: moved to the top, the next click there would hit another one.
  const types = [...new Set([...Object.entries(list.errorTypes ?? {}).sort(([x, a], [y, b]) => b - a || typeName(x).localeCompare(typeName(y))).map(([type]) => type), ...filters.errors])]
  return (
    <Card className="gap-0 py-0" render={<section />} aria-label="Jobs">
      <FilterChips chips={chips} count={total === null || loading ? null : plural(total, 'job')} onClear={pick} onClearAll={clear} />
      <Table>
        <TableHeader>
          <TableRow className="hover:bg-transparent has-aria-expanded:bg-transparent">
            <ColumnHeader
              label="Job"
              sort={sortBy('created_at')}
              filter={{
                on: typed !== '',
                onClear: () => pick('jid'),
                width: 'w-72',
                menu: (
                  <InputGroup className="h-8">
                    <InputGroupInput placeholder="Job ID or batch number" aria-label="Job ID or batch number" value={typed} onChange={(ev) => pick('jid', ev.target.value)} />
                    <InputGroupAddon>
                      <Search aria-hidden="true" />
                    </InputGroupAddon>
                  </InputGroup>
                ),
              }}
            />
            <ColumnHeader
              label="State"
              filter={{
                on: filters.states.length > 0,
                onClear: () => pick('jstate'),
                width: 'w-52',
                menu: states.map((s) => (
                  <Choice key={s} on={filters.states.includes(s)} onChange={() => toggle('jstate', s)} count={list.states && (list.states[s] ?? 0)}>
                    <StateBadge state={s} />
                  </Choice>
                )),
              }}
            />
            <ColumnHeader label="Records" right sort={sortBy('records')} />
            <ColumnHeader label="Took" right sort={sortBy('duration')} />
            <ColumnHeader
              label="Error"
              filter={{
                on: filters.errors.length > 0,
                onClear: () => pick('jerr'),
                width: 'w-72',
                menu:
                  types.length > 0 ? (
                    <div className="max-h-64 overflow-y-auto">
                      {types.map((type) => (
                        <Choice key={type} on={filters.errors.includes(type)} onChange={() => toggle('jerr', type || NO_TYPE)} count={list.errorTypes && (list.errorTypes[type] ?? 0)}>
                          <span className="truncate" title={typeName(type)}>
                            {typeName(type)}
                          </span>
                        </Choice>
                      ))}
                    </div>
                  ) : (
                    <p className="px-2 py-1.5 text-sm text-muted-foreground">
                      {list.errorTypes ? (
                        'No job here has an error.'
                      ) : list.uncounted ? (
                        <>
                          The errors could not be read.{' '}
                          <Button variant="outline" size="sm" onClick={again}>
                            Try again
                          </Button>
                        </>
                      ) : (
                        'Reading…'
                      )}
                    </p>
                  ),
              }}
            />
          </TableRow>
        </TableHeader>
        <TableBody aria-busy={loading} className="aria-busy:opacity-60">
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
              <TableCell className="num text-right">{j.stats.records_fetched && !underWay(j) ? `${num(j.stats.records_fetched)} → ${num(j.stats.records_sent)}` : '—'}</TableCell>
              <TableCell className="num text-right">{j.duration_ms && !underWay(j) ? duration(j.duration_ms) : j.state === 'running' ? 'running' : '—'}</TableCell>
              <TableCell>
                {underWay(j) ? null : j.error_type ? (
                  <span className="font-semibold text-fail">{j.error_type}</span>
                ) : j.error_message ? (
                  <span className="dim whitespace-normal">{j.error_message}</span>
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
      {error ? (
        <Empty title="The jobs could not be read">
          {error}{' '}
          <Button variant="outline" size="sm" onClick={again}>
            Try again
          </Button>
        </Empty>
      ) : jobs.length > 0 ? null : loading ? (
        <Skeleton rows={6} />
      ) : chips.length > 0 ? (
        <Empty
          title="No jobs match these filters"
          action={
            <Button variant="outline" onClick={clear}>
              Clear all filters
            </Button>
          }
        >
          Clear one of the filters above, or all of them.
        </Empty>
      ) : null}
      <div className="table-foot">
        <span className="num">
          {total && !error ? `${num((page - 1) * JOB_PAGE + 1)}–${num(Math.min(page * JOB_PAGE, total))} of ${num(total)} · ${SORTS[filters.sort][filters.order]}` : ''}
        </span>
        <div className="right">
          <Button variant="outline" size="icon-sm" aria-label="Previous page" disabled={page <= 1} onClick={() => set({ jp: String(page - 1) })}>
            <ChevronLeft />
          </Button>
          <span className="num">
            Page {num(page)}
            {pages !== null && ` of ${num(pages)}`}
          </span>
          <Button variant="outline" size="icon-sm" aria-label="Next page" disabled={pages === null || page >= pages} onClick={() => set({ jp: String(page + 1) })}>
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
          <Button variant="ghost" size="sm" onClick={() => set(onlyJobs('failed', g.retry_type))}>
            List these jobs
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
  // Started, but without a state: Postgres has deleted the run, which history may still have.
  const gone = e.children.filter((c) => c.status === 'started' && !c.state).length
  const kept = useStore((s) => s.source === 'live' && s.history !== null)
  const past = useHistory(
    `children ${e.execution_id} ${gone}`,
    () => call('GET /analytics/executions/{execution_id}/lineage', { execution_id: e.execution_id }),
    () => null,
    kept && gone > 0,
    (answer) => (answer ? null : 5000),
  )
  // Without history, or with its answer, nothing else has the run. Until then that is not known.
  const off = useStore((s) => s.source !== 'live' || (s.history_asked && !s.history && !s.history_unread))
  const historyUnread = useStore((s) => s.history_unread)
  const lost = off || past.data !== null
  const missing = lost ? 'No longer kept' : past.error || historyUnread ? 'Could not be read' : 'Reading…'
  const pastStates = new Map(past.data?.children.map((c) => [c.execution_id, c.state as ExecutionState | null]))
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
        {e.children.map((c) => {
          const state = c.state ?? pastStates.get(c.execution_id) ?? null
          return (
            <div key={c.execution_id} className="lineage-node" style={{ paddingLeft: e.parent_execution_id ? 64 : 40 }}>
              <span className="rail-line" aria-hidden="true" />
              <div>
                {state || (c.status === 'started' && !lost) ? (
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
                  {c.status === 'started' && !state && lost && ' · started, and deleted since to save space'}
                </div>
              </div>
              {state ? (
                <StateBadge state={state} />
              ) : (
                <Badge variant={c.status === 'failed' ? 'destructive' : 'outline'}>{c.status === 'failed' ? 'Start failed' : c.status === 'pending' ? 'Not started' : missing}</Badge>
              )}
            </div>
          )
        })}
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
  // The run counts the new jobs of its retries too, so this is its count at its first end (null: not kept).
  // Those of failed records retried before that end are in it: nothing stores them apart.
  const planned = e.idle_periods.length > 0 ? e.idle_periods[0].total_jobs : e.total_jobs
  const jobs = planned === null ? '' : planned === 0 ? ': no jobs' : `: ${plural(planned, 'job')}${e.stats_read ? ` in ${plural(e.checkpoints_total, 'checkpoint')}` : ''}`
  const ended = (at: string, state: Execution['state'] | null) => ({ at, text: `Execution ${state ?? 'ended'}`, tone: state === 'failed' ? ('fail' as const) : undefined })
  const events: { at: string | null; text: string; tone?: 'fail' | 'warn' }[] = [
    { at: e.created_at, text: `Execution created (${triggerLabel(e.triggered_by)})` },
    { at: e.started_at, text: 'Planning started: source split into jobs' },
    // When is not stored.
    ...(e.plan_complete ? [{ at: null, text: `Plan complete${jobs}` }] : []),
    ...e.idle_periods.flatMap((p) => [ended(p.ended_at, p.state), { at: p.reopened_at, text: ['Retried', p.state && askedFor(p)].filter(Boolean).join(': ') }]),
    ...(e.state === 'paused' ? [{ at: null, text: 'Paused by operator', tone: 'warn' as const }] : []),
    ...(e.completed_at ? [ended(e.completed_at, e.state)] : []),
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
              <li key={`${ev.at} ${ev.text}`} data-tone={ev.tone}>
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
              <dd>{hooks.error ? <span className="text-fail">{hooks.error}</span> : hooks.finished_at ? 'Returned normally' : 'Still running'}</dd>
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
  // A job of another tab, page or filter (a sample, a link): read on its own, again while it runs,
  // and when the run's counts move, for a retry starts a job that was over once more.
  const elsewhere = useHistory<Job | null>(
    `job ${e.execution_id} ${id}`,
    () => live.read.job(e.execution_id, id ?? ''),
    () => (id ? mockFindJob(e, id) : null),
    id !== null && !page.loading && !onPage,
    (j) => (j && !isJobOver(j.state) ? 3000 : null),
    countsOf(e),
  )
  // One that leaves the page is still known: its row stays until the read of its own answers, so
  // what the reader opened in the panel stays open.
  const [last, setLast] = useState<Job | null>(null)
  if (onPage && onPage !== last) setLast(onPage)
  const job = onPage ?? elsewhere.data ?? (elsewhere.error === null && last?.job_id === id ? last : null)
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
