import { useMemo } from 'react'
import { Link } from 'react-router-dom'
import { ArrowRight } from 'lucide-react'
import { serverNow } from '../api/client'
import { errorsFromManager } from '../api/errorRows'
import { errorsExplorer } from '../api/errorsOfRuns'
import * as historyRead from '../api/history'
import { useHistory } from '../api/useHistory'
import { useDay, useMaxRangeDays, useStore } from '../api/store'
import { RunLink } from '../components/RunLink'
import { Crumbs } from '../components/Crumbs'
import { Empty, Skeleton, Spark } from '../components/bits'
import { DayNotRead } from '../components/DayNotRead'
import { NeedsLevel, RangePicker, SyncedAgo, useLevel, useLevelKnown } from '../components/levels'
import { useAddressParams } from '../lib/addressParams'
import { ago, num, plural } from '../lib/format'
import { rangeAllowed, RANGE_HOURS, type RangeKey } from '../lib/range'
import { Card, CardAction, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { Badge, badgeVariants } from '@/components/ui/badge'
import { Button, buttonVariants } from '@/components/ui/button'
import { Popover, PopoverContent, PopoverTitle, PopoverTrigger } from '@/components/ui/popover'
import { SearchPick } from '../components/controls'

const pipelineBadge = (name: string) => (
  <Link key={name} to={`/pipelines/${name}`} className={badgeVariants({ variant: 'secondary' })} style={{ marginRight: 4, textDecoration: 'none' }}>
    {name}
  </Link>
)

/** The pipelines an error type hit: up to three, or two and a button that opens the rest, as one
 * type can hit every pipeline there is. */
function PipelinesHit({ names }: { names: string[] }) {
  if (names.length <= 3) return names.map(pipelineBadge)
  const rest = names.slice(2)
  return (
    <>
      {names.slice(0, 2).map(pipelineBadge)}
      <Popover>
        <PopoverTrigger render={<Button variant="ghost" size="xs" />}>and {rest.length} more</PopoverTrigger>
        <PopoverContent align="start">
          <PopoverTitle>{rest.length} more pipelines</PopoverTitle>
          <div className="flex max-h-72 flex-col items-start gap-1.5 overflow-y-auto p-1">{rest.map(pipelineBadge)}</div>
        </PopoverContent>
      </Popover>
    </>
  )
}

/** Error types across every pipeline, or of one: GET /analytics/errors (or the pipeline's own),
 * without history GET /stats/errors. */
export function Errors() {
  const executions = useStore((s) => s.executions)
  const pipelines = useStore((s) => s.pipelines)
  const { history } = useLevel()
  const known = useLevelKnown()
  // In the address, so Back from a job shows the same list.
  const [params, change] = useAddressParams()
  const range = (Object.keys(RANGE_HOURS) as RangeKey[]).find((r) => r === params.get('range')) ?? '24h'
  const pipeline = params.get('pipeline') ?? ''
  useDay(pipeline, known && !history)
  // Live: the manager's grouping of the last 24 hours, once it answered about this pipeline.
  const live = useStore((s) => s.source === 'live')
  const day = useStore((s) => (s.day_of === pipeline ? s.day : null))
  const dayError = useStore((s) => s.day_error)
  const set = (name: string, value: string) =>
    change((p) => {
      if (value) p.set(name, value)
      else p.delete(name)
    })
  const maxDays = useMaxRangeDays()
  const effective: RangeKey = rangeAllowed(range, history, maxDays) ? range : '24h'
  // With history on, the API's error types for the range (the demo makes its own).
  const read = useHistory(
    `errors ${effective} ${pipeline}`,
    () => historyRead.errors(effective, maxDays, pipeline),
    () => errorsExplorer(executions, effective).filter((r) => !pipeline || r.pipelines.includes(pipeline)),
    history,
    // While the page is open it goes on: a day as often as the rest of the console, more rarely.
    () => (effective === '24h' ? 15_000 : 60_000),
  )
  // Without it, the last 24 hours: null until the manager has answered.
  const lastDay = useMemo(() => {
    const all = live ? day && errorsFromManager(day.errors) : errorsExplorer(executions, '24h').map((r) => ({ ...r, failures: null }))
    return all && all.filter((r) => !pipeline || r.pipelines.includes(pipeline))
  }, [live, day, executions, pipeline])
  // null: there is no answer to show. The runs in hand are not those hours, so their sums must
  // not stand in for it.
  const answered = !known ? null : history ? read.data : lastDay
  const error = !known ? null : history ? read.error : live ? dayError : null
  const rows = answered ?? []
  const loaded = answered !== null || error !== null
  const trend = rows.some((r) => r.series.length > 0)
  const now = serverNow()
  // Without history nothing counts every attempt.
  const counted = rows.some((r) => r.failures !== null)
  const totalJobs = rows.reduce((a, r) => a + r.failed_jobs, 0)

  return (
    <>
      <Crumbs title="Errors" items={[{ label: 'Errors' }]} />
      <div className="page-head">
        <div>
          <h1>Errors</h1>
          <p>Every error type across pipelines: how often, since when, and a failing job to open.</p>
        </div>
        <div className="actions page-tools">
          <SyncedAgo />
          <SearchPick
            label="Pipeline"
            value={pipeline}
            onChange={(v) => set('pipeline', v)}
            options={[{ value: '', label: 'All pipelines' }, ...pipelines.map((p) => ({ value: p.name, label: p.name }))]}
          />
          <RangePicker value={effective} onChange={(r) => set('range', r === '24h' ? '' : r)} />
        </div>
      </div>

      {!history && <NeedsLevel need="history">Showing the last 24 hours, which is what Postgres still holds.</NeedsLevel>}

      <Card render={<section />} aria-labelledby="h-errors">
        <CardHeader>
          <CardTitle><h2 id="h-errors">Error types</h2></CardTitle>
          <CardDescription className="num">
            {answered === null ? (error === null ? 'reading' : 'not known') : `${plural(rows.length, 'type')} · ${plural(totalJobs, 'failed job')}`}
          </CardDescription>
          <CardAction>
            <span className="text-xs text-muted-foreground">Failed jobs = latest attempt per job{counted && ' · failures = every attempt'}</span>
          </CardAction>
        </CardHeader>
        {(answered !== null || !history) && <DayNotRead what={history ? 'The history' : 'The last 24 hours'} error={error} again={answered !== null} />}
        {!loaded ? (
          <CardContent>
            <Skeleton rows={6} />
          </CardContent>
        ) : answered === null ? (
          history && <Empty title="The history could not be read">{error}</Empty>
        ) : rows.length === 0 ? (
          <Empty title="No errors in this range">Widen the range or pick another pipeline.</Empty>
        ) : (
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead scope="col">Error</TableHead>
                  <TableHead scope="col" className="text-right">
                    Failed jobs
                  </TableHead>
                  {counted && (
                    <TableHead scope="col" className="text-right">
                      Failures
                    </TableHead>
                  )}
                  {trend && <TableHead scope="col">Per {effective === '24h' ? 'hour' : 'day'}</TableHead>}
                  <TableHead scope="col">Pipelines</TableHead>
                  <TableHead scope="col">Seen</TableHead>
                  <TableHead scope="col" />
                </TableRow>
              </TableHeader>
              <TableBody>
                {rows.map((r) => (
                  <TableRow key={r.error_type}>
                    <TableCell className="min-w-72">
                      <div className="flex flex-wrap items-center gap-2">
                        <span className="error-type">
                          <i aria-hidden="true" />
                          {r.error_type}
                        </span>
                        {!r.retried && <Badge variant="secondary">never retried</Badge>}
                      </div>
                      <span className="sub mono">{r.message}</span>
                    </TableCell>
                    <TableCell className="num text-right" style={{ fontWeight: 600 }}>
                      {num(r.failed_jobs)}
                    </TableCell>
                    {r.failures !== null && <TableCell className="num text-right">{num(r.failures)}</TableCell>}
                    {trend && (
                      <TableCell>
                        <Spark values={r.series} width={96} height={22} color="var(--fail)" />
                      </TableCell>
                    )}
                    <TableCell>
                      <PipelinesHit names={r.pipelines} />
                    </TableCell>
                    <TableCell className="num">
                      <span>last {ago(r.last_seen, now)}</span>
                      <span className="sub">
                        first {ago(r.first_seen, now)} ·{' '}
                        {/* Executions filters by failed jobs, not by the type of their error, and its range is of when
                            a run started: one from before this range can have failed in it, so no range is set. */}
                        {r.failed_jobs === 0 ? (
                          plural(r.affected_runs, 'run')
                        ) : (
                          <Link className="font-medium text-link hover:underline" title="All runs of these pipelines with failed jobs" to={`/executions?${new URLSearchParams([...r.pipelines.map((p) => ['pipeline', p]), ['jobs', 'failed']])}`}>
                            {plural(r.affected_runs, 'run')}
                          </Link>
                        )}
                      </span>
                    </TableCell>
                    <TableCell className="text-right">
                      {r.sample && (
                        <RunLink id={r.sample.execution_id} spot={{ view: 'errors', job: r.sample.job_id }} className={buttonVariants({ variant: 'outline', size: 'sm' })}>
                          Open a failing job <ArrowRight />
                        </RunLink>
                      )}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
        )}
      </Card>
    </>
  )
}
