import { useState } from 'react'
import { Link } from 'react-router-dom'
import { ArrowRight } from 'lucide-react'
import type { ErrorRow } from '../api/errorRows'
import { useLevel } from '../api/level'
import { useCounted, useErrorsIn, useHistoryBack, usePostgresInstead, useReach, useRuns } from '../api/runs'
import { useMaxRangeDays, useStatsOf, useStore } from '../api/store'
import type { Execution } from '../api/types'
import { RunLink } from '../components/RunLink'
import { Crumbs } from '../components/Crumbs'
import { Empty, Skeleton } from '../components/bits'
import { DayNotRead } from '../components/DayNotRead'
import { JobsFinished } from '../components/JobsFinished'
import { RunPanel } from '../components/RunPanel'
import { RunTimeline } from '../components/RunTimeline'
import { TimeRangeBar, rangeText, useTimeRange } from '../components/TimeRangeBar'
import { dayClock, fewNames, num } from '../lib/format'
import { RANGE_HOURS, rangeAllowed, type RangeKey } from '../lib/range'
import { HOUR, isIn, type Window } from '../lib/timeline'
import { Card, CardAction, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { buttonVariants } from '@/components/ui/button'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'

export function Overview() {
  const pipelines = useStore((s) => s.pipelines)
  const schedules = useStore((s) => s.schedules)
  const { history } = useLevel()
  const time = useTimeRange(useReach())
  const { now } = time
  const read = useRuns(time.window, now)
  const counted = useCounted(time.window, time.following, read.runs, now)
  const instead = usePostgresInstead(time.window, now)
  useHistoryBack()
  const [opened, setOpened] = useState<Execution | null>(null)
  const [look, setLook] = useState<string[] | null>(null)
  useStatsOf(read.runs.filter((e) => isIn(e, time.window, now)))

  // The row as it is now; as it was when picked, once the range has moved off it.
  const open = opened && (read.runs.find((e) => e.execution_id === opened.execution_id) ?? opened)
  const close = () => {
    setOpened(null)
    if (open) document.querySelector<HTMLElement>(`[data-run="${CSS.escape(open.execution_id)}"]`)?.focus({ preventScroll: true })
  }
  const cut = !read.loading && !read.error && read.since > Math.max(time.window[0], now - time.reach)
  const note = read.error ? (
    <span className="fail">older runs could not be read: {read.error}</span>
  ) : read.loading ? (
    'reading older runs…'
  ) : cut ? (
    `runs back to ${dayClock(new Date(read.since).toISOString())}, zoom in for older ones`
  ) : null

  return (
    <>
      <Crumbs title="Overview" items={[{ label: 'Overview' }]} />
      <div className="page-head">
        <h1>Overview</h1>
        <TimeRangeBar time={time} history={history} />
      </div>
      {instead && (
        <p role="status" className="text-sm text-warn">
          The run history (ClickHouse) does not answer. This range is read from Postgres, which still holds the last 24 hours.
        </p>
      )}
      <JobsFinished counted={counted} time={time} />
      <RunTimeline
        runs={read.runs}
        counted={counted}
        note={note}
        pipelines={pipelines}
        schedules={schedules}
        time={time}
        selected={open?.execution_id ?? null}
        look={look}
        onOpen={(e) => (e.execution_id === open?.execution_id ? close() : setOpened(e))}
      />
      <Errors window={time.window} following={time.following} label={rangeText(time.range)} runs={read.runs} now={now} onLook={setLook} />
      {open && <RunPanel key={open.execution_id} e={open} pipeline={pipelines.find((p) => p.name === open.pipeline_name)} onClose={close} onZoom={time.show} />}
    </>
  )
}

function Errors({ window: view, following, label, runs, now, onLook }: { window: Window; following: boolean; label: string; runs: Execution[]; now: number; onLook: (pipelines: string[] | null) => void }) {
  const { data: rows, counting, error } = useErrorsIn(view, following, runs, now)
  const { history } = useLevel()
  const maxDays = useMaxRangeDays()
  // The shortest range of the Errors page that holds this one, or the longest it has here.
  const ranges = (Object.keys(RANGE_HOURS) as RangeKey[]).filter((r) => rangeAllowed(r, history, maxDays))
  const range = ranges.find((r) => now - view[0] <= RANGE_HOURS[r] * HOUR) ?? ranges.at(-1)
  return (
    <Card render={<section />} aria-labelledby="h-errors" data-guide="errors">
      <CardHeader>
        <CardTitle><h2 id="h-errors">Errors</h2></CardTitle>
        <CardDescription className="num">{label.toLowerCase()}, all pipelines</CardDescription>
        <CardAction>
          <Link to={range === '24h' ? '/errors' : `/errors?range=${range}`} className={buttonVariants({ variant: 'ghost', size: 'sm' })}>
            All errors <ArrowRight aria-hidden="true" />
          </Link>
        </CardAction>
      </CardHeader>
      {rows && <DayNotRead what="The errors" error={error} again />}
      {/* That none failed is said of this range only, not of the one before. */}
      {!rows || (counting && rows.length === 0) ? (
        error ? <Empty title="The errors could not be read">{error}</Empty> : <Skeleton rows={3} />
      ) : rows.length === 0 ? (
        <p className="empty">No job failed in this range.</p>
      ) : (
        <div className="errors-wrap" aria-busy={counting} onPointerLeave={() => onLook(null)}>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead scope="col">Error type</TableHead>
                <TableHead scope="col">Latest message</TableHead>
                <TableHead scope="col">Pipelines</TableHead>
                <TableHead scope="col">When</TableHead>
                <TableHead scope="col" className="text-right">
                  Failed jobs
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {rows.map((r) => (
                <TableRow key={r.error_type} onPointerEnter={() => onLook(r.pipelines)}>
                  <TableCell>
                    <span className="error-type">
                      <i aria-hidden="true" />
                      {r.error_type}
                    </span>
                  </TableCell>
                  <TableCell className="error-latest">
                    {r.sample ? <RunLink id={r.sample.execution_id} spot={{ view: 'errors' }}>{r.message || 'Open the run'}</RunLink> : r.message}
                  </TableCell>
                  <TableCell>{fewNames(r.pipelines)}</TableCell>
                  <TableCell>
                    <When row={r} />
                  </TableCell>
                  <TableCell className="num text-right">
                    <b>{num(r.failed_jobs)}</b>
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </div>
      )}
    </Card>
  )
}

/** How a type's failures are spread over the part of the range that has passed. */
function When({ row }: { row: ErrorRow }) {
  const most = Math.max(...row.series)
  return (
    <span className="error-when num">
      {row.series.length > 0 && (
        <span className="error-when-bars" aria-hidden="true">
          {row.series.map((n, i) => (
            <i key={i} style={{ height: n > 0 ? `${Math.max((n / most) * 100, 14)}%` : 0 }} />
          ))}
        </span>
      )}
      last {dayClock(row.last_seen).replace(/^Today /, '')}
    </span>
  )
}
