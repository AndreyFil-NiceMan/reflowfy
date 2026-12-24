import { useState } from 'react'
import { Link } from 'react-router-dom'
import { ArrowRight } from 'lucide-react'
import type { ErrorRow } from '../api/analytics'
import { useCounted, useErrorsIn, useReach, useRuns } from '../api/runs'
import { useStatsOf, useStore } from '../api/store'
import type { Execution } from '../api/types'
import { Crumbs } from '../components/Crumbs'
import { Empty, Skeleton, useNow } from '../components/bits'
import { useLevel } from '../components/levels'
import { RunPanel } from '../components/RunPanel'
import { RunTimeline } from '../components/RunTimeline'
import { TimeRangeBar, rangeText, useTimeRange } from '../components/TimeRangeBar'
import { dayClock, num } from '../lib/format'
import { isIn, type Window } from '../lib/timeline'

export function Overview() {
  const pipelines = useStore((s) => s.pipelines)
  const schedules = useStore((s) => s.schedules)
  const { history } = useLevel()
  const now = useNow(5000)
  const time = useTimeRange(now, useReach())
  const read = useRuns(time.window, now)
  const counted = useCounted(time.window, time.following, now)
  const [opened, setOpened] = useState<Execution | null>(null)
  const [look, setLook] = useState<string[] | null>(null)
  useStatsOf(read.runs.filter((e) => isIn(e, time.window, now)))

  // The row as it is now; as it was when picked, once the range has moved off it.
  const open = opened && (read.runs.find((e) => e.execution_id === opened.execution_id) ?? opened)
  const close = () => {
    setOpened(null)
    if (open) document.querySelector<HTMLElement>(`[data-run="${CSS.escape(open.execution_id)}"]`)?.focus({ preventScroll: true })
  }
  const cut = !read.loading && !read.error && read.since > time.window[0]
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
      <RunTimeline
        runs={read.runs}
        since={read.since}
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
      {open && <RunPanel key={open.execution_id} e={open} pipeline={pipelines.find((p) => p.name === open.pipeline_name)} now={now} onClose={close} onZoom={time.show} />}
    </>
  )
}

function Errors({ window: view, following, label, runs, now, onLook }: { window: Window; following: boolean; label: string; runs: Execution[]; now: number; onLook: (pipelines: string[] | null) => void }) {
  const { rows, loading, error, data } = useErrorsIn(view, following, runs, now)
  return (
    <section className="panel" aria-labelledby="h-errors" data-guide="errors">
      <div className="panel-head">
        <h2 id="h-errors">Errors</h2>
        <span className="meta num">{label.toLowerCase()}, all pipelines</span>
        <div className="right">
          <Link to="/errors" className="btn btn-sm btn-ghost">
            All errors <ArrowRight size={13} aria-hidden="true" />
          </Link>
        </div>
      </div>
      {error ? (
        <Empty title="The errors could not be read">{error}</Empty>
      ) : loading && !data ? (
        <Skeleton rows={3} />
      ) : rows.length === 0 ? (
        <p className="empty">No job failed in this range.</p>
      ) : (
        <div className="table-wrap errors-wrap" onPointerLeave={() => onLook(null)}>
          <table className="table">
            <thead>
              <tr>
                <th scope="col">Error type</th>
                <th scope="col">Latest message</th>
                <th scope="col">Pipelines</th>
                <th scope="col">When</th>
                <th scope="col" className="r">
                  Failed jobs
                </th>
              </tr>
            </thead>
            <tbody>
              {rows.map((r) => (
                <tr key={r.error_type} onPointerEnter={() => onLook(r.pipelines)}>
                  <td>
                    <span className="error-type">
                      <i aria-hidden="true" />
                      {r.error_type}
                    </span>
                  </td>
                  <td className="error-latest">
                    {r.sample ? <Link to={`/executions/${r.sample.execution_id}?tab=errors`}>{r.message || 'Open the run'}</Link> : r.message}
                  </td>
                  <td>{r.pipelines.join(', ')}</td>
                  <td>
                    <Seen row={r} window={view} now={now} />
                  </td>
                  <td className="r num">
                    <b>{num(r.failed_jobs)}</b>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  )
}

/** From the first failure of a type to its last, over the part of the range that has passed. */
function Seen({ row, window: [from, to], now }: { row: ErrorRow; window: Window; now: number }) {
  const end = Math.min(to, now)
  const part = (t: number) => Math.min(Math.max((t - from) / (end - from), 0), 1) * 100
  const left = part(Date.parse(row.first_seen))
  const right = part(Date.parse(row.last_seen))
  return (
    <span className="error-seen num">
      <span className="error-seen-track" aria-hidden="true">
        <i style={{ left: `min(${left}%, 100% - 4px)`, width: `${right - left}%` }} />
      </span>
      last {dayClock(row.last_seen).replace(/^Today /, '')}
    </span>
  )
}
