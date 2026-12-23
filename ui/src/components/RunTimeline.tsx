import { Link, useNavigate } from 'react-router-dom'
import type { Execution, Pipeline, Schedule } from '../api/types'
import { clock, duration, num } from '../lib/format'
import { jobCount } from '../lib/noJobs'

/**
 * Runs per pipeline on a shared time axis: the last six hours, then the next hour of
 * scheduled runs. A bar is one execution, coloured by its state; an outlined tick is a
 * scheduled run still to come.
 */

const PAST_H = 6
const FUTURE_H = 1
const HOUR = 3_600_000

const STATE_LABEL: Record<string, string> = {
  running: 'Running',
  pending: 'Planning',
  paused: 'Paused',
  completed: 'Completed',
  failed: 'Failed',
  cancelled: 'Cancelled',
}

export function RunTimeline({
  executions,
  pipelines,
  schedules,
  now,
}: {
  executions: Execution[]
  pipelines: Pipeline[]
  schedules: Schedule[]
  now: number
}) {
  const navigate = useNavigate()
  const start = now - PAST_H * HOUR
  const end = now + FUTURE_H * HOUR
  const span = end - start
  const pct = (t: number) => ((Math.min(Math.max(t, start), end) - start) / span) * 100

  const rows = pipelines
    .map((p) => {
      const runs = executions.filter((e) => {
        if (e.pipeline_name !== p.name) return false
        const from = Date.parse(e.created_at)
        const to = e.completed_at ? Date.parse(e.completed_at) : now
        return to >= start && from <= now
      })
      const next = schedules.filter((s) => s.pipeline_name === p.name && !s.paused && Date.parse(s.next_run_at) <= end)
      return { p, runs, next }
    })
    .filter((r) => r.runs.length > 0 || r.next.length > 0)
    .sort((a, b) => Number(b.runs.some((e) => !e.completed_at)) - Number(a.runs.some((e) => !e.completed_at)) || a.p.name.localeCompare(b.p.name))

  const ticks: number[] = []
  const firstTick = Math.ceil(start / HOUR) * HOUR
  for (let t = firstTick; t <= end; t += HOUR) if (Math.abs(t - now) > span * 0.05) ticks.push(t)

  return (
    <section className="panel timeline" aria-labelledby="h-timeline" data-guide="timeline">
      <div className="panel-head">
        <h2 id="h-timeline">Run timeline</h2>
        <span className="meta">
          last {PAST_H} hours and the next hour · {rows.length} pipelines
        </span>
        <div className="right">
          <ul className="timeline-legend" aria-label="Legend">
            <li>
              <i className="tl-completed" /> Completed
            </li>
            <li>
              <i className="tl-running" /> Running
            </li>
            <li>
              <i className="tl-failed" /> Failed
            </li>
            <li>
              <i className="tl-paused" /> Paused
            </li>
            <li>
              <i className="tl-scheduled" /> Scheduled
            </li>
          </ul>
        </div>
      </div>
      <div className="timeline-scroll">
        <div className="timeline-grid">
          <div className="tl-axis" aria-hidden="true">
            <span className="tl-label-col" />
            <div className="tl-track">
              {ticks.map((t) => (
                <span key={t} className="tl-tick" style={{ left: `${pct(t)}%` }}>
                  {clock(new Date(t).toISOString())}
                </span>
              ))}
              <span className="tl-now-label" style={{ left: `${pct(now)}%` }}>
                Now
              </span>
            </div>
          </div>
          {rows.map(({ p, runs, next }) => (
            <div key={p.name} className="tl-row">
              <div className="tl-label-col">
                <Link to={`/pipelines/${p.name}`} className="tl-name">
                  {p.name}
                </Link>
                <span className="tl-sub">{p.folder}/</span>
              </div>
              <div className="tl-track">
                {ticks.map((t) => (
                  <span key={t} className="tl-gridline" style={{ left: `${pct(t)}%` }} aria-hidden="true" />
                ))}
                <span className="tl-now" style={{ left: `${pct(now)}%` }} aria-hidden="true" />
                {runs.map((e) => {
                  const from = Date.parse(e.created_at)
                  const to = e.completed_at ? Date.parse(e.completed_at) : now
                  const left = pct(from)
                  const width = Math.max(pct(to) - left, 0.6)
                  const failedJobs = e.jobs.failed > 0 && e.state === 'running'
                  const label = `${e.pipeline_name}: ${STATE_LABEL[e.state] ?? e.state}, started ${clock(e.created_at)}, ${duration(to - from)}, ${jobCount(e)}${e.jobs.failed ? `, ${num(e.jobs.failed)} failed` : ''}`
                  return (
                    <button
                      key={e.execution_id}
                      type="button"
                      className={`tl-bar tl-${e.state}${failedJobs ? ' tl-has-fail' : ''}`}
                      style={{ left: `${left}%`, width: `${width}%` }}
                      title={label}
                      aria-label={label}
                      onClick={() => navigate(`/executions/${e.execution_id}`)}
                    />
                  )
                })}
                {next.map((s) => (
                  <span
                    key={s.schedule_name}
                    className="tl-bar tl-scheduled"
                    style={{ left: `${pct(Date.parse(s.next_run_at))}%` }}
                    title={`${s.pipeline_name} / ${s.schedule_name} at ${clock(s.next_run_at)}`}
                  />
                ))}
              </div>
            </div>
          ))}
        </div>
      </div>
    </section>
  )
}
