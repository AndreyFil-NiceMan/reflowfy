import { useState } from 'react'
import { jobTrace } from '../api/analytics'
import * as history from '../api/history'
import { useStore } from '../api/store'
import type { JobTrace } from '../api/schema'
import type { Job } from '../api/types'
import { useHistory } from '../api/useHistory'
import { duration, shortId } from '../lib/format'
import { spanRows } from '../lib/spans'
import { Skeleton } from './bits'
import { KibanaLink, NeedsLevel, useLevel } from './levels'

const FINISHED = new Set(['completed', 'failed', 'deduplicated'])

/** Its spans are still on the way: ask again soon. */
const notArrived = (t: JobTrace | null) => (t && !t.available && t.trace_id ? 5_000 : null)

/** What the job did, span by span (GET /analytics/jobs/{id}/trace), and its log lines. */
export function JobTraceSection({ job, pipelineName }: { job: Job; pipelineName?: string }) {
  const p = useStore((s) => s.pipelines.find((x) => x.name === pipelineName))
  const { telemetry } = useLevel()
  // The run looked at, when the job had several; null: the newest.
  const [chosen, setChosen] = useState<string | null>(null)
  const done = FINISHED.has(job.state)
  const read = useHistory(
    `trace ${job.job_id} ${job.state} ${job.updated_at} ${chosen}`,
    () => history.jobTrace(job.job_id, chosen),
    () => jobTrace(job, p),
    telemetry,
    notArrived,
  )
  const trace = read.data
  const traces = trace?.traces ?? []
  const last = job.stats.trace_id
  // Only failed runs are always kept: what is shown may not be how the job ended.
  const lastDropped = last !== null && traces.length > 0 && !traces.some((t) => t.trace_id === last)
  return (
    <section className="section" aria-labelledby="h-trace">
      <div className="section-head">
        <h3 id="h-trace" style={{ fontSize: 14 }}>Trace</h3>
        {trace?.trace_id && (
          <span className="meta mono" title={trace.trace_id}>
            {trace.trace_id.slice(0, 16)}…
          </span>
        )}
        <div className="right">
          <KibanaLink filter={{ job_id: job.job_id }} from={job.created_at} to={done ? job.updated_at : null} />
        </div>
      </div>
      {traces.length > 1 && (
        <div className="segmented" role="group" aria-label="Runs of this job">
          {traces.map((t) => (
            <button key={t.trace_id} type="button" aria-pressed={t.trace_id === trace?.trace_id} onClick={() => setChosen(t.trace_id)}>
              {t.trace_id === last ? 'Last run' : `Earlier run ${shortId(t.trace_id)}`}
              {t.error_type && ` · ${t.error_type}`}
            </button>
          ))}
        </div>
      )}
      {lastDropped && (
        <p className="dim" style={{ fontSize: 13 }}>The last run’s trace was not kept (sampling). This is an earlier run, which failed.</p>
      )}
      {!telemetry ? (
        <NeedsLevel need="telemetry">The source → steps → destinations waterfall comes from the job’s trace.</NeedsLevel>
      ) : read.error ? (
        <p className="fail-text" style={{ fontSize: 13 }}>The trace could not be read: {read.error}</p>
      ) : !trace ? (
        <Skeleton rows={4} />
      ) : trace.available ? (
        <Waterfall trace={trace} />
      ) : (
        <p className="dim" style={{ fontSize: 13 }}>No trace to show: {trace.reason}.</p>
      )}
    </section>
  )
}

/** A span may take microseconds; "0 ms" would read as nothing happened. */
const took = (ms: number) => (ms < 1 ? '<1 ms' : duration(ms))

function Waterfall({ trace }: { trace: JobTrace }) {
  const spans = trace.spans ?? []
  const total = Math.max(1, ...spans.map((s) => s.offset_ms + s.duration_ms))
  return (
    <>
      <div className="waterfall" role="table" aria-label="Spans of this job">
        <div className="wf-head" role="row">
          <span role="columnheader">Span</span>
          <span role="columnheader">0 → {took(total)}</span>
        </div>
        {spanRows(spans).map(({ span, depth, status, attrs, events }) => (
          <div key={span.span_id} className={`wf-row wf-${status}`} role="row">
            <div className="wf-name" role="cell" style={{ paddingLeft: depth * 14 }}>
              <span className="wf-label" title={span.name}>{span.name}</span>
              <span className="wf-attrs mono" title={attrs}>{attrs}</span>
              {events.map((text, i) => (
                <span key={i} className="wf-event">
                  {text}
                </span>
              ))}
            </div>
            <div className="wf-track" role="cell">
              <span
                className="wf-bar"
                style={{ left: `${Math.min(99.2, (span.offset_ms / total) * 100)}%`, width: `${Math.max(0.8, (span.duration_ms / total) * 100)}%` }}
              />
              <span className="wf-dur num">{took(span.duration_ms)}</span>
            </div>
          </div>
        ))}
      </div>
      {trace.truncated && <p className="dim" style={{ fontSize: 13 }}>Only the first {spans.length} spans are shown.</p>}
    </>
  )
}
