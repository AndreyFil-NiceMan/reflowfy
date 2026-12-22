import { Fragment } from 'react'
import { CircleAlert } from 'lucide-react'
import { useStore } from '../api/store'
import type { Job } from '../api/types'
import { duration, fullTime, num, stepModeLabel } from '../lib/format'
import { CopyText, StateBadge } from './bits'
import { JobTraceSection } from './JobTrace'

/** The v2 message the manager put on reflow.jobs for this job (no records travel on the wire). */
function jobMessage(job: Job, source: NonNullable<Job['source']>, pipelineName: string, params: Record<string, unknown>) {
  return {
    schema_version: 2,
    execution_id: job.execution_id,
    job_id: job.job_id,
    pipeline_name: pipelineName,
    source: { type: source.type, config: { slice: source.slice } },
    metadata: {
      runtime_params: params,
      batch_number: job.batch_number,
      ...(job.stats.retry_count > 0 ? { retry_count: job.stats.retry_count, is_retry: true } : {}),
    },
  }
}

/** The worker's log events for this job, in order, as the JSON formatter names them. */
function jobLog(job: Job): string[] {
  const s = job.stats
  // A row without created_at (an old manager) would make toISOString throw and take the page down.
  let t = Date.parse(job.created_at) || Date.parse(job.updated_at) || 0
  const at = (ms: number) => {
    t += ms
    return new Date(t).toISOString().slice(11, 23)
  }
  const out = [`${at(0)} INFO  job_claimed          attempt=${job.attempts} source=${job.source?.type}`]
  out.push(`${at(40)} INFO  records_fetched      count=${s.records_fetched}`)
  for (const st of s.steps) {
    out.push(`${at(st.duration_ms)} DEBUG transform_applied    step=${st.name} mode=${st.mode} in=${st.records_in} out=${st.records_out}`)
    const skipped = Object.values(st.skip_reasons).reduce((a, b) => a + b, 0)
    if (skipped > 0) out.push(`${at(1)} INFO  records_skipped      step=${st.name} count=${skipped}`)
  }
  for (const [step, n] of Object.entries(s.step_retries)) out.push(`${at(5)} INFO  step_retry           step=${step} retries=${n}`)
  if (s.records_deduplicated > 0) out.push(`${at(8)} INFO  records_deduplicated count=${s.records_deduplicated}`)
  if (s.skip_reason) out.push(`${at(2)} INFO  job_dropped          skip_reason="${s.skip_reason}"`)
  if (job.state === 'failed') {
    out.push(`${at(30)} ERROR job_failed           error_type=${job.error_type}`)
    if (s.retry_scheduled) out.push(`${at(1)} INFO  job_retry_scheduled  retry_in_seconds=${s.retry_in_seconds}`)
  } else if (job.state === 'completed' || job.state === 'deduplicated') {
    out.push(`${at(30)} INFO  job_${job.state}${' '.repeat(Math.max(1, 16 - job.state.length))}sent=${s.records_sent}`)
  }
  return out
}

function jobMetric(job: Job): string {
  const status = job.stats.skip_reason ? 'skipped' : job.stats.retry_scheduled ? 'retry_scheduled' : job.state
  return `reflowfy_jobs_processed_total{status="${status}"}`
}

/** What one job did: its outcome, records, steps, errors and trace. A job read from history has
 * no batch, source slice or message (Postgres held those); `traceOf` is its newest attempt when
 * `job` is an earlier one, since the trace panel offers every kept run of the job itself. */
export function JobDetail({ job, pipelineName, params, traceOf = job }: { job: Job; pipelineName?: string; params?: Record<string, unknown>; traceOf?: Job }) {
  const s = job.stats
  const demo = useStore((x) => x.source === 'mock')
  const reasons = Object.entries(s.record_skip_reasons)
  return (
    <>
      <div style={{ display: 'flex', gap: 8, alignItems: 'center', flexWrap: 'wrap' }}>
        <StateBadge state={job.state} />
        {s.retry_count > 0 && <span className="tag">{s.retry_count} retries by job_retry</span>}
        {Object.keys(s.step_retries).length > 0 && <span className="tag">step retries</span>}
      </div>

      {job.error_type && (
        <div className="callout callout-fail" style={{ display: 'grid', gap: 6 }}>
          <strong style={{ display: 'flex', gap: 8, alignItems: 'center' }}>
            <CircleAlert size={16} /> {job.error_type}
          </strong>
          <span className="mono" style={{ fontSize: 12 }}>{job.error_message}</span>
          {job.error_traceback && (
            <details>
              <summary style={{ cursor: 'pointer', fontSize: 13 }}>Traceback</summary>
              <pre className="code" style={{ marginTop: 8 }}>{job.error_traceback}</pre>
            </details>
          )}
        </div>
      )}

      <dl className="kv">
        <dt>Job ID</dt>
        <dd>
          <CopyText text={job.job_id} />
        </dd>
        {job.batch_number !== null && (
          <>
            <dt>Batch</dt>
            <dd className="num">{job.batch_number}</dd>
          </>
        )}
        <dt>Claims</dt>
        <dd className="num">{job.attempts} of 3 (JOB_MAX_ATTEMPTS)</dd>
        <dt>Created</dt>
        <dd className="num">{fullTime(job.created_at)}</dd>
        <dt>Last update</dt>
        <dd className="num">{fullTime(job.updated_at)}</dd>
        <dt>Took</dt>
        <dd className="num">{job.duration_ms ? duration(job.duration_ms) : '—'}</dd>
        {job.source && (
          <>
            <dt>Source slice</dt>
            <dd className="mono" style={{ fontSize: 12 }}>
              {job.source.type} · {job.source.slice}
            </dd>
          </>
        )}
        {Object.entries(job.payload_truncated).map(([where, length]) => (
          <Fragment key={where}>
            <dt>{where.split('.').pop()}</dt>
            <dd className="num">{num(length)} in the job; the first 20 are shown</dd>
          </Fragment>
        ))}
      </dl>

      <section className="section">
        <div className="section-head">
          <h3 style={{ fontSize: 14 }}>Records</h3>
        </div>
        <dl className="figures">
          <div className="figure">
            <dt>Fetched</dt>
            <dd className="num">{num(s.records_fetched)}</dd>
          </div>
          <div className="figure">
            <dt>Skipped</dt>
            <dd className="num">{num(s.records_skipped)}</dd>
          </div>
          <div className="figure">
            <dt>Deduplicated</dt>
            <dd className="num">{num(s.records_deduplicated)}</dd>
          </div>
          <div className="figure">
            <dt>Sent</dt>
            <dd className="num">{num(s.records_sent)}</dd>
          </div>
        </dl>
        {s.destination_type && (
          <p className="meta" style={{ marginTop: 8 }}>
            Sent to <span className="mono">{s.destination_type}</span>
            {s.destinations !== null && ` · ${num(s.destinations)} destination${s.destinations === 1 ? '' : 's'}`}
          </p>
        )}
      </section>

      <section className="section">
        <div className="section-head">
          <h3 style={{ fontSize: 14 }}>Steps</h3>
          <span className="meta">in the order they ran</span>
        </div>
        {s.steps.length === 0 ? (
          <p className="dim">This job has not run yet.</p>
        ) : (
          <ol className="steps" style={{ listStyle: 'none', margin: 0, padding: 0 }}>
            {s.steps.map((st, i) => (
              <li key={st.name} className="step">
                <span className="step-n" aria-hidden="true">{i + 1}</span>
                <div style={{ minWidth: 0 }}>
                  <div className="step-name">{st.name}</div>
                  <div className="step-sub num">
                    {stepModeLabel(st.mode)}
                    {st.concurrency ? ` · ${st.concurrency} at a time` : ''} · {num(st.records_in)} in → {num(st.records_out)} out
                  </div>
                  {Object.keys(st.skip_reasons).length > 0 && (
                    <ul className="reasons" aria-label="Skip reasons">
                      {Object.entries(st.skip_reasons).map(([r, n]) => (
                        <li key={r}>
                          <b className="num">{num(n)}</b> <span>{r}</span>
                        </li>
                      ))}
                    </ul>
                  )}
                </div>
                <span className="num dim">{duration(st.duration_ms)}</span>
              </li>
            ))}
          </ol>
        )}
        {reasons.length > 0 && <p className="dim" style={{ fontSize: 12 }}>Skip reasons are counted per step; record values live in the job’s record_skipped log lines.</p>}
      </section>

      {s.error_history.length > 0 && (
        <section className="section">
          <div className="section-head">
            <h3 style={{ fontSize: 14 }}>Error history</h3>
            <span className="meta">last 5 attempts</span>
          </div>
          <table className="table">
            <thead>
              <tr>
                <th scope="col">At</th>
                <th scope="col">Error</th>
              </tr>
            </thead>
            <tbody>
              {s.error_history.map((h, i) => (
                <tr key={i}>
                  <td className="num">{h.at ? new Date(h.at).toLocaleTimeString('en-GB') : '—'}</td>
                  <td>
                    <strong>{h.type}</strong>
                    <span className="sub mono">{h.message}</span>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </section>
      )}

      {Object.keys(s.step_retries).length > 0 && (
        <section className="section">
          <h3 style={{ fontSize: 14 }}>Step retries</h3>
          <dl className="kv">
            {Object.entries(s.step_retries).map(([k, v]) => (
              <div key={k} style={{ display: 'contents' }}>
                <dt className="mono">{k}</dt>
                <dd className="num">{v} retries inside the job</dd>
              </div>
            ))}
          </dl>
        </section>
      )}

      {Object.keys(s.started_pipelines).length > 0 && (
        <section className="section">
          <h3 style={{ fontSize: 14 }}>Pipelines this job started</h3>
          <dl className="kv">
            {Object.entries(s.started_pipelines).map(([k, v]) => (
              <div key={k} style={{ display: 'contents' }}>
                <dt>{k}</dt>
                <dd className="num">
                  {num(v.runs)} {v.runs === 1 ? 'run' : 'runs'}
                  {v.records !== null && ` · ${num(v.records)} records`}
                </dd>
              </div>
            ))}
          </dl>
        </section>
      )}

      <JobTraceSection key={job.job_id} job={traceOf} pipelineName={pipelineName} />

      {pipelineName && job.source && (
        <section className="section">
          <div className="section-head">
            <h3 style={{ fontSize: 14 }}>Message on reflow.jobs</h3>
            <span className="meta">schema v2 · no records on the wire</span>
          </div>
          <pre className="code">{JSON.stringify(jobMessage(job, job.source, pipelineName, params ?? {}), null, 2)}</pre>
        </section>
      )}

      {/* Made from the stats, for the demo only: a deployment's real lines are in its Kibana. */}
      {demo && (job.state === 'completed' || job.state === 'failed' || job.state === 'deduplicated' || job.state === 'running') && (
        <section className="section">
          <div className="section-head">
            <h3 style={{ fontSize: 14 }}>Worker log</h3>
            <span className="meta mono">{jobMetric(job)}</span>
          </div>
          <pre className="code code-log">{jobLog(job).join('\n')}</pre>
        </section>
      )}

      <section className="section">
        <h3 style={{ fontSize: 14 }}>Raw stats</h3>
        <details>
          <summary style={{ cursor: 'pointer', fontSize: 13, color: 'var(--ink-2)' }}>The job row’s stats JSON</summary>
          <pre className="code" style={{ marginTop: 8 }}>{JSON.stringify(s, null, 2)}</pre>
        </details>
      </section>
    </>
  )
}
