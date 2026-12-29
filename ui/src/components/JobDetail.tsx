import { Fragment, useState, type ReactNode } from 'react'
import { ChevronRight, CircleAlert } from 'lucide-react'
import { jobTrace } from '../api/analytics'
import * as history from '../api/history'
import type { JobTrace } from '../api/schema'
import { useStore } from '../api/store'
import type { Job } from '../api/types'
import { useHistory } from '../api/useHistory'
import { stringify } from '../lib/exactJson'
import { duration, fullTime, num, plural } from '../lib/format'
import { attemptsOf, jobSteps, optionalFailed, ranAgain, recordsOf, underWay, type StepRow } from '../lib/jobSteps'
import { isJobOver } from '../lib/states'
import { CopyText, StateBadge } from './bits'
import { useLevel } from './levels'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Segmented } from './controls'
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from '@/components/ui/collapsible'

/** Its spans are still on the way: ask again soon. */
const notArrived = (t: JobTrace | null) => (t && !t.available && t.trace_id ? 5_000 : null)

/** A step may take microseconds; "0 ms" would read as nothing happened. */
const took = (ms: number) => (ms < 1 ? '<1 ms' : duration(ms))

/** What one job did, attempt by attempt. `runs`: the job as it is now, or, for a run read from
 * the history, each finished attempt it holds, newest first (no batch, source slice or message:
 * Postgres held those). */
export function JobDetail({ runs, pipelineName }: { runs: Job[]; pipelineName?: string }) {
  const job = runs[0]
  const pipeline = useStore((s) => s.pipelines.find((x) => x.name === pipelineName))
  const { telemetry } = useLevel()
  // The attempt looked at; null: the newest, also when another one begins.
  const [chosen, setChosen] = useState<string | null>(null)

  const read = (traceId: string | null) => [`trace ${job.job_id} ${job.state} ${job.updated_at} ${traceId}`, () => history.jobTrace(job.job_id, traceId), () => jobTrace(job, pipeline)] as const
  const newest = useHistory(...read(null), telemetry, notArrived)
  const kept = newest.data?.traces ?? []
  const attempts = attemptsOf(runs, kept)
  const attempt = attempts.find((a) => a.key === chosen) ?? attempts[0]
  // The API answers with the newest trace kept, which may be of another attempt.
  const isNewest = attempt.trace_id !== null && attempt.trace_id === newest.data?.trace_id
  const ask = !isNewest && kept.some((t) => t.trace_id === attempt.trace_id)
  const picked = useHistory(...read(attempt.trace_id), telemetry && ask, notArrived)
  const answer = isNewest || !newest.data ? newest : ask ? picked : null
  const trace = answer?.data?.available ? answer.data : null

  const { rows, total, timed } = jobSteps(attempt.own, trace?.spans ?? null, pipeline)
  // What the row saved of this attempt: nothing yet while a retry runs.
  const own = attempt.own && !underWay(attempt.own) ? attempt.own : null
  const s = own?.stats
  const root = trace?.spans?.find((x) => x.name === 'process_job')
  const ms = own ? own.duration_ms : (root?.duration_ms ?? null)
  const at = attempt.at ?? root?.started_at
  const lost = own && optionalFailed(own)
  // An attempt of the history is printed as the history has it: it keeps the row's stats as
  // columns of its own.
  const stored = attempt.own && (attempt.own.stored === undefined ? attempt.own.stats : attempt.own.stored)
  const past = attempt.own?.batch_number === null
  const state = attempt.own?.state ?? (attempt.failed ? 'failed' : 'completed')

  let note = 'Click a step for its details'
  if (!timed && rows.length > 0) {
    const why = !telemetry
      ? 'Tracing is off'
      : answer?.error
        ? `The trace could not be read (${answer.error})`
        : answer?.loading
          ? 'Reading the trace'
          : answer?.data?.trace_id
            ? 'The trace has not arrived yet'
            : 'This attempt’s trace was not kept'
    note = `${why}: bars show the order, not the exact start`
  }

  return (
    <>
      {attempts.length > 1 && (
        <Segmented
          aria-label="Attempts of this job"
          className="h-auto! flex-wrap *:h-[26px]!"
          value={attempt.key}
          choices={attempts.map((a) => ({ value: a.key, label: a.label }))}
          onChange={(key) => setChosen(key === attempts[0].key ? null : key)}
        />
      )}

      <div className="job-outcome">
        <StateBadge state={state} />
        {ms ? <strong className="num">{duration(ms)}</strong> : null}
        {at && <span className="num dim">{fullTime(at)}</span>}
        {own && own.stats.records_fetched > 0 && <p className="num">{recordsOf(own).join(' · ')}</p>}
        {lost && <p style={{ color: 'var(--warn)' }}>{lost}. An optional destination does not fail the job.</p>}
        {attempt.own?.error_type === null && attempt.own.error_message && <p>{attempt.own.error_message}</p>}
        {s?.skip_reason && <p>Dropped by the pipeline: {s.skip_reason}</p>}
      </div>

      {attempt.error && (
        <Alert variant="destructive">
          <CircleAlert size={16} aria-hidden="true" />
          <AlertDescription className="job-error">
            <strong>{attempt.error.type}</strong>
            {attempt.error.message && <p className="mono">{attempt.error.message}</p>}
            {attempt !== attempts[0] && <p>{attempt.next ?? ranAgain(root?.attributes.outcome)}</p>}
            {s?.retry_scheduled && job.state === 'pending' && s.retry_in_seconds !== null && <p>Runs again {duration(s.retry_in_seconds * 1000)} after it failed.</p>}
            {attempt.own?.error_traceback && (
              <Collapsible>
                <CollapsibleTrigger className="group flex cursor-pointer items-center gap-1 font-medium text-foreground">
                  <ChevronRight size={14} className="transition-transform group-data-[panel-open]:rotate-90" aria-hidden="true" /> Traceback
                </CollapsibleTrigger>
                <CollapsibleContent>
                  <pre className="code">{attempt.own.error_traceback}</pre>
                </CollapsibleContent>
              </Collapsible>
            )}
          </AlertDescription>
        </Alert>
      )}

      <section className="section" aria-labelledby="h-steps">
        <div className="section-head">
          <h3 id="h-steps" style={{ fontSize: 14 }}>Steps</h3>
          {rows.length > 0 && <span className="meta job-steps-note">{note}</span>}
        </div>
        {rows.length > 0 ? (
          <ol className="job-steps">
            {rows.map((r) => (
              <Step key={`${attempt.key} ${r.key}`} row={r} total={total} />
            ))}
          </ol>
        ) : (
          <p className="dim">{noSteps(attempt.own, attempt === attempts[0], telemetry, answer)}</p>
        )}
        {trace?.truncated && <p className="dim job-steps-note">The trace is long: only its first {num(trace.spans?.length ?? 0)} parts were read.</p>}
      </section>

      {s && Object.keys(s.started_pipelines).length > 0 && (
        <section className="section">
          <h3 style={{ fontSize: 14 }}>Pipelines this job started</h3>
          <dl className="kv">
            {Object.entries(s.started_pipelines).map(([name, v]) => (
              <Fragment key={name}>
                <dt>{name}</dt>
                <dd className="num">
                  {plural(v.runs, 'run')}
                  {v.records !== null && ` · ${plural(v.records, 'record')}`}
                </dd>
              </Fragment>
            ))}
          </dl>
        </section>
      )}

      <div className="folds">
        <Fold title="Job details" sub="ID, claims, times">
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
            <dd className="num">{job.attempts}</dd>
            <dt>Created</dt>
            <dd className="num">{fullTime(job.created_at)}</dd>
            <dt>Last update</dt>
            <dd className="num">{fullTime(job.updated_at)}</dd>
            {job.source && (
              <>
                <dt>Source slice</dt>
                <dd className="mono">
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
            {attempt.trace_id && (
              <>
                <dt>Trace ID</dt>
                <dd>
                  <CopyText text={attempt.trace_id} />
                </dd>
              </>
            )}
          </dl>
        </Fold>
        {job.payload && (
          <Fold title="Job message" sub="what the worker was given; credentials masked, long lists cut">
            <pre className="code">{stringify(job.payload, 2)}</pre>
          </Fold>
        )}
        {stored && (
          <Fold title={past ? 'History row' : 'Raw stats'} sub={past ? 'this attempt as the run history keeps it' : 'the stored JSON'}>
            <pre className="code">{stringify(stored, 2)}</pre>
          </Fold>
        )}
      </div>
    </>
  )
}

function noSteps(own: Job | null, last: boolean, telemetry: boolean, trace: { loading: boolean; error: string | null } | null): string {
  if (own && last && !isJobOver(own.state)) return own.state === 'running' ? 'Running now. Its steps are saved when it ends.' : 'This job has not run yet.'
  if (own?.state === 'cancelled' && own.attempts === 0) return 'Cancelled before it ran.'
  if (own) return 'No step was saved for this attempt.'
  if (!telemetry) return 'The steps of an earlier attempt come from its trace, and tracing is off on this deployment.'
  if (trace?.loading) return 'Reading the trace…'
  if (trace?.error) return `The trace could not be read: ${trace.error}`
  return 'The steps of an earlier attempt come from its trace, and this one’s is not available.'
}

function Fold({ title, sub, children }: { title: string; sub: string; children: ReactNode }) {
  return (
    <Collapsible className="border-b last:border-b-0">
      <CollapsibleTrigger className="group/fold flex w-full items-center gap-2 py-2.5 text-left hover:text-foreground">
        <ChevronRight className="size-4 shrink-0 text-muted-foreground transition-transform group-data-panel-open/fold:rotate-90" aria-hidden="true" />
        <strong className="font-medium">{title}</strong> <span className="dim">{sub}</span>
      </CollapsibleTrigger>
      <CollapsibleContent className="pb-4 pl-6">{children}</CollapsibleContent>
    </Collapsible>
  )
}

function Bar({ start, ms, total }: { start: number | null; ms: number | null; total: number }) {
  return (
    <span className="js-track" aria-hidden="true" style={ms === null ? { visibility: 'hidden' } : undefined}>
      {start !== null && ms !== null && (
        <span className="js-bar" style={{ left: `${Math.min(99.2, (start / total) * 100)}%`, width: `${Math.max(0.8, (ms / total) * 100)}%` }} />
      )}
    </span>
  )
}

function Step({ row, total }: { row: StepRow; total: number }) {
  const [open, setOpen] = useState<boolean | null>(null)
  const details = row.details.length > 0 || row.sends.length > 0
  // The one that failed is open until the reader closes it.
  const shown = details && (open ?? row.status === 'failed')
  const { records_in: from, records_out: to } = row
  return (
    <li className={`js js-${row.status}`}>
      <button type="button" className="js-row" aria-expanded={details ? shown : undefined} disabled={!details} onClick={() => setOpen(!shown)}>
        <span className="js-name">
          <ChevronRight size={14} aria-hidden="true" />
          <span>
            {row.name}
            {row.tag && <span className={`js-tag ${row.warn ? 'js-warn' : ''}`}>{row.tag}</span>}
          </span>
        </span>
        <span className="js-records num">{to === null ? (from === null ? '' : num(from)) : from === null || from === to ? num(to) : `${num(from)} → ${num(to)}`}</span>
        <Bar start={row.start} ms={row.ms} total={total} />
        <span className="js-took num">{row.ms === null ? '' : took(row.ms)}</span>
      </button>
      {shown && (
        <div className="js-details">
          {row.sends.map((x) => (
            <div key={x.key} className={`js-send ${x.failed ? 'js-failed' : ''}`}>
              <span className="js-name mono">{x.name}</span>
              <span className="js-records num">{x.records === null ? '' : num(x.records)}</span>
              <Bar start={x.start} ms={x.ms} total={total} />
              <span className="js-took num">{took(x.ms)}</span>
            </div>
          ))}
          {row.details.length > 0 && (
            <dl>
              {row.details.map(([label, text], i) => (
                <Fragment key={i}>
                  <dt>{label}</dt>
                  <dd>{text}</dd>
                </Fragment>
              ))}
            </dl>
          )}
        </div>
      )}
    </li>
  )
}
