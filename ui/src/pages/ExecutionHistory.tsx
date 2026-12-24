import { useState } from 'react'
import { Link } from 'react-router-dom'
import { CircleAlert, History } from 'lucide-react'
import { call } from '../api/client'
import { jobAttempts } from '../api/history'
import { useHistory } from '../api/useHistory'
import { Crumbs } from '../components/Crumbs'
import { CopyText, Empty, NoJobsCallout, NoJobsTag, Skeleton, StateBadge } from '../components/bits'
import { JobDetail } from '../components/JobDetail'
import { JobLogs, KibanaLink, SyncedAgo } from '../components/levels'
import { Drawer } from '../components/overlays'
import { useAddressParams } from '../lib/addressParams'
import { duration, fullTime, num, shortId, triggerLabel } from '../lib/format'
import { Button, buttonVariants } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Card, CardAction, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { Pick, Stat } from '../components/controls'

const PAGE = 25
const OUTCOMES = ['all', 'completed', 'failed', 'deduplicated', 'skipped', 'cancelled'] as const

/** A run Postgres no longer holds (purged after its retention), read from ClickHouse history:
 * `GET /analytics/executions/{id}` and its jobs, one row per finished attempt. Nothing here
 * changes the run: retry and the other actions need the Postgres rows. */
export function ExecutionHistory({ id }: { id: string }) {
  const [params, change] = useAddressParams()
  const openJob = params.get('job')
  // Every finished attempt of the open job, newest first.
  const job = useHistory(`job ${openJob}`, () => jobAttempts(openJob ?? '', id), () => [], openJob !== null)
  const attempts = job.data ?? []
  const showJob = (job: string | null) =>
    change((p) => {
      if (job) p.set('job', job)
      else p.delete('job')
    })
  const [outcome, setOutcome] = useState<(typeof OUTCOMES)[number]>('all')
  // The cursors that led here, newest page first in time: [] is the first page.
  const [cursors, setCursors] = useState<string[]>([])
  const run = useHistory(`run ${id}`, () => call('GET /analytics/executions/{execution_id}', { execution_id: id }), () => null)
  const cursor = cursors.at(-1) ?? null
  const jobs = useHistory(
    `jobs ${id} ${outcome} ${cursor}`,
    () =>
      call('GET /analytics/executions/{execution_id}/jobs', { execution_id: id }, { query: { outcome: outcome === 'all' ? null : outcome, cursor, limit: PAGE } }),
    () => null,
    Boolean(run.data),
  )

  if (run.loading) {
    return (
      <>
        <Crumbs title="Execution" items={[{ label: 'Executions', to: '/executions' }, { label: shortId(id) }]} />
        <Skeleton rows={8} />
      </>
    )
  }
  if (!run.data) {
    return (
      <>
        <Crumbs title="Execution not found" items={[{ label: 'Executions', to: '/executions' }, { label: 'Not found' }]} />
        <Empty title={`No execution ${shortId(id)}`} action={<Link className={buttonVariants({ variant: 'outline' })} to="/executions">Back to executions</Link>}>
          {run.error ?? 'It is not in Postgres and not in the history.'}
        </Empty>
      </>
    )
  }

  const { execution: e, jobs_by_outcome: byOutcome, durations, slowest_jobs: slowest, failures } = run.data
  const begun = e.started_at ?? e.created_at
  // A run only completes on a whole plan: this one's held no job.
  const none = e.state === 'completed' && !e.total_jobs
  const pick = (o: (typeof OUTCOMES)[number]) => {
    setOutcome(o)
    setCursors([])
  }
  return (
    <>
      <Crumbs
        title={`${e.pipeline_name} ${shortId(e.execution_id)}`}
        items={[{ label: 'Executions', to: '/executions' }, { label: `${e.pipeline_name} · ${shortId(e.execution_id)}` }]}
      />
      <header className="exec-head">
        <div className="exec-title">
          <h1>{e.pipeline_name}</h1>
          <StateBadge state={e.state} />
          {none && <NoJobsTag />}
          {(e.depth ?? 0) > 0 && <Badge variant="secondary">depth {e.depth}</Badge>}
        </div>
        <div className="exec-meta">
          <span>
            Execution <CopyText text={e.execution_id} />
          </span>
          <span className="num">Started {fullTime(begun)}</span>
          {e.completed_at && <span className="num">Took {duration(Date.parse(e.completed_at) - Date.parse(begun))}</span>}
          {e.mode && <span>{e.mode === 'distributed' ? 'Distributed (Kafka + workers)' : 'Local (in-process)'}</span>}
          <span>{triggerLabel(e.triggered_by ?? null)}</span>
          <SyncedAgo />
          <KibanaLink filter={{ execution_id: e.execution_id }} from={begun} to={e.completed_at ?? null} />
        </div>
      </header>

      <Alert variant="warning" role="note">
        <History size={16} aria-hidden="true" />
        <AlertDescription>
          <strong>Shown from history.</strong> Postgres no longer holds this run, so it cannot be retried or changed.
        </AlertDescription>
      </Alert>
      {none && <NoJobsCallout state={e.state} />}
      {e.error_message && (
        <Alert variant={e.state === 'cancelled' ? 'warning' : 'destructive'}>
          <CircleAlert size={16} aria-hidden="true" />
          <AlertDescription>
            <strong>{e.state === 'cancelled' ? 'Cancelled.' : 'Failed.'}</strong> {e.error_message}
          </AlertDescription>
        </Alert>
      )}

      <div className="grid grid-cols-4 gap-4">
        <Stat name="Jobs" value={num(e.total_jobs ?? 0)} note={Object.entries(byOutcome)
              .map(([o, n]) => `${num(n)} ${o}`)
              .join(' · ') || (none ? 'none created' : 'none finished')} />
        <Stat name="Failures" value={num(failures)} note={<>every failed attempt, retried ones too</>} />
        <Stat name="Records out" value={num(e.records_out ?? 0)} note={<>of {num(e.records_in ?? 0)} in{e.records_skipped ? ` · ${num(e.records_skipped)} skipped` : ''}</>} />
        <Stat name="Job duration" value={durations.p50_ms === null ? '—' : duration(durations.p50_ms)} note={durations.p99_ms === null ? 'no job finished' : `median · p99 ${duration(durations.p99_ms)} · longest ${duration(durations.max_ms ?? 0)}`} />
      </div>

      <Card className="pb-0" render={<section />} aria-labelledby="h-hist-jobs">
        <CardHeader>
          <CardTitle><h2 id="h-hist-jobs">Jobs</h2></CardTitle>
          <CardDescription>one row per finished attempt, newest first</CardDescription>
          <CardAction>
            <Pick
              label="Outcome"
              value={outcome}
              onChange={(v) => pick(v as (typeof OUTCOMES)[number])}
              options={OUTCOMES.map((o) => ({ value: o, label: o === 'all' ? 'Every outcome' : o }))}
            />
          </CardAction>
        </CardHeader>
        {jobs.error ? (
          <Empty title="The jobs could not be read">{jobs.error}</Empty>
        ) : !jobs.data ? (
          <CardContent>
            <Skeleton rows={5} />
          </CardContent>
        ) : jobs.data.jobs.length === 0 ? (
          <p className="empty">No {outcome === 'all' ? '' : `${outcome} `}job in the history of this run.</p>
        ) : (
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead scope="col">Job</TableHead>
                <TableHead scope="col">Outcome</TableHead>
                <TableHead scope="col" className="text-right">
                  Records out
                </TableHead>
                <TableHead scope="col" className="text-right">
                  Took
                </TableHead>
                <TableHead scope="col">Finished</TableHead>
                <TableHead scope="col">Error</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {jobs.data.jobs.map((j) => (
                <TableRow key={`${j.job_id} ${j.completed_at}`}>
                  <TableCell>
                    <button className="copy primary-cell mono" onClick={() => showJob(j.job_id)} aria-label={`Open job ${shortId(j.job_id)}`}>
                      {shortId(j.job_id)}
                    </button>
                  </TableCell>
                  <TableCell>
                    {j.outcome}
                    {j.retry_count > 0 && <span className="sub">retry {j.retry_count}</span>}
                  </TableCell>
                  <TableCell className="num text-right">{num(j.records_output)}</TableCell>
                  <TableCell className="num text-right">{duration(j.duration_ms)}</TableCell>
                  <TableCell className="num">{fullTime(j.completed_at)}</TableCell>
                  <TableCell>
                    {j.error_type ? (
                      <>
                        <strong>{j.error_type}</strong>
                        <span className="sub mono">{j.error_message}</span>
                      </>
                    ) : (
                      (j.skip_reason ?? <span className="dim">—</span>)
                    )}
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        )}
        <div className="table-foot -mt-4">
          <span>{slowest.length > 0 && `Slowest job: ${duration(slowest[0].duration_ms)} (${shortId(slowest[0].job_id)})`}</span>
          <div className="right">
            <Button variant="outline" size="sm" disabled={cursors.length === 0} onClick={() => setCursors((c) => c.slice(0, -1))}>
              Newer
            </Button>
            <Button
              variant="outline" size="sm"
              disabled={!jobs.data?.next_cursor}
              onClick={() => {
                const next = jobs.data?.next_cursor
                if (next) setCursors((c) => [...c, next])
              }}
            >
              Older
            </Button>
          </div>
        </div>
      </Card>

      <Drawer
        open={openJob !== null}
        onClose={() => showJob(null)}
        title={openJob ? <span>Job <span className="mono">{shortId(openJob)}</span></span> : ''}
        copy={openJob ?? undefined}
        sub={`${e.pipeline_name} · from history`}
        actions={attempts.length > 0 && <JobLogs executionId={id} jobId={attempts[0].job_id} from={attempts.at(-1)!.created_at} to={attempts[0].updated_at} />}
      >
        {job.error ? (
          <Empty title="The job could not be read">{job.error}</Empty>
        ) : attempts.length > 0 ? (
          <JobDetail key={openJob} runs={attempts} pipelineName={e.pipeline_name} />
        ) : (
          <Skeleton rows={6} />
        )}
      </Drawer>
    </>
  )
}
