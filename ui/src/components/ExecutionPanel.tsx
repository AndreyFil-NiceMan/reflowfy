// A run beside the list it was opened from: how it went and why, and the way to its own page.
import { Link } from 'react-router-dom'
import { ArrowUpRight, ChevronRight, CircleAlert } from 'lucide-react'
import { useErrors, useStore, useWatchExecution } from '../api/store'
import { JOB_STATES, type Execution } from '../api/types'
import { ago, dayClock, duration, num, shortId, short, triggerLabel } from '../lib/format'
import { noJobs } from '../lib/noJobs'
import { Empty, JobFlow, NoJobsTag, ParamTags, Skeleton, StateBadge, stateLabel, useNow } from './bits'
import { Drawer } from './overlays'
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert'
import { buttonVariants } from '@/components/ui/button'
import { Card, CardAction, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'

const ERRORS_SHOWN = 3

/** `listed`: the run as the list has it, for one that only the history holds. */
export function ExecutionPanel({ id, listed, onClose }: { id: string | null; listed: Execution | undefined; onClose: () => void }) {
  const watch = useWatchExecution(id ?? '')
  const e = useStore((s) => s.executions.find((x) => x.execution_id === id)) ?? listed
  return (
    <Drawer
      open={id !== null}
      onClose={onClose}
      title={e?.pipeline_name ?? 'Execution'}
      sub={
        e && (
          <span className="mt-1 flex items-center gap-2">
            <StateBadge state={e.state} />
            {noJobs(e) === 'none' && <NoJobsTag />}
            <span className="mono">{shortId(e.execution_id)}</span>
            <span aria-hidden="true">·</span>
            <span>{triggerLabel(e.triggered_by)}</span>
          </span>
        )
      }
      actions={
        id && (
          <Link className={buttonVariants({ size: 'sm' })} to={`/executions/${id}`}>
            Open full page <ArrowUpRight />
          </Link>
        )
      }
    >
      {e ? <Body e={e} /> : watch === 'loading' ? <Skeleton rows={6} /> : <Empty title={`No execution ${shortId(id ?? '')} in this list`}>Its own page also looks in the history.</Empty>}
    </Drawer>
  )
}

function Body({ e }: { e: Execution }) {
  const pipeline = useStore((s) => s.pipelines.find((p) => p.name === e.pipeline_name))
  const errors = useErrors(e)
  const now = useNow(1000)
  const page = `/executions/${e.execution_id}`
  const begun = e.started_at ?? e.created_at
  const done = e.jobs.completed + e.jobs.failed + e.jobs.deduplicated
  return (
    <>
      {e.error_message && (
        <Alert variant={e.state === 'cancelled' ? 'warning' : 'destructive'}>
          <CircleAlert />
          <AlertTitle>{e.state === 'cancelled' ? 'Cancelled' : 'Failed'}</AlertTitle>
          <AlertDescription>{e.error_message}</AlertDescription>
        </Alert>
      )}

      <Card render={<section />} aria-labelledby="p-jobs">
        <CardHeader>
          <CardTitle><h3 id="p-jobs">Jobs</h3></CardTitle>
          <CardDescription className="num">
            {num(done)} of {num(e.total_jobs)} finished
          </CardDescription>
          <CardAction>
            <Link className={buttonVariants({ variant: 'ghost', size: 'sm' })} to={page}>
              See jobs <ChevronRight />
            </Link>
          </CardAction>
        </CardHeader>
        <CardContent className="grid gap-4">
          <JobFlow e={e} large />
          <ul className="run-states">
            {JOB_STATES.filter((s) => e.jobs[s] > 0).map((s) => (
              <li key={s}>
                <Link to={`${page}?jobs=${s}`}>
                  <i className={`seg-${s}`} aria-hidden="true" />
                  {stateLabel(s)} <b className={s === 'failed' ? 'num text-fail' : 'num'}>{num(e.jobs[s])}</b>
                </Link>
              </li>
            ))}
          </ul>
        </CardContent>
      </Card>

      <dl className="pipeline-facts">
        <div>
          <dt>Started</dt>
          <dd>{dayClock(begun)}</dd>
          <dd>{ago(begun)}</dd>
        </div>
        <div>
          <dt>{e.completed_at ? 'Took' : 'Running for'}</dt>
          <dd>{e.state === 'pending' ? '—' : duration((e.completed_at ? Date.parse(e.completed_at) : now) - Date.parse(begun))}</dd>
          <dd>{e.mode ?? ''}</dd>
        </div>
        <div>
          <dt>Records in</dt>
          <dd>{e.records_known ? short(e.records_in) : '—'}</dd>
          <dd>from {pipeline?.source.type ?? 'the source'}</dd>
        </div>
        <div>
          <dt>Records out</dt>
          <dd>{e.records_known ? short(e.records_out) : '—'}</dd>
          <dd>to {pipeline?.destination.type ?? 'the destination'}</dd>
        </div>
      </dl>

      {errors.length > 0 && (
        <Card className="gap-1 pb-1" render={<section />} aria-labelledby="p-errors">
          <CardHeader>
            <CardTitle><h3 id="p-errors">Errors</h3></CardTitle>
            <CardDescription className="num">{num(e.jobs.failed)} failed jobs</CardDescription>
            <CardAction>
              <Link className={buttonVariants({ variant: 'ghost', size: 'sm' })} to={`${page}?tab=errors`}>
                All errors <ChevronRight />
              </Link>
            </CardAction>
          </CardHeader>
          <ul className="err-list">
            {errors.slice(0, ERRORS_SHOWN).map((r) => (
              <li key={r.error_type}>
                <span className="error-type">
                  <i aria-hidden="true" />
                  {r.error_type}
                </span>
                <span className="num">{num(r.count)} jobs</span>
                <span className="sub mono">{r.message}</span>
              </li>
            ))}
          </ul>
        </Card>
      )}

      <Card render={<section />} aria-labelledby="p-about">
        <CardHeader>
          <CardTitle><h3 id="p-about">Started with</h3></CardTitle>
        </CardHeader>
        <CardContent>
          <dl className="kv">
            <dt>Pipeline</dt>
            <dd>
              <Link to={`/pipelines/${e.pipeline_name}`}>{e.pipeline_name}</Link>
            </dd>
            {e.reason && (
              <>
                <dt>Reason</dt>
                <dd>{e.reason}</dd>
              </>
            )}
            <dt>Parameters</dt>
            <dd>
              <ParamTags params={e.runtime_params} />
            </dd>
            {e.children.length > 0 && (
              <>
                <dt>Child runs</dt>
                <dd>
                  <Link to={`${page}?tab=lineage`}>{num(e.children.length)} started by its jobs</Link>
                </dd>
              </>
            )}
          </dl>
        </CardContent>
      </Card>
    </>
  )
}
