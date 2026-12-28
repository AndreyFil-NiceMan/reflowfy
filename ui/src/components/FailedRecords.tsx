// The records a run's jobs set aside (on_error="keep"): which they are, and running only them again.
import { useState, type ReactNode } from 'react'
import * as live from '../api/live'
import { failedRecordsOf } from '../api/store'
import type { FailedRecord } from '../api/schema'
import type { Execution } from '../api/types'
import { useHistory } from '../api/useHistory'
import { num, shortId } from '../lib/format'
import { Empty, Skeleton } from './bits'
import type { SetSpot } from './ExecutionPanel'
import { Card, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'

/** What comes after the step, the record and the error's type, which the row already says. */
function reason({ error_message, error_type }: FailedRecord): string {
  const [said, ...rest] = error_message.split(`: ${error_type}: `)
  return rest.length > 0 ? rest.join(`: ${error_type}: `) : said
}

const RUNS = 'runs it again'

/** What became of the record: the job that was to run it again may wait, or not have sent it. */
function retried({ retry_job_id, retry_state }: FailedRecord): string {
  if (!retry_job_id) return 'waiting'
  if (retry_state === 'failed') return 'failed again'
  if (retry_state === 'cancelled') return 'cancelled'
  return retry_state === 'completed' || retry_state === 'deduplicated' ? 'ran it again' : RUNS
}

const AGAIN = 5_000

/** `none`: what is shown in place of the list when the run has none, but not before that is known. */
export function FailedRecords({ e, set, none }: { e: Execution; set: SetSpot; none: ReactNode }) {
  // Whether a listed record's new job has not ended yet. Only then do the jobs that ended say
  // something of the list: on a busy run their count moves all the time.
  const [following, setFollowing] = useState(false)
  const { completed, deduplicated, failed, cancelled } = e.jobs
  const { data, loading, error } = useHistory(
    `failed records ${e.execution_id}`,
    () => live.read.failedRecords(e.execution_id),
    () => failedRecordsOf(e),
    true,
    (rows) => (rows === null ? AGAIN : null),
    [e.records_failed, e.state, failed, ...(following ? [completed, deduplicated, cancelled] : [])].join(' '),
  )
  const follow = data?.some((r) => retried(r) === RUNS) ?? false
  if (follow !== following) setFollowing(follow)
  // Those put in a new job are listed too, so a run may have a list and none waiting.
  if (e.records_failed === 0 && !data?.length) return loading && none ? <Skeleton rows={3} /> : none
  return (
    <Card className="gap-0 pb-0" render={<section />} aria-labelledby="h-failed-records">
      <CardHeader className="pb-4">
        <CardTitle>
          <h3 id="h-failed-records">Failed records</h3>
        </CardTitle>
        <CardDescription className="num">
          {e.records_failed > 0 ? `${num(e.records_failed)} waiting to run again · ${e.records_failed === 1 ? 'its job went on without it' : 'their jobs went on without them'}` : 'none waiting to run again'}
        </CardDescription>
        {data && error && <p className="fail-text" role="alert">The list below is an earlier one. It could not be read again: {error}</p>}
      </CardHeader>
      {data ? (
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead scope="col">Record</TableHead>
              <TableHead scope="col">Error</TableHead>
              <TableHead scope="col">Job</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {data.map((r) => (
              <TableRow key={`${r.job_id} ${r.position}`}>
                <TableCell className="min-w-44 max-w-96 align-top whitespace-normal">
                  <span className="primary-cell mono wrap-anywhere">{r.record_key ?? `Record ${num(r.position + 1)}`}</span>
                  <span className="sub">
                    in <span className="mono wrap-anywhere">{r.transformation}</span>
                  </span>
                </TableCell>
                <TableCell className="align-top whitespace-normal">
                  <span className="font-semibold text-fail">{r.error_type}</span>
                  <span className="sub mono wrap-anywhere">{reason(r)}</span>
                </TableCell>
                <TableCell className="align-top">
                  <button type="button" className="copy mono" onClick={() => set({ job: r.retry_job_id ?? r.job_id })}>
                    {shortId(r.retry_job_id ?? r.job_id)}
                  </button>
                  <span className="sub">{retried(r)}</span>
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      ) : loading ? (
        <Skeleton rows={3} />
      ) : (
        <Empty title="The failed records could not be read">{error}</Empty>
      )}
      {data && data.length === live.FAILED_RECORDS_SHOWN && (
        <div className="table-foot">
          <span className="num">The first {num(live.FAILED_RECORDS_SHOWN)}, those still waiting first</span>
        </div>
      )}
    </Card>
  )
}
