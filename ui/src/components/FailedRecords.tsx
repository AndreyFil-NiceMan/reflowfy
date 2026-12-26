// The records a run's jobs set aside (on_error="keep"): which they are, and running only them again.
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

export function FailedRecords({ e, set }: { e: Execution; set: SetSpot }) {
  const { data, loading, error } = useHistory(
    `failed records ${e.execution_id} ${e.records_failed} ${e.state}`,
    () => live.read.failedRecords(e.execution_id),
    () => failedRecordsOf(e),
  )
  // Those that ran again are listed too, so a run may have a list and none waiting.
  if (e.records_failed === 0 && !data?.length) return null
  return (
    <Card className="gap-0 pb-0" render={<section />} aria-labelledby="h-failed-records">
      <CardHeader className="pb-4">
        <CardTitle>
          <h3 id="h-failed-records">Failed records</h3>
        </CardTitle>
        <CardDescription className="num">
          {e.records_failed > 0 ? `${num(e.records_failed)} waiting to run again · ${e.records_failed === 1 ? 'its job went on without it' : 'their jobs went on without them'}` : 'all ran again'}
        </CardDescription>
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
                  <span className="sub">{r.retry_job_id ? 'ran it again' : 'waiting'}</span>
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
