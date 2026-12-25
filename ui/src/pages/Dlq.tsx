import { useState } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import { CalendarPlus, Play, RotateCcw, X } from 'lucide-react'
import { ActionError, cancelDlq, dispatchDlq, useStore } from '../api/store'
import type { ArchivedDlqJob, DlqJob } from '../api/types'
import { RunLink } from '../components/RunLink'
import { Crumbs } from '../components/Crumbs'
import { Empty, ParamTags, StateBadge, useNow } from '../components/bits'
import { Dialog, useToast } from '../components/overlays'
import { QueueRun, type QueueFrom } from '../components/QueueRun'
import { stringify } from '../lib/exactJson'
import { ago, countdown, dayClock, num, shortId } from '../lib/format'
import { queuedLimits } from '../lib/limits'
import { Button } from '@/components/ui/button'
import { Card } from '@/components/ui/card'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'

/** The params as tags; a push run's records as their number, not one by one. */
function Params({ of }: { of: Record<string, unknown> }) {
  const { records, ...rest } = of
  return <ParamTags params={Array.isArray(records) ? { ...rest, records: `${num(records.length)} pushed` } : of} />
}

function Limits({ of }: { of: DlqJob | ArchivedDlqJob }) {
  const limits = queuedLimits(of)
  if (limits.length === 0) return <span className="dim">Pipeline’s own</span>
  return limits.map((l) => (
    <span key={l} className="num" style={{ display: 'block', whiteSpace: 'nowrap' }}>
      {l}
    </span>
  ))
}

function Reason({ of }: { of: DlqJob | ArchivedDlqJob }) {
  return (
    <>
      {of.reason ?? <span className="dim">None given</span>}
      {of.error && !of.execution_id && <span className="sub">Did not start: {of.error}</span>}
    </>
  )
}

export function Dlq() {
  const dlq = useStore((s) => s.dlq)
  const archive = useStore((s) => s.archive)
  const [params, setParams] = useSearchParams()
  const tab = params.get('tab') === 'archive' ? 'archive' : 'queue'
  const now = useNow(5000)
  const toast = useToast()
  const [confirm, setConfirm] = useState<DlqJob | null>(null)
  const [queueing, setQueueing] = useState<QueueFrom | null>(null)

  const queue = [...dlq].sort((a, b) => Date.parse(a.scheduled_for) - Date.parse(b.scheduled_for))

  return (
    <>
      <Crumbs title="DLQ" items={[{ label: 'DLQ' }]} />
      <div className="page-head">
        <div>
          <h1>DLQ</h1>
          <p>
            Runs queued for later, each with its own parameters, rate limits and reason. Despite the name it is not a failure sink: nothing lands here by itself. Due runs
            start on the scheduler’s next poll; runs of one pipeline with the same parameters and limits start as one execution.
          </p>
        </div>
        <div className="actions">
          <Button data-guide="queue-run" onClick={() => setQueueing({ kind: 'new' })}>
            <CalendarPlus /> Queue a run
          </Button>
        </div>
      </div>

      <Tabs value={tab} onValueChange={(t) => setParams(t === 'archive' ? { tab: 'archive' } : {}, { replace: true })}>
        <TabsList aria-label="DLQ">
          <TabsTrigger value="queue">
            Queued <span className="num text-xs font-normal text-muted-foreground">{dlq.length}</span>
          </TabsTrigger>
          <TabsTrigger value="archive">
            Archive <span className="num text-xs font-normal text-muted-foreground">{archive.length}</span>
          </TabsTrigger>
        </TabsList>
        <TabsContent value={tab} render={<Card />}>
          {tab === 'queue' ? (
            queue.length === 0 ? (
              <Empty
                title="Nothing queued"
                action={
                  <Button variant="outline" onClick={() => setQueueing({ kind: 'new' })}>
                    <CalendarPlus /> Queue a run
                  </Button>
                }
              >
                Queue a run of any pipeline with its parameters and a start time, for example to re-run a tenant once an upstream fix is out.
              </Empty>
            ) : (
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead scope="col">Runs at</TableHead>
                      <TableHead scope="col">Pipeline</TableHead>
                      <TableHead scope="col">Params</TableHead>
                      <TableHead scope="col">Limits</TableHead>
                      <TableHead scope="col">Reason</TableHead>
                      <TableHead scope="col" className="text-right">
                        <span className="sr-only">Actions</span>
                      </TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {queue.map((j) => {
                      const due = Date.parse(j.scheduled_for) <= now
                      return (
                        <TableRow key={j.job_id}>
                          <TableCell>
                            <span className="num">{dayClock(j.scheduled_for)}</span>
                            <span className="sub" style={due ? { color: 'var(--warn)', fontWeight: 600 } : undefined}>
                              {due ? 'Due: starts on the next poll' : `in ${countdown(j.scheduled_for, now)}`}
                            </span>
                          </TableCell>
                          <TableCell>
                            <Link className="primary-cell" to={`/pipelines/${j.pipeline_name}`}>
                              {j.pipeline_name}
                            </Link>
                            <span className="sub">queued {ago(j.created_at)}</span>
                          </TableCell>
                          <TableCell>
                            <Params of={j.job_payload} />
                          </TableCell>
                          <TableCell>
                            <Limits of={j} />
                          </TableCell>
                          <TableCell className="reason-cell min-w-36">
                            <Reason of={j} />
                          </TableCell>
                          <TableCell className="text-right">
                            <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
                              <Button
                                variant="outline" size="sm"
                                onClick={() => {
                                  dispatchDlq(j.job_id).then(
                                    (id) => toast('ok', <>Started {j.pipeline_name} now. <RunLink id={id}>Open execution</RunLink></>),
                                    (e: unknown) => toast('fail', e instanceof ActionError ? e.message : 'Could not start it.'),
                                  )
                                }}
                              >
                                <Play /> Run now
                              </Button>
                              <span className="danger-sep">
                                <Button variant="ghost" size="sm" onClick={() => setConfirm(j)}>
                                  <X /> Cancel…
                                </Button>
                              </span>
                            </div>
                          </TableCell>
                        </TableRow>
                      )
                    })}
                  </TableBody>
                </Table>
            )
          ) : archive.length === 0 ? (
            <Empty title="The archive is empty">Started and cancelled DLQ runs move here.</Empty>
          ) : (
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead scope="col">Archived</TableHead>
                    <TableHead scope="col">Pipeline</TableHead>
                    <TableHead scope="col">Outcome</TableHead>
                    <TableHead scope="col">Limits</TableHead>
                    <TableHead scope="col">Reason</TableHead>
                    <TableHead scope="col">Execution</TableHead>
                    <TableHead scope="col" className="text-right">
                      <span className="sr-only">Actions</span>
                    </TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {archive.map((a) => (
                    <TableRow key={a.job_id}>
                      <TableCell className="num">{dayClock(a.archived_at)}</TableCell>
                      <TableCell>
                        <span className="primary-cell">{a.pipeline_name}</span>
                        <span className="sub">
                          <Params of={a.job_payload} />
                        </span>
                      </TableCell>
                      <TableCell>
                        <StateBadge state={a.outcome === 'completed' ? 'completed' : a.outcome === 'failed' ? 'failed' : 'cancelled'} />
                      </TableCell>
                      <TableCell>
                        <Limits of={a} />
                      </TableCell>
                      <TableCell className="reason-cell min-w-36">
                        <Reason of={a} />
                      </TableCell>
                      <TableCell>
                        {a.execution_id ? (
                          <RunLink id={a.execution_id} className="mono">
                            {shortId(a.execution_id)}
                          </RunLink>
                        ) : (
                          <span className="dim whitespace-nowrap">None started</span>
                        )}
                      </TableCell>
                      <TableCell className="text-right">
                        <Button variant="outline" size="sm" onClick={() => setQueueing({ kind: 'queued', job: a })}>
                          <RotateCcw /> Queue again…
                        </Button>
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
          )}
        </TabsContent>
      </Tabs>

      <Dialog
        open={confirm !== null}
        onClose={() => setConfirm(null)}
        title="Cancel this queued run?"
        footer={
          <>
            <Button variant="outline" onClick={() => setConfirm(null)}>
              Keep it
            </Button>
            <Button
              variant="outline"
              onClick={() => {
                if (!confirm) return
                const job = confirm
                cancelDlq(job.job_id).then(
                  () => toast('ok', `Queued ${job.pipeline_name} run cancelled and archived.`),
                  (e: unknown) => toast('fail', e instanceof ActionError ? e.message : 'Could not cancel it.'),
                )
                setConfirm(null)
              }}
            >
              Cancel run
            </Button>
          </>
        }
      >
        {confirm && (
          <p>
            <strong>{confirm.pipeline_name}</strong> with <span className="mono">{stringify(confirm.job_payload)}</span> will not start. If the
            scheduler starts it in the meantime, the manager answers 400 and the run goes ahead.
          </p>
        )}
      </Dialog>

      <QueueRun from={queueing} onClose={() => setQueueing(null)} />
    </>
  )
}
