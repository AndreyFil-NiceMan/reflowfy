import { useState, type ReactNode } from 'react'
import { Link } from 'react-router-dom'
import { CalendarPlus, Play, RotateCcw, X } from 'lucide-react'
import { cancelDlq, dispatchDlq, failure, useStore } from '../api/store'
import type { ArchivedDlqJob, DlqJob, Execution } from '../api/types'
import { RunLink } from '../components/RunLink'
import { Crumbs } from '../components/Crumbs'
import { Empty, ParamTags, StateBadge, useNow } from '../components/bits'
import { Dialog, useToast } from '../components/overlays'
import { QueueRun, type QueueFrom } from '../components/QueueRun'
import { useAddressParams } from '../lib/addressParams'
import { ago, countdown, dayClock, num, shortId } from '../lib/format'
import { queuedLimits } from '../lib/limits'
import { recordCount } from '../lib/runForm'
import { Badge } from '@/components/ui/badge'
import { Button, buttonVariants } from '@/components/ui/button'
import { Card } from '@/components/ui/card'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'

/** The params as tags; a push run's records as their number, not one by one. */
function Params({ of }: { of: Record<string, unknown> }) {
  const { records, ...rest } = of
  const count = recordCount(records)
  return <ParamTags params={count === undefined ? of : { ...rest, records: `${num(count)} pushed` }} />
}

function Limits({ of }: { of: DlqJob | ArchivedDlqJob }) {
  const limits = queuedLimits(of)
  if (limits.length === 0) return <span className="dim">Pipeline’s own</span>
  return limits.map((l) => (
    <span key={l} className="num block max-w-44 truncate" title={l}>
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

/** Taken off the queue means only that its run was started: how that goes, the run itself says. */
function Outcome({ of, run }: { of: ArchivedDlqJob; run: Execution | undefined }) {
  if (of.outcome !== 'completed') return <StateBadge state={of.outcome} />
  return run ? <StateBadge state={run.state} /> : <Badge variant="outline">Started</Badge>
}

/** Under a list that is not all there is. */
function Cut({ shown, unread, children }: { shown: number; unread: number; children: ReactNode }) {
  if (unread === 0) return null
  return (
    <p className="border-t px-4 py-3 text-xs text-muted-foreground">
      Showing {num(shown)} of {num(shown + unread)}. {children}
    </p>
  )
}

/** An entry that was started or cancelled here. */
interface Acted {
  job: DlqJob
  word: string
  busy?: boolean
  refused?: boolean
  run?: string
}

export function Dlq() {
  const dlq = useStore((s) => s.dlq)
  const archive = useStore((s) => s.archive)
  const unread = useStore((s) => s.dlq_unread)
  const archiveUnread = useStore((s) => s.archive_unread)
  const executions = useStore((s) => s.executions)
  const [params, change] = useAddressParams()
  const tab = params.get('tab') === 'archive' ? 'archive' : 'queue'
  const now = useNow(5000)
  const toast = useToast()
  const [confirm, setConfirm] = useState<DlqJob | null>(null)
  const [queueing, setQueueing] = useState<QueueFrom | null>(null)

  // Their rows stay while the list is open: with the row gone, the next one is under the pointer,
  // and a second click starts that run.
  const [acted, setActed] = useState<Record<string, Acted>>({})
  const act = async (job: DlqJob, busy: string, done: string, send: () => Promise<string | void>, say: (run: string) => ReactNode) => {
    const put = (a: Omit<Acted, 'job'>) => setActed((all) => ({ ...all, [job.job_id]: { job, ...a } }))
    put({ word: busy, busy: true })
    try {
      const run = (await send()) ?? undefined
      put({ word: done, run })
      toast('ok', say(run ?? ''))
    } catch (e) {
      put({ word: 'Not queued any more', refused: true })
      toast('fail', failure(e))
    }
  }
  const left = Object.values(acted).filter((a) => !dlq.some((j) => j.job_id === a.job.job_id))
  const queue = [...dlq, ...left.map((a) => a.job)].sort(
    (a, b) => Date.parse(a.scheduled_for) - Date.parse(b.scheduled_for) || a.job_id.localeCompare(b.job_id),
  )

  const cancelling = confirm !== null && acted[confirm.job_id]?.busy === true

  return (
    <>
      <Crumbs title="DLQ" items={[{ label: 'DLQ' }]} />
      <div className="page-head">
        <div>
          <h1>DLQ</h1>
          <p>
            Runs queued for later, each with its own parameters, rate limits and reason. Despite the name it is not a failure sink: nothing lands here by itself. To queue one, run a
            pipeline and set its start to Later. Due runs start on the scheduler’s next poll; runs of one pipeline with the same parameters and limits start as one execution.
          </p>
        </div>
        <div className="actions">
          <Link data-guide="queue-run" className={buttonVariants()} to="/pipelines">
            <CalendarPlus /> Queue a run
          </Link>
        </div>
      </div>

      <Tabs value={tab} onValueChange={(t) => {
          setActed((all) => Object.fromEntries(Object.entries(all).filter(([, a]) => a.busy)))
          change((p) => (t === 'archive' ? p.set('tab', t) : p.delete('tab')))
        }}
      >
        <TabsList aria-label="DLQ">
          <TabsTrigger value="queue">
            Queued <span className="num text-xs font-normal text-muted-foreground">{num(dlq.length + unread)}</span>
          </TabsTrigger>
          <TabsTrigger value="archive">
            Archive <span className="num text-xs font-normal text-muted-foreground">{num(archive.length + archiveUnread)}</span>
          </TabsTrigger>
        </TabsList>
        <TabsContent value={tab} render={<Card />}>
          {tab === 'queue' ? (
            queue.length === 0 ? (
              <Empty
                title="Nothing queued"
                action={
                  <Link className={buttonVariants({ variant: 'outline' })} to="/pipelines">
                    <CalendarPlus /> Queue a run
                  </Link>
                }
              >
                Run a pipeline and set its start to Later, for example to re-run a tenant once an upstream fix is out.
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
                      const a = acted[j.job_id]
                      // Refused and still queued: it can be tried again.
                      const held = a && !(a.refused && !left.includes(a)) ? a : null
                      return (
                        <TableRow key={j.job_id}>
                          <TableCell>
                            <span className="num">{dayClock(j.scheduled_for)}</span>
                            {held ? (
                              held.run && <RunLink id={held.run} className="sub underline">Open execution</RunLink>
                            ) : (
                              <span className="sub" style={due ? { color: 'var(--warn)', fontWeight: 600 } : undefined}>
                                {due ? 'Due: starts on the next poll' : `in ${countdown(j.scheduled_for, now)}`}
                              </span>
                            )}
                          </TableCell>
                          <TableCell>
                            <Link className="primary-cell" to={`/pipelines/${j.pipeline_name}`}>
                              {j.pipeline_name}
                            </Link>
                            <span className="sub">queued {ago(j.created_at, now)}</span>
                          </TableCell>
                          <TableCell className="min-w-52">
                            <Params of={j.job_payload} />
                          </TableCell>
                          <TableCell>
                            <Limits of={j} />
                          </TableCell>
                          <TableCell className="reason-cell min-w-36">
                            <Reason of={j} />
                          </TableCell>
                          <TableCell className="text-right">
                            {held ? (
                              <span className="dim whitespace-nowrap" role="status">
                                {held.word}
                              </span>
                            ) : (
                              <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
                                <Button
                                  variant="outline" size="sm"
                                  onClick={() =>
                                    void act(j, 'Starting…', 'Started', () => dispatchDlq(j.job_id), (id) => (
                                      <>Started {j.pipeline_name} now. <RunLink id={id}>Open execution</RunLink></>
                                    ))
                                  }
                                >
                                  <Play /> Run now
                                </Button>
                                <span className="danger-sep">
                                  <Button variant="ghost" size="sm" onClick={() => setConfirm(j)}>
                                    <X /> Cancel…
                                  </Button>
                                </span>
                              </div>
                            )}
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
                        <Outcome of={a} run={executions.find((e) => e.execution_id === a.execution_id)} />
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
          {tab === 'queue' ? (
            <Cut shown={dlq.length} unread={unread}>These were queued last. The others start at their time too.</Cut>
          ) : (
            <Cut shown={archive.length} unread={archiveUnread}>Older ones are left out.</Cut>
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
              disabled={cancelling}
              onClick={() => {
                if (!confirm) return
                const job = confirm
                void act(job, 'Cancelling…', 'Cancelled', () => cancelDlq(job.job_id), () => `Queued ${job.pipeline_name} run cancelled and archived.`).then(() =>
                  setConfirm((c) => (c === job ? null : c)),
                )
              }}
            >
              {cancelling ? 'Cancelling…' : 'Cancel run'}
            </Button>
          </>
        }
      >
        {confirm && (
          <>
            <p>
              <strong>{confirm.pipeline_name}</strong> with these parameters will not start. If the scheduler starts it in the meantime, the
              manager answers 400 and the run goes ahead.
            </p>
            <Params of={confirm.job_payload} />
          </>
        )}
      </Dialog>

      <QueueRun from={queueing} onClose={() => setQueueing(null)} />
    </>
  )
}
