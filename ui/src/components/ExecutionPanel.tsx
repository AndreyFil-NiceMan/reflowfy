// A run: everything about it, in a panel over the page it was opened from. It has no page of its
// own; `?run=<id>` opens it on any page.
import { useState } from 'react'
import { useAddressParams } from '../lib/addressParams'
import { ApiError, call } from '../api/client'
import { useErrorGroups, useStore, useWatchExecution } from '../api/store'
import type { Execution } from '../api/types'
import { useHistory } from '../api/useHistory'
import { short, scheduleOf, shortId, triggerLabel } from '../lib/format'
import { noJobs } from '../lib/noJobs'
import { closeRun, viewOf, type RunView } from '../lib/runAddress'
import { startedAt } from '../lib/timeline'
import { CopyText, Empty, FailedRecordsTag, NoJobsTag, Skeleton, StateBadge } from './bits'
import { FailedRecords } from './FailedRecords'
import { KibanaLink, useLevelKnown } from './levels'
import { Drawer } from './overlays'
import { PastRun } from './PastRun'
import { RunActions, RunDialogs, useRunAct, type Ask, type RunAct } from './RunActions'
import { RunOverview, Unread } from './RunOverview'
import { childTotal, ChildrenTab, ConfigurationTab, ErrorsTab, JobPanel, JobsTab, TimelineTab, useJobPage } from './RunTabs'
import { Badge } from '@/components/ui/badge'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'

/** Changes what the panel shows: null leaves a part out of the address. */
export type SetSpot = (patch: { view?: RunView | null; jstate?: string | null; jerr?: string | null; jid?: string | null; jp?: string | null; job?: string | null }) => void

/** The run as the history keeps it, or 'none': it has no such run. Any other refusal is no answer. */
const fromHistory = (id: string) =>
  call('GET /analytics/executions/{execution_id}', { execution_id: id }).catch((err: unknown) => {
    if (err instanceof ApiError && err.status === 404) return 'none' as const
    throw err
  })

const AGAIN = 5_000

export function ExecutionPanel() {
  const [params, change] = useAddressParams()
  const id = params.get('run')
  const watch = useWatchExecution(id ?? '')
  const e = useStore((s) => s.executions.find((x) => x.execution_id === id))
  const kept = useStore((s) => s.source === 'live' && s.history !== null)
  // Not in Postgres: with history on, a run purged after its retention is still in ClickHouse.
  const purged = id !== null && !e && watch === 'missing' && kept
  const read = useHistory(`run ${id}`, () => fromHistory(id ?? ''), () => null, purged, (answer) => (answer === null ? AGAIN : null))
  const past = read.data === 'none' ? null : read.data
  const historyKnown = useLevelKnown()
  const historyUnread = useStore((s) => s.history_unread)
  const [asked, setAsked] = useState<{ of: string; what: Ask } | null>(null)
  // A question the reader left with the browser's Back is not asked again when the run is.
  const [askedAt, setAskedAt] = useState(id)
  if (id !== askedAt) {
    setAskedAt(id)
    setAsked(null)
  }
  const act = useRunAct(id)
  const ask = (what: Ask | null) => setAsked(what && id ? { of: id, what } : null)

  const set: SetSpot = (patch) =>
    change((p) => {
      for (const [k, v] of Object.entries(patch)) {
        if (v && v !== 'overview') p.set(k, v)
        else p.delete(k)
      }
    })
  const run = e ?? past?.execution
  return (
    <Drawer
      open={id !== null}
      onClose={() => {
        setAsked(null)
        change(closeRun)
      }}
      title={run?.pipeline_name ?? 'Execution'}
      sub={
        run && (
          <span className="mt-1 flex items-center gap-2 whitespace-nowrap">
            <StateBadge state={run.state} />
            {(e ? noJobs(e) === 'none' : run.state === 'completed' && !run.total_jobs) && <NoJobsTag />}
            {e && e.records_failed > 0 && <FailedRecordsTag count={e.records_failed} />}
            <span>{[triggerLabel(run.triggered_by ?? null), scheduleOf(run.execution_id)].filter(Boolean).join(' · ')}</span>
            {(run.depth ?? 0) > 0 && <Badge variant="secondary">depth {run.depth}</Badge>}
            <CopyText text={run.execution_id}>
              <span className="mono">{shortId(run.execution_id)}</span>
            </CopyText>
          </span>
        )
      }
      actions={
        e ? (
          <RunActions e={e} act={act} ask={ask} />
        ) : (
          run && <KibanaLink filter={{ execution_id: run.execution_id }} from={startedAt(run)} to={run.completed_at ?? null} />
        )
      }
    >
      {e ? (
        <Body key={e.execution_id} e={e} unread={watch === 'unread'} set={set} act={act} ask={ask} asked={asked?.of === e.execution_id ? asked.what : null} />
      ) : past ? (
        <PastRun key={id} run={past} set={set} />
      ) : watch === 'loading' || (watch === 'missing' && !historyKnown) || read.loading ? (
        <Skeleton rows={6} />
      ) : watch === 'unread' ? (
        <Unread failed />
      ) : read.error || historyUnread ? (
        <Empty title="The history could not be read">Postgres does not hold this run. The console keeps asking the history{read.error && `: ${read.error}`}</Empty>
      ) : (
        <Empty title={`No execution ${shortId(id ?? '')}`}>
          {kept ? 'Neither Postgres nor the history holds it. It may be older than what the history keeps' : 'It may have been deleted: a finished run is kept for a limited time only'}. Or the ID is mistyped, or belongs to another
          environment.
        </Empty>
      )}
    </Drawer>
  )
}

/** `unread`: the run's /stats could not be read, so only what its row in the list says is known. */
function Body({ e, unread, set, act, ask, asked }: { e: Execution; unread: boolean; set: SetSpot; act: RunAct; ask: (what: Ask | null) => void; asked: Ask | null }) {
  const [params] = useAddressParams()
  const view = viewOf(params)
  const errors = useErrorGroups(e)
  const list = useJobPage(e, view === 'jobs')
  const failedJobs = <ErrorsTab e={e} errors={errors} ask={ask} set={set} />
  const runs = e.stats_read ? childTotal(e) + (e.parent_execution_id ? 1 : 0) : 0
  return (
    <>
      <Tabs value={view} onValueChange={(v: RunView) => set({ view: v })} className="gap-5">
        {/* Narrow, so that all six fit in the panel over another one. */}
        <TabsList variant="line" aria-label="Execution details" className="pipeline-tabs w-full *:px-2 justify-start px-0">
          <TabsTrigger value="overview">Overview</TabsTrigger>
          <TabsTrigger value="jobs">
            Jobs {e.total_jobs > 0 && <Badge variant="secondary">{short(e.total_jobs)}</Badge>}
          </TabsTrigger>
          <TabsTrigger value="errors" data-guide="tab-errors">
            Errors {(e.jobs.failed || e.records_failed) > 0 && <Badge variant="destructive">{short(e.jobs.failed || e.records_failed)}</Badge>}
          </TabsTrigger>
          <TabsTrigger value="lineage">
            Child runs {runs > 0 && <Badge variant="secondary">{short(runs)}</Badge>}
          </TabsTrigger>
          <TabsTrigger value="hooks">
            Timeline {e.hooks?.error && <Badge variant="destructive" aria-label="Its hook failed">!</Badge>}
          </TabsTrigger>
          <TabsTrigger value="params">Configuration</TabsTrigger>
        </TabsList>
        <TabsContent value="overview" className="grid gap-5">
          <RunOverview e={e} unread={unread} errors={errors} set={set} ask={ask} />
        </TabsContent>
        <TabsContent value="jobs" className="grid gap-5">
          <JobsTab e={e} list={list} unread={unread} set={set} />
        </TabsContent>
        <TabsContent value="errors" className="grid gap-5" data-guide="run-panel">
          <FailedRecords e={e} set={set} none={e.jobs.failed === 0 && failedJobs} />
          {e.jobs.failed > 0 && failedJobs}
        </TabsContent>
        <TabsContent value="lineage" className="grid gap-5">
          <ChildrenTab e={e} unread={unread} />
        </TabsContent>
        <TabsContent value="hooks" className="grid gap-5">
          <TimelineTab e={e} />
        </TabsContent>
        <TabsContent value="params" className="grid gap-5">
          <ConfigurationTab e={e} unread={unread} />
        </TabsContent>
      </Tabs>
      <JobPanel e={e} page={list} set={set} />
      <RunDialogs e={e} errors={errors.groups ?? []} act={act} asked={asked} ask={ask} />
    </>
  )
}
