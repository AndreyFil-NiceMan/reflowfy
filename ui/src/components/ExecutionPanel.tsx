// A run: everything about it, in a panel over the page it was opened from. It has no page of its
// own; `?run=<id>` opens it on any page.
import { useState } from 'react'
import { useAddressParams } from '../lib/addressParams'
import { call } from '../api/client'
import { useErrors, useStore, useWatchExecution } from '../api/store'
import type { Execution } from '../api/types'
import { useHistory } from '../api/useHistory'
import { short, shortId, triggerLabel } from '../lib/format'
import { noJobs } from '../lib/noJobs'
import { closeRun, type RunView } from '../lib/runAddress'
import { CopyText, Empty, NoJobsTag, Skeleton, StateBadge } from './bits'
import { KibanaLink } from './levels'
import { Drawer } from './overlays'
import { PastRun } from './PastRun'
import { RunActions, RunDialogs, type Ask } from './RunActions'
import { RunOverview } from './RunOverview'
import { ChildrenTab, ConfigurationTab, ErrorsTab, JobPanel, JobsTab, TimelineTab } from './RunTabs'
import { Badge } from '@/components/ui/badge'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'

/** Changes what the panel shows: null leaves a part out of the address. */
export type SetSpot = (patch: { view?: RunView | null; jobs?: string | null; jp?: string | null; job?: string | null }) => void

export function ExecutionPanel() {
  const [params, change] = useAddressParams()
  const id = params.get('run')
  const watch = useWatchExecution(id ?? '')
  const e = useStore((s) => s.executions.find((x) => x.execution_id === id))
  const kept = useStore((s) => s.source === 'live' && s.history !== null)
  // Not in Postgres: with history on, a run purged after its retention is still in ClickHouse.
  const purged = id !== null && !e && watch === 'missing' && kept
  const past = useHistory(`run ${id}`, () => call('GET /analytics/executions/{execution_id}', { execution_id: id ?? '' }), () => null, purged)
  const [asked, setAsked] = useState<{ of: string; what: Ask } | null>(null)
  const ask = (what: Ask | null) => setAsked(what && id ? { of: id, what } : null)

  const set: SetSpot = (patch) =>
    change((p) => {
      for (const [k, v] of Object.entries(patch)) {
        if (v && v !== 'overview') p.set(k, v)
        else p.delete(k)
      }
    })
  const run = e ?? past.data?.execution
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
            <span>{triggerLabel(run.triggered_by ?? null)}</span>
            {(run.depth ?? 0) > 0 && <Badge variant="secondary">depth {run.depth}</Badge>}
            <CopyText text={run.execution_id}>
              <span className="mono">{shortId(run.execution_id)}</span>
            </CopyText>
          </span>
        )
      }
      actions={
        e ? (
          <RunActions e={e} ask={ask} />
        ) : (
          run && <KibanaLink filter={{ execution_id: run.execution_id }} from={run.started_at ?? run.created_at} to={run.completed_at ?? null} />
        )
      }
    >
      {e ? (
        <Body key={e.execution_id} e={e} set={set} ask={ask} asked={asked?.of === e.execution_id ? asked.what : null} />
      ) : past.data ? (
        <PastRun key={id} run={past.data} set={set} />
      ) : watch === 'loading' || watch === 'failed' || (purged && past.loading) ? (
        <Skeleton rows={6} />
      ) : (
        <Empty title={`No execution ${shortId(id ?? '')}`}>
          {past.error ?? (kept ? 'It is not in Postgres and not in the history.' : 'It may belong to another environment, or the ID is mistyped.')}
        </Empty>
      )}
    </Drawer>
  )
}

function Body({ e, set, ask, asked }: { e: Execution; set: SetSpot; ask: (what: Ask | null) => void; asked: Ask | null }) {
  const [params] = useAddressParams()
  const view = (params.get('view') ?? 'overview') as RunView
  const errors = useErrors(e)
  const runs = e.children.length + (e.parent_execution_id ? 1 : 0)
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
            Errors {e.jobs.failed > 0 && <Badge variant="destructive">{short(e.jobs.failed)}</Badge>}
          </TabsTrigger>
          <TabsTrigger value="lineage">
            Child runs {runs > 0 && <Badge variant="secondary">{runs}</Badge>}
          </TabsTrigger>
          <TabsTrigger value="hooks">
            Timeline {e.hooks?.error && <Badge variant="destructive" aria-label="Its hook failed">!</Badge>}
          </TabsTrigger>
          <TabsTrigger value="params">Configuration</TabsTrigger>
        </TabsList>
        <TabsContent value="overview" className="grid gap-5">
          <RunOverview e={e} errors={errors} set={set} ask={ask} />
        </TabsContent>
        <TabsContent value="jobs" className="grid gap-5">
          <JobsTab e={e} set={set} />
        </TabsContent>
        <TabsContent value="errors" className="grid gap-5" data-guide="run-panel">
          <ErrorsTab e={e} errors={errors} ask={ask} set={set} />
        </TabsContent>
        <TabsContent value="lineage" className="grid gap-5">
          <ChildrenTab e={e} />
        </TabsContent>
        <TabsContent value="hooks" className="grid gap-5">
          <TimelineTab e={e} />
        </TabsContent>
        <TabsContent value="params" className="grid gap-5">
          <ConfigurationTab e={e} />
        </TabsContent>
      </Tabs>
      <JobPanel e={e} set={set} />
      <RunDialogs e={e} errors={errors} asked={asked} ask={ask} />
    </>
  )
}
