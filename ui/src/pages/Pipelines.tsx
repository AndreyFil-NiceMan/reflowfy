import { useMemo, useState } from 'react'
import { Link } from 'react-router-dom'
import { CalendarClock, Play, Search } from 'lucide-react'
import { pipelineSummaries, rangeAllowed, type RangeKey } from '../api/analytics'
import * as historyRead from '../api/history'
import { useLastRuns, useMaxRangeDays, useStore } from '../api/store'
import type { PipelineHistory } from '../api/schema'
import type { Pipeline } from '../api/types'
import { useHistory } from '../api/useHistory'
import { Crumbs } from '../components/Crumbs'
import { Empty, Plate, Spark, StateBadge } from '../components/bits'
import { LoadProblems } from '../components/LoadProblems'
import { useLevel } from '../components/levels'
import { ago, cronText, duration, num, rate } from '../lib/format'
import { Badge } from '@/components/ui/badge'
import { Card } from '@/components/ui/card'
import { InputGroup, InputGroupAddon, InputGroupInput } from '@/components/ui/input-group'
import { Button, buttonVariants } from '@/components/ui/button'
import { Segmented } from '../components/controls'

/** How the pipeline's runs went over the range (`GET /analytics/pipelines`). */
function Record({ of: h, loading }: { of: PipelineHistory | undefined; loading: boolean }) {
  if (loading) return <span className="dim">…</span>
  if (!h || h.runs === 0) return <span className="dim">No finished run</span>
  return (
    <>
      <span className={h.runs_by_state.failed ? 'num fail-text' : 'num'} title={`${num(h.runs_by_state.completed ?? 0)} of ${num(h.runs)} runs completed`}>
        {rate(h.success_rate)}
      </span>
      {h.job_p95_ms !== null && (
        <span className="dim num" title="95 of 100 jobs took this long or less">
          p95 {duration(h.job_p95_ms)}
        </span>
      )}
      {h.daily_jobs.length > 1 && <Spark values={h.daily_jobs.map((d) => d.jobs)} width={56} height={18} color="var(--main-text)" />}
    </>
  )
}

export function Pipelines() {
  const pipelines = useStore((s) => s.pipelines)
  const problems = useStore((s) => s.problems)
  const lastRuns = useLastRuns()
  const [q, setQ] = useState('')
  const [kind, setKind] = useState<'all' | 'pull' | 'push' | 'scheduled'>('all')
  const { history } = useLevel()
  const maxDays = useMaxRangeDays()
  const range: RangeKey = rangeAllowed('7d', history, maxDays) ? '7d' : '24h'
  const past = useHistory(`pipelines ${range}`, () => historyRead.pipelines(range, maxDays), () => pipelineSummaries(pipelines, range), history)

  const groups = useMemo(() => {
    const t = q.trim().toLowerCase()
    const match = (p: Pipeline) =>
      (!t || `${p.name} ${p.folder} ${p.description} ${p.source.type} ${p.destination.type}`.toLowerCase().includes(t)) &&
      (kind === 'all' || (kind === 'scheduled' ? p.schedules.length > 0 : p.kind === kind))
    const map = new Map<string, Pipeline[]>()
    for (const p of pipelines.filter(match)) map.set(p.folder, [...(map.get(p.folder) ?? []), p])
    return [...map.entries()].sort(([a], [b]) => a.localeCompare(b))
  }, [pipelines, q, kind])

  return (
    <>
      <Crumbs title="Pipelines" items={[{ label: 'Pipelines' }]} />
      <div className="page-head">
        <div>
          <h1>Pipelines</h1>
          <p>
            Registered from <span className="mono">pipelines/</span>, grouped by folder. Each one runs at{' '}
            <span className="mono">/pipelines/&lt;folder&gt;/&lt;name&gt;/run</span>.
          </p>
        </div>
      </div>

      <LoadProblems problems={problems} />

      <Card render={<section />}>
        <div className="filters" role="search">
          <InputGroup className="w-72">
            <InputGroupInput placeholder="Name, folder, source or destination" aria-label="Filter pipelines" value={q} onChange={(e) => setQ(e.target.value)} />
            <InputGroupAddon>
              <Search aria-hidden="true" />
            </InputGroupAddon>
          </InputGroup>
          <Segmented
            aria-label="Kind"
            value={kind}
            onChange={setKind}
            choices={[
              { value: 'all', label: 'All' },
              { value: 'pull', label: 'Pull' },
              { value: 'push', label: 'Push' },
              { value: 'scheduled', label: 'Scheduled' },
            ]}
          />
          <span className="dim" style={{ marginLeft: 'auto', fontSize: 13 }}>
            {num(pipelines.length)} pipelines in {new Set(pipelines.map((p) => p.folder)).size} folders
          </span>
        </div>
        {past.error && (
          <p className="fail-text" role="alert" style={{ fontSize: 13, padding: '8px 16px' }}>
            Success rates could not be read: {past.error}
          </p>
        )}

        {groups.length === 0 ? (
          <Empty title="No pipeline matches" action={<Button variant="outline" onClick={() => { setQ(''); setKind('all') }}>Clear filters</Button>}>
            {problems.length > 0 && 'One that did not load is not listed: see the errors above.'}
          </Empty>
        ) : (
          groups.map(([folder, list]) => (
            <div key={folder} className="folder">
              <div className="folder-head">
                <h2>{folder}/</h2>
                <span className="dim">{list.length} {list.length === 1 ? 'pipeline' : 'pipelines'}</span>
              </div>
              {list.map((p) => {
                const last = lastRuns.get(p.name)
                return (
                  <div key={p.name} className={history ? 'pipe-row pipe-row-history' : 'pipe-row'}>
                    <div>
                      <Plate p={p} />
                      <p className="dim" style={{ fontSize: 13, marginTop: 6, maxWidth: '70ch' }}>{p.description}</p>
                    </div>
                    <div>
                      <div className="cell-label">Last run</div>
                      <div className="cell-value">
                        {last ? (
                          <>
                            <StateBadge state={last.state} />
                            <Link to={`/executions/${last.execution_id}`} className="dim">
                              {ago(last.created_at)}
                            </Link>
                          </>
                        ) : (
                          <span className="dim">Never run</span>
                        )}
                      </div>
                    </div>
                    {history && (
                      <div>
                        <div className="cell-label">Succeeded · {range === '7d' ? '7 days' : '24 h'}</div>
                        <div className="cell-value">{past.error ? <span className="dim">Not read</span> : <Record of={past.data?.get(p.name)} loading={past.loading} />}</div>
                      </div>
                    )}
                    <div>
                      <div className="cell-label">Schedule</div>
                      <div className="cell-value whitespace-nowrap">
                        {p.schedules.length === 0 ? (
                          <span className="dim">On demand</span>
                        ) : (
                          <>
                            <CalendarClock size={14} className="dim shrink-0" aria-hidden="true" />
                            {cronText(p.schedules[0].cron)}
                            {p.schedules.length > 1 && <span className="dim">+{p.schedules.length - 1}</span>}
                            {p.schedules.some((s) => s.paused) && <Badge variant="outline" className="border-warn/30 bg-warn-soft text-warn">Paused</Badge>}
                          </>
                        )}
                      </div>
                    </div>
                    <div style={{ display: 'flex', gap: 8 }}>
                      <Link className={buttonVariants({ variant: 'outline', size: 'sm' })} to={`/pipelines/${p.name}`}>
                        Details
                      </Link>
                      <Link className={buttonVariants({ size: 'sm' })} to={`/pipelines/${p.name}/run`}>
                        <Play /> Run
                      </Link>
                    </div>
                  </div>
                )
              })}
            </div>
          ))
        )}
      </Card>
    </>
  )
}
