import { memo, useCallback, useMemo, useState } from 'react'
import { Link, useLocation, useNavigate, useParams, useSearchParams } from 'react-router-dom'
import { cn } from 'cn'
import { ArrowRight, ChevronsDownUp, ChevronsUpDown, Pause, Search, X } from 'lucide-react'
import { pipelineSummaries } from '../api/analytics'
import * as historyRead from '../api/history'
import { useLastRuns } from '../api/lastRuns'
import { useMaxRangeDays, useStore } from '../api/store'
import type { PipelineHistory } from '../api/schema'
import type { Connector, Pipeline } from '../api/types'
import { useHistory } from '../api/useHistory'
import { ConnectorIcon } from '../components/ConnectorIcon'
import { connectorName, connectorTypes } from '../lib/connectors'
import { Crumbs } from '../components/Crumbs'
import { Empty, Spark, StateBadge, TimeText } from '../components/bits'
import { Pick, Segmented } from '../components/controls'
import { Tip } from '../components/Tip'
import { FolderToggle, useFolders } from '../components/folders'
import { LoadProblems } from '../components/LoadProblems'
import { useLevel } from '../components/levels'
import { PipelinePanel } from '../components/PipelinePanel'
import { RunDrawer } from '../components/RunDrawer'
import { RunPipelineLink } from '../components/RunPipelineLink'
import { ago, countdown, cronText, num, plural, rate } from '../lib/format'
import { rangeAllowed, type RangeKey } from '../lib/range'
import { sameValues } from '../lib/sameValues'
import { nextSchedule, olderOpen, stands, type PipelineRuns, type Standing } from '../lib/pipelines'
import { Badge } from '@/components/ui/badge'
import { Button, buttonVariants } from '@/components/ui/button'
import { Card } from '@/components/ui/card'
import { InputGroup, InputGroupAddon, InputGroupInput } from '@/components/ui/input-group'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'

type Went = { [K in 'runs' | 'runs_by_state' | 'success_rate' | 'daily_jobs']: PipelineHistory[K] }

/** How the runs of several pipelines went, as if they were one. */
function together(all: PipelineHistory[]): Went {
  const [runs, completed, failed] = [0, 0, 0].map((_, i) => all.reduce((n, h) => n + ([h.runs, h.runs_by_state.completed, h.runs_by_state.failed][i] ?? 0), 0))
  const days = new Map<string, PipelineHistory['daily_jobs'][number]>()
  for (const d of all.flatMap((h) => h.daily_jobs)) days.set(d.day, { ...d, jobs: d.jobs + (days.get(d.day)?.jobs ?? 0) })
  return { runs, runs_by_state: { completed, failed }, success_rate: runs ? completed / runs : null, daily_jobs: [...days.values()].sort((a, b) => a.day.localeCompare(b.day)) }
}

/** How the runs of one pipeline, or of a folder, went over the range (`GET /analytics/pipelines`). */
function Success({ of: h, loading }: { of: Went | undefined; loading: boolean }) {
  if (loading) return <span className="dim">…</span>
  if (!h || h.runs === 0) return <span className="dim">No finished run</span>
  return (
    <span className="flex items-center gap-3">
      <span className={h.runs_by_state.failed ? 'num w-12' : 'num w-12 dim'} title={`${num(h.runs_by_state.completed ?? 0)} of ${num(h.runs)} runs completed`}>
        {rate(h.success_rate)}
      </span>
      {h.daily_jobs.length > 1 && <Spark values={h.daily_jobs.map((d) => d.jobs)} width={64} height={18} color="var(--main-text)" />}
    </span>
  )
}

function NextRun({ p }: { p: Pipeline }) {
  const next = nextSchedule(p)
  if (p.schedules.length === 0) return <span className="dim">On demand</span>
  const paused = p.schedules.filter((s) => s.paused).length
  return (
    <span className="flex flex-wrap items-center gap-x-2 gap-y-1 wrap-anywhere">
      {next && (
        <span>
          in <TimeText of={next.next_run_at} as={countdown} />
          <span className="sub">
            {cronText(next.cron, next.timezone)}
            {paused > 0 && <span className="text-warn"> · {paused} of {p.schedules.length} paused</span>}
          </span>
        </span>
      )}
      {!next && (
        <Badge variant="outline" className="border-warn/30 bg-warn-soft text-warn">
          <Pause aria-hidden="true" /> Paused
        </Badge>
      )}
    </span>
  )
}

/** `none`: what a pipeline without a last run is said to be. */
function LastRunCell({ of, none }: { of: PipelineRuns | undefined; none: string }) {
  if (!of?.last) return <span className="dim">{none}</span>
  const older = olderOpen(of)
  const { state, at, failed_jobs } = of.last
  return (
    <span className="flex flex-wrap items-center gap-x-2 gap-y-1 whitespace-nowrap">
      {state && <StateBadge state={state} />}
      <span className="dim">
        <TimeText of={at} as={ago} />
        {failed_jobs > 0 && <span className="sub text-fail">{plural(failed_jobs, 'job')} failed</span>}
        {older > 0 && <span className="sub text-run">{plural(older, 'older run')} open</span>}
      </span>
    </span>
  )
}

/** One end of a pipeline: only its icon, named when pointed at. */
function End({ of }: { of: Connector }) {
  const name = connectorName(of)
  return (
    <Tip text={name}>
      <span className="pipeline-end" role="img" aria-label={name}>
        <ConnectorIcon of={of} />
      </span>
    </Tip>
  )
}

/** What a row says that a run does not change: its links and tooltips cost the most to draw. */
const NameAndRoute = memo(function NameAndRoute({ p }: { p: Pipeline }) {
  return (
    <>
      <TableCell>
        <div className="pipeline-id">
          <Link className="primary-cell" to={`/pipelines/${p.name}`} onClick={(e) => e.stopPropagation()}>
            {p.name}
          </Link>
        </div>
      </TableCell>
      <TableCell>
        <span className="pipeline-route">
          <End of={p.source} /> <ArrowRight aria-label="to" /> <End of={p.destination} />
        </span>
      </TableCell>
    </>
  )
})

const RunCell = memo(function RunCell({ p }: { p: Pipeline }) {
  return (
    <TableCell className="text-right">
      <RunPipelineLink p={p} className={buttonVariants({ variant: 'outline', size: 'sm' })} aria-label={`Run ${p.name}`} onClick={(e) => e.stopPropagation()} />
    </TableCell>
  )
})

interface RowProps {
  p: Pipeline
  runs: PipelineRuns | undefined
  noRuns: string
  /** Whether there is a column of success rates, and how the read of them stands. */
  history: boolean
  past: PipelineHistory | undefined
  rates: 'read' | 'loading' | 'failed'
  selected: boolean
  onOpen: (name: string) => void
}

/** One pipeline. Drawn again only when what it says changed: the page itself is drawn on every live
 * event and every letter typed, and each read makes new objects of the same values. */
const Row = memo(function Row({ p, runs, noRuns, history, past, rates, selected, onOpen }: RowProps) {
  return (
    <TableRow className="pipeline-row cursor-pointer" data-open={selected ? '' : undefined} onClick={() => onOpen(p.name)}>
      <NameAndRoute p={p} />
      <TableCell>
        <LastRunCell of={runs} none={noRuns} />
      </TableCell>
      {history && <TableCell>{rates === 'failed' ? <span className="dim">Not read</span> : <Success of={past} loading={rates === 'loading'} />}</TableCell>}
      <TableCell>
        <NextRun p={p} />
      </TableCell>
      <RunCell p={p} />
    </TableRow>
  )
}, sameValues)

interface SummaryProps {
  list: Pipeline[]
  runs: ReadonlyMap<string, PipelineRuns>
  noRuns: string
  history: boolean
  past: ReadonlyMap<string, PipelineHistory> | undefined
  rates: RowProps['rates']
}

/** What a closed folder says of the pipelines in it, column by column. */
function FolderSummary({ list, runs, noRuns, history, past, rates }: SummaryProps) {
  const count = (as: Standing) => list.filter((p) => stands(p, runs.get(p.name), as)).length
  const failing = count('failed')
  const running = count('running')
  const newest = list.flatMap((p) => runs.get(p.name)?.last ?? []).sort((a, b) => Date.parse(b.at) - Date.parse(a.at))[0]
  const next = list.flatMap((p) => nextSchedule(p) ?? []).sort((a, b) => Date.parse(a.next_run_at) - Date.parse(b.next_run_at))[0]
  return (
    <>
      <TableCell>
        {failing + running > 0 ? (
          <span className="flex flex-wrap gap-1.5">
            {failing > 0 && <Badge variant="outline" className="border-fail/30 bg-fail-soft text-fail">{num(failing)} failing</Badge>}
            {running > 0 && <Badge variant="outline" className="border-run/30 bg-run-soft text-run">{num(running)} running</Badge>}
          </span>
        ) : (
          <LastRunCell of={newest && { last: newest, open: 0 }} none={noRuns} />
        )}
      </TableCell>
      {history && <TableCell>{rates === 'failed' ? <span className="dim">Not read</span> : <Success of={together(list.flatMap((p) => past?.get(p.name) ?? []))} loading={rates === 'loading'} />}</TableCell>}
      <TableCell>
        {next ? (
          <span>
            in <TimeText of={next.next_run_at} as={countdown} />
            <span className="sub truncate" title={next.pipeline_name}>
              {next.pipeline_name}
            </span>
          </span>
        ) : (
          <span className="dim">{list.some((p) => p.schedules.length > 0) ? 'Paused' : 'On demand'}</span>
        )}
      </TableCell>
      <TableCell />
    </>
  )
}

const typesOf = (pipelines: Pipeline[], end: 'source' | 'destination') =>
  [...new Set(pipelines.flatMap((p) => connectorTypes(p[end])))].sort((a, b) => a.localeCompare(b))

/** `run`: the address asks for the panel that runs the pipeline, not the one that shows it. */
export function Pipelines({ run = false }: { run?: boolean }) {
  const { name } = useParams()
  const [search] = useSearchParams()
  /** The panel the run was asked for in: closing goes back to it. */
  const back = (useLocation().state as { back?: string } | null)?.back ?? '/pipelines'
  const navigate = useNavigate()
  const pipelines = useStore((s) => s.pipelines)
  const problems = useStore((s) => s.problems)
  const lastRuns = useLastRuns()
  const [q, setQ] = useState('')
  const [standing, setStanding] = useState<Standing>('all')
  const [source, setSource] = useState('')
  const [destination, setDestination] = useState('')
  const folders = useFolders('pipelines', 'closed')
  const { history } = useLevel()
  const maxDays = useMaxRangeDays()
  const range: RangeKey = rangeAllowed('7d', history, maxDays) ? '7d' : '24h'
  const past = useHistory(`pipelines ${range}`, () => historyRead.pipelines(range, maxDays), () => pipelineSummaries(pipelines, range), history, () => 30_000)

  // All but the state, whose choices say how many of these each would leave.
  const found = useMemo(() => {
    const t = q.trim().toLowerCase()
    return pipelines.filter(
      (p) =>
        (!t || `${p.name} ${p.folder} ${p.description} ${p.source.type} ${connectorName(p.source)} ${p.destination.type} ${connectorName(p.destination)}`.toLowerCase().includes(t)) &&
        (!source || p.source.type === source) &&
        (!destination || connectorTypes(p.destination).includes(destination)),
    )
  }, [pipelines, q, source, destination])
  const count = (as: Standing) => found.filter((p) => stands(p, lastRuns.of.get(p.name), as)).length

  const groups = useMemo(() => {
    const map = new Map<string, Pipeline[]>()
    for (const p of found) if (stands(p, lastRuns.of.get(p.name), standing)) map.set(p.folder, [...(map.get(p.folder) ?? []), p])
    return [...map.entries()].sort(([a], [b]) => a.localeCompare(b))
  }, [found, lastRuns.of, standing])

  const unread = !lastRuns.known && lastRuns.error !== null && pipelines.some((p) => !lastRuns.of.get(p.name)?.last)
  const filtered = Boolean(q.trim() || source || destination || standing !== 'all')
  const clear = () => {
    setQ('')
    setStanding('all')
    setSource('')
    setDestination('')
  }
  const names = groups.map(([f]) => f).filter(Boolean)
  const someClosed = names.some(folders.isClosed)
  const open = useCallback((of: string) => void navigate(`/pipelines/${of}`), [navigate])
  const rates = past.error && !past.data ? 'failed' : past.loading ? 'loading' : 'read'
  const noRuns = lastRuns.known ? lastRuns.none : lastRuns.error ? 'Not read' : '…'

  return (
    <>
      <Crumbs
        title={run ? `Run ${name}` : (name ?? 'Pipelines')}
        items={name ? [{ label: 'Pipelines', to: '/pipelines' }, { label: name, to: run ? `/pipelines/${name}` : undefined }, ...(run ? [{ label: 'Run' }] : [])] : [{ label: 'Pipelines' }]}
      />
      <div className="page-head">
        <h1>Pipelines</h1>
        <span className="dim">
          {num(pipelines.length)} in {plural(new Set(pipelines.map((p) => p.folder)).size, 'folder')}
        </span>
      </div>

      <LoadProblems problems={problems} />

      <Card className="gap-0 py-0" render={<section />}>
        <div className="filters" role="search">
          <InputGroup className="w-64">
            <InputGroupInput placeholder="Filter pipelines" aria-label="Filter pipelines" value={q} onChange={(e) => setQ(e.target.value)} />
            <InputGroupAddon>
              <Search aria-hidden="true" />
            </InputGroupAddon>
          </InputGroup>
          <Segmented
            aria-label="State"
            value={standing}
            onChange={setStanding}
            choices={[
              { value: 'all', label: 'All', count: count('all') },
              { value: 'failed', label: 'Failing', count: count('failed') },
              { value: 'running', label: 'Running', count: count('running') },
              { value: 'paused', label: 'Schedule paused', count: count('paused') },
              { value: 'never', label: history ? 'No runs' : 'Never run', title: lastRuns.none, count: lastRuns.known ? count('never') : undefined },
            ]}
          />
          <Pick label="Source" value={source} onChange={setSource} options={[{ value: '', label: 'Any source' }, ...typesOf(pipelines, 'source').map((t) => ({ value: t, label: t }))]} />
          <Pick label="Destination" value={destination} onChange={setDestination} options={[{ value: '', label: 'Any destination' }, ...typesOf(pipelines, 'destination').map((t) => ({ value: t, label: t }))]} />
          {filtered && (
            <Button variant="ghost" size="sm" onClick={clear}>
              <X /> Clear filters
            </Button>
          )}
          <Tip text={someClosed ? 'Open all folders' : 'Close all folders'}>
            <Button variant="ghost" size="icon" className="ml-auto" disabled={filtered || names.length === 0} aria-label={someClosed ? 'Open all folders' : 'Close all folders'} onClick={() => folders.setAll(names, !someClosed)}>
              {someClosed ? <ChevronsUpDown /> : <ChevronsDownUp />}
            </Button>
          </Tip>
        </div>
        {past.error && (
          <p className="fail-text" role="alert" style={{ fontSize: 13, padding: '8px 16px' }}>
            Success rates could not be read{past.data ? ' again' : ''}: {past.error}
          </p>
        )}
        {unread && (
          <p className="fail-text" role="alert" style={{ fontSize: 13, padding: '8px 16px' }}>
            Some last runs could not be read: {lastRuns.error}
          </p>
        )}

        {groups.length === 0 ? (
          <Empty title="No pipeline matches" action={<Button variant="outline" onClick={clear}>Clear filters</Button>}>
            {problems.length > 0 && 'One that did not load is not listed: see the errors above.'}
          </Empty>
        ) : (
          <Table data-guide="pipelines" className={cn('pipelines-table table-fixed', history ? 'min-w-216' : 'min-w-176')}>
            {/* What these hold does not get narrower with the window: only the name does. Under 1280 the
                last run stands below its state; a table narrower than its least width scrolls. */}
            <colgroup>
              <col />
              <col className="w-24 2xl:w-[11%]" />
              <col className="w-34 xl:w-54 2xl:w-[18%]" />
              {history && <col className="w-40 2xl:w-[14%]" />}
              <col className="w-45 2xl:w-[19%]" />
              <col style={{ width: 92 }} />
            </colgroup>
            <TableHeader>
              <TableRow>
                <TableHead scope="col">Pipeline</TableHead>
                <TableHead scope="col">From and to</TableHead>
                <TableHead scope="col">Last run</TableHead>
                {history && <TableHead scope="col">Runs succeeded, {range === '7d' ? '7 days' : '24 h'}</TableHead>}
                <TableHead scope="col">Next run</TableHead>
                <TableHead scope="col">
                  <span className="sr-only">Actions</span>
                </TableHead>
              </TableRow>
            </TableHeader>
            {groups.map(([folder, list]) => {
              // A filter looks into closed folders too.
              const closed = !filtered && folder !== '' && folders.isClosed(folder)
              return (
                <TableBody key={folder}>
                  {folder && (
                    <TableRow className={cn('folder-row border-y!', !filtered && 'cursor-pointer')} data-expanded={closed ? undefined : ''} onClick={filtered ? undefined : () => folders.toggle(folder)}>
                      <TableCell className="p-0!" colSpan={closed ? 2 : history ? 6 : 5}>
                        {/* A click on it is one on its row. */}
                        <FolderToggle roomy folder={folder} count={list.length} closed={closed} disabled={filtered} />
                      </TableCell>
                      {closed && <FolderSummary list={list} runs={lastRuns.of} noRuns={noRuns} history={history} past={past.data ?? undefined} rates={rates} />}
                    </TableRow>
                  )}
                  {!closed &&
                    list.map((p) => (
                      <Row
                        key={p.name}
                        p={p}
                        runs={lastRuns.of.get(p.name)}
                        noRuns={noRuns}
                        history={history}
                        past={past.data?.get(p.name)}
                        rates={rates}
                        selected={p.name === name}
                        onOpen={open}
                      />
                    ))}
                </TableBody>
              )
            })}
          </Table>
        )}
      </Card>

      <RunDrawer name={run ? name : undefined} from={search.get('from') ?? undefined} onClose={() => navigate(back)} />
      <PipelinePanel name={run ? undefined : name} lastRuns={lastRuns} past={past} range={range} onClose={() => navigate('/pipelines')} />
    </>
  )
}
