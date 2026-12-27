import { useEffect, useEffectEvent, useState } from 'react'
import { useLocation, useNavigate } from 'react-router-dom'
import { ChevronLeft, ChevronRight, Search, X } from 'lucide-react'
import { serverNow } from '../api/client'
import type { ExecutionFilters, JobFilter, RunSort } from '../api/executionQuery'
import { useExecutionList, useExecutionPage, useMaxRangeDays, useRunCounts, useStore } from '../api/store'
import type { Execution, ExecutionState } from '../api/types'
import { Choice, ColumnHeader, type ColumnSort, type Direction } from '../components/ColumnHeader'
import { Crumbs } from '../components/Crumbs'
import { RunLink } from '../components/RunLink'
import { runAddress } from '../lib/runAddress'
import { useLevel } from '../components/levels'
import { CopyText, Empty, JobsCell, Skeleton, StateBadge } from '../components/bits'
import { useAddressParams } from '../lib/addressParams'
import { TRIGGER_LABEL, clock, dayWord, duration, num, plural, shortId, triggerLabel } from '../lib/format'
import { OPEN_RUN } from '../lib/states'
import { Card } from '@/components/ui/card'
import { InputGroup, InputGroupAddon, InputGroupInput } from '@/components/ui/input-group'
import { Button } from '@/components/ui/button'
import { Table, TableBody, TableCell, TableHeader, TableRow } from '@/components/ui/table'

const STATES: ExecutionState[] = ['running', 'pending', 'paused', 'completed', 'failed', 'cancelled']
const RANGES: Record<string, { hours: number; label: string }> = {
  '6h': { hours: 6, label: 'Last 6 hours' },
  '24h': { hours: 24, label: 'Last 24 hours' },
  '7d': { hours: 24 * 7, label: 'Last 7 days' },
  '30d': { hours: 24 * 30, label: 'Last 30 days' },
}
/** What a link may hold. The menu is one checkbox, for `some`: failed runs are found by their state. */
const JOBS: Record<JobFilter, string> = { some: 'With jobs', none: 'No jobs', failed: 'With failed jobs' }
const onlyWithJobs = (jobs: JobFilter[]) => jobs.join() === 'some'
/** For each order: what the foot calls it, and the words for descending and ascending. */
const SORTS: Record<RunSort, { name: string; desc: string; asc: string }> = {
  created_at: { name: 'start', desc: 'newest first', asc: 'oldest first' },
  pipeline: { name: 'pipeline', desc: 'last name first', asc: 'first name first' },
  jobs: { name: 'jobs', desc: 'most first', asc: 'fewest first' },
  records_out: { name: 'records out', desc: 'most first', asc: 'fewest first' },
  duration: { name: 'time taken', desc: 'longest first', asc: 'shortest first' },
}
const FILTERS = ['range', 'pipeline', 'trigger', 'id', 'jobs', 'state']
const PAGE = 15
/** More pipelines than this in one address are more than some proxies let through. */
const SELECT_ALL_MAX = 100
/** For each later page that was paged to: the cursor of the page before it (null: the newest), so
 * Previous goes back exactly, also after the browser's Back and from another page of the console.
 * Keyed by the list as well, for a cursor is one list's. */
const pageBefore = new Map<string, string | null>()

const took = (e: Execution, now: number) => (e.completed_at ? Date.parse(e.completed_at) : now) - Date.parse(e.created_at)
const capital = (text: string) => text[0].toUpperCase() + text.slice(1)
const toggled = <T,>(all: T[], one: T) => (all.includes(one) ? all.filter((x) => x !== one) : [...all, one])

/** The choices the address holds of each filter that takes several. */
function picked(params: URLSearchParams) {
  const listed = (name: string) => (params.get(name) ?? '').split(',').filter(Boolean)
  return {
    // A link may say `active` for every state a run is open in.
    state: [...new Set(listed('state').flatMap((s) => (s === 'active' ? OPEN_RUN : [s as ExecutionState])))],
    pipeline: params.getAll('pipeline').filter(Boolean),
    trigger: listed('trigger'),
    jobs: listed('jobs') as JobFilter[],
  }
}

/** `value` once it has stood still for a moment, so the manager is not asked for every letter. */
function useSettled(value: string, ms = 300) {
  const [settled, setSettled] = useState(value)
  useEffect(() => {
    const t = window.setTimeout(() => setSettled(value), ms)
    return () => window.clearTimeout(t)
  }, [value, ms])
  return value === '' ? '' : settled
}

/** The pipelines to pick from: those deployed, and any other that has runs or is picked. */
function PipelineMenu({ chosen, counts, onChange }: { chosen: string[]; counts: Record<string, number> | null; onChange: (next: (names: string[]) => string[]) => void }) {
  const pipelines = useStore((s) => s.pipelines)
  const [text, setText] = useState('')
  const deployed = new Set(pipelines.map((p) => p.name))
  const others = [...new Set([...chosen, ...Object.keys(counts ?? {})])].filter((name) => !deployed.has(name)).sort((a, b) => a.localeCompare(b))
  const wanted = text.trim().toLowerCase()
  const found = [...pipelines.map((p) => ({ name: p.name, folder: p.folder })), ...others.map((name) => ({ name, folder: 'not deployed' }))].filter((p) =>
    `${p.folder}/${p.name}`.toLowerCase().includes(wanted),
  )
  return (
    <>
      <InputGroup className="mb-1.5 h-8">
        <InputGroupInput placeholder="Search pipelines or folders" aria-label="Search pipelines or folders" value={text} onChange={(e) => setText(e.target.value)} />
        <InputGroupAddon>
          <Search aria-hidden="true" />
        </InputGroupAddon>
      </InputGroup>
      <div className="max-h-64 overflow-y-auto">
        {found.map((p) => (
          <Choice key={p.name} on={chosen.includes(p.name)} onChange={() => onChange((names) => toggled(names, p.name))} count={counts && (counts[p.name] ?? 0)}>
            <span className="truncate" title={p.name}>
              {p.name}
            </span>
            {p.folder && (
              <span className="max-w-[40%] shrink-0 truncate text-xs text-muted-foreground" title={p.folder}>
                {p.folder}
              </span>
            )}
          </Choice>
        ))}
        {found.length === 0 && <p className="px-2 py-3 text-sm text-muted-foreground">No pipeline matches.</p>}
      </div>
      {wanted && found.length > 1 && found.length <= SELECT_ALL_MAX && (
        <button
          type="button"
          className="mt-1.5 cursor-pointer rounded-md px-2 py-1.5 text-left text-sm font-medium text-link hover:bg-accent"
          onClick={() => onChange((names) => [...new Set([...names, ...found.map((p) => p.name)])])}
        >
          Select all {num(found.length)} found
        </button>
      )}
      {wanted && found.length > SELECT_ALL_MAX && (
        <p className="px-2 pt-2 text-xs text-muted-foreground">
          {num(found.length)} found. Search for fewer than {num(SELECT_ALL_MAX + 1)} to select all at once.
        </p>
      )}
    </>
  )
}

/** One page of the manager's list at a time. The filters, the order and the counts are the
 * manager's (`GET /executions/page`, `/executions/counts`, or the history's), so they are of every run
 * and not of the page shown. */
export function Executions() {
  const { history } = useLevel()
  const maxDays = useMaxRangeDays()
  const [params, change] = useAddressParams()

  const { state: states, pipeline: pipelines, trigger: triggers, jobs } = picked(params)
  const range = Object.keys(RANGES).find((r) => r === params.get('range')) ?? ''
  const id = params.get('id') ?? ''
  const sort = (Object.keys(SORTS) as RunSort[]).find((s) => s === params.get('sort')) ?? 'created_at'
  const order: Direction = params.get('order') === 'asc' ? 'asc' : 'desc'
  const before = params.get('after')
  const run = params.get('run')
  const at = useLocation()
  const navigate = useNavigate()

  const chosen: ExecutionFilters = { states, pipelines, triggers, jobs, id: useSettled(id.trim()), hours: RANGES[range]?.hours ?? null, sort, order, before: null }
  // A cursor is one list's (it says how far each store was read): when the history
  // turns on or off under a later page, the cursor is dropped and the newest page read.
  const [cursorList, setCursorList] = useState<string | null>(null)
  const list = useExecutionList()
  const pageKey = (cursor: string | null) => JSON.stringify([list, chosen, cursor])
  // The cursors of the pages before this one, the first page's first. A link that opened a later
  // page has none, and Previous goes to the first page.
  const cursors: (string | null)[] = []
  for (let c = pageBefore.get(pageKey(before)); c !== undefined; c = pageBefore.get(pageKey(c))) cursors.unshift(c)
  const foreign = before !== null && cursorList !== null && cursorList !== list
  const page = useExecutionPage({ ...chosen, before: foreign ? null : before }, PAGE)
  const { total: counted, counts } = useRunCounts(chosen)
  const loaded = !page.loading

  const set = (name: string, value = '') =>
    change((p) => {
      if (value) p.set(name, value)
      else p.delete(name)
      if (name !== 'after') p.delete('after')
    }, name === 'id')
  /** Ticks a choice, or takes the tick away: of the choices as the last click left them. */
  const toggle = (name: 'state' | 'trigger', one: string) =>
    change((p) => {
      p.set(name, toggled<string>(picked(p)[name], one).join(','))
      if (!p.get(name)) p.delete(name)
      p.delete('after')
    })
  const toggleWithJobs = () =>
    change((p) => {
      if (onlyWithJobs(picked(p).jobs)) p.delete('jobs')
      else p.set('jobs', 'some')
      p.delete('after')
    })
  const pickPipelines = (next: (names: string[]) => string[]) =>
    change((p) => {
      const names = next(picked(p).pipeline)
      p.delete('pipeline')
      for (const name of names) p.append('pipeline', name)
      p.delete('after')
    })
  const clear = () => change((p) => [...FILTERS, 'after'].forEach((name) => p.delete(name)))
  const drop = useEffectEvent(() => set('after'))
  useEffect(() => {
    if (foreign) drop()
  }, [foreign])
  const older = () => {
    pageBefore.set(pageKey(page.next), before)
    setCursorList(list)
    set('after', page.next ?? '')
  }
  const newer = () => set('after', cursors[cursors.length - 1] ?? '')

  const now = serverNow()
  // Until the next answer is here the last one stays, dimmed: the page does not jump while the
  // choices of a filter are ticked.
  const rows = page.error ? [] : loaded ? page.rows : page.old
  // Its number is known only when the pages were turned from the first one.
  const known = before === null || cursors[0] === null
  const first = cursors.length * PAGE + 1
  const last = first + page.rows.length - 1
  const read = loaded && !page.error
  // A first page without another after it says itself how many runs there are. All else is the
  // counts', which are read less often: a first page with another after it has at least one more run.
  const total = before === null && read ? (!page.more ? last : counted === null ? null : Math.max(counted, last + 1)) : counted
  // Runs start and leave the list while a later page is open. Where it is now is known only while its
  // number and the counts say the same.
  const placed = known && (!read || total === null || (page.more ? total > last : total === last))

  const chips = [
    { name: 'Started', param: 'range', text: RANGES[range]?.label ?? '' },
    { name: 'Pipeline', param: 'pipeline', text: pipelines.length > 3 ? `${pipelines.slice(0, 2).join(', ')} and ${pipelines.length - 2} more` : pipelines.join(', ') },
    { name: 'Started by', param: 'trigger', text: triggers.map((t) => TRIGGER_LABEL[t as keyof typeof TRIGGER_LABEL] ?? t).join(', ') },
    { name: 'Execution', param: 'id', text: id },
    { name: 'Jobs', param: 'jobs', text: jobs.map((j) => JOBS[j] ?? j).join(', ') },
    { name: 'State', param: 'state', text: states.map(capital).join(', ') },
  ].filter((c) => c.text)

  const sortBy = (key: RunSort): ColumnSort => {
    const now = key === sort ? order : null
    const next: Direction = now === null ? (key === 'pipeline' ? 'asc' : 'desc') : now === 'desc' ? 'asc' : 'desc'
    return {
      now,
      says: `Sort by ${SORTS[key].name}, ${SORTS[key][next]}`,
      onPress: () =>
        change((p) => {
          for (const name of ['sort', 'order', 'after']) p.delete(name)
          if (key !== 'created_at') p.set('sort', key)
          if (next === 'asc') p.set('order', next)
        }),
    }
  }
  const times = [
    { value: '', label: history ? `Any time (${plural(maxDays, 'day')} kept)` : 'Any time (about a day kept)', off: false },
    ...Object.entries(RANGES).map(([value, { hours, label }]) => {
      const off = hours > 24 && (!history || maxDays < hours / 24)
      return { value, off, label: off ? `${label} (${history ? `${plural(maxDays, 'day')} kept` : 'needs history'})` : label }
    }),
  ]

  return (
    <>
      <Crumbs title="Executions" items={[{ label: 'Executions' }]} />
      <div className="page-head">
        <div>
          <h1>Executions</h1>
          <p>Every run of every pipeline. Select a column’s name to filter, its arrow to sort.</p>
        </div>
      </div>

      <Card render={<section />} className="gap-0 py-0">
        {chips.length > 0 && (
          <div className="flex flex-wrap items-center gap-2 border-b px-4 py-2.5 text-sm" role="group" aria-label="Filters">
            {total !== null && read && <b className="mr-1 font-medium tabular-nums">{plural(total, 'run')}</b>}
            {chips.map((c) => (
              <span key={c.name} className="inline-flex h-7 max-w-full items-center gap-1.5 rounded-full border bg-muted/50 pr-1 pl-3">
                <span className="shrink-0 text-muted-foreground">{c.name}:</span>{' '}
                <span className="max-w-[60ch] truncate" title={c.text}>
                  {c.text}
                </span>
                <button type="button" aria-label={`Clear ${c.name}`} className="grid size-5 shrink-0 cursor-pointer place-items-center rounded-full hover:bg-accent" onClick={() => set(c.param)}>
                  <X size={13} />
                </button>
              </span>
            ))}
            <Button variant="ghost" size="sm" onClick={clear}>
              Clear all
            </Button>
          </div>
        )}
        {page.note && !page.error && (
          <p role="status" className="px-4 py-2.5 text-sm text-warn">
            {page.note}
          </p>
        )}
        <Table data-guide={rows.length > 0 ? 'runs' : undefined}>
          <TableHeader>
            <TableRow className="hover:bg-transparent has-aria-expanded:bg-transparent">
              <ColumnHeader
                label="Started"
                sort={sortBy('created_at')}
                filter={{
                  on: range !== '',
                  onClear: () => set('range'),
                  menu: times.map((t) => (
                    <button
                      key={t.value}
                      type="button"
                      aria-pressed={range === t.value}
                      disabled={t.off}
                      className="w-full cursor-pointer rounded-md px-2 py-1.5 text-left text-sm hover:bg-accent disabled:pointer-events-none disabled:text-muted-foreground aria-pressed:font-medium aria-pressed:text-link"
                      onClick={() => set('range', t.value)}
                    >
                      {t.label}
                    </button>
                  )),
                }}
              />
              <ColumnHeader
                label="Pipeline"
                sort={sortBy('pipeline')}
                filter={{
                  on: pipelines.length > 0,
                  onClear: () => set('pipeline'),
                  width: 'w-80',
                  menu: <PipelineMenu chosen={pipelines} counts={counts && counts.pipelines} onChange={pickPipelines} />,
                }}
              />
              <ColumnHeader
                label="Started by"
                filter={{
                  on: triggers.length > 0,
                  onClear: () => set('trigger'),
                  menu: Object.entries(TRIGGER_LABEL).map(([t, label]) => (
                    <Choice key={t} on={triggers.includes(t)} onChange={() => toggle('trigger', t)} count={counts && (counts.triggers[t] ?? 0)}>
                      {label}
                    </Choice>
                  )),
                }}
              />
              <ColumnHeader
                label="Execution"
                filter={{
                  on: id !== '',
                  onClear: () => set('id'),
                  width: 'w-72',
                  menu: (
                    <InputGroup className="h-8">
                      <InputGroupInput placeholder="Paste or type an ID" aria-label="Execution ID" value={id} onChange={(e) => set('id', e.target.value)} />
                      <InputGroupAddon>
                        <Search aria-hidden="true" />
                      </InputGroupAddon>
                    </InputGroup>
                  ),
                }}
              />
              <ColumnHeader
                label="Jobs"
                sort={sortBy('jobs')}
                filter={{
                  on: jobs.length > 0,
                  onClear: () => set('jobs'),
                  menu: (
                    <Choice on={onlyWithJobs(jobs)} onChange={toggleWithJobs} count={counts && (counts.jobs.some ?? 0)}>
                      Only runs with jobs
                    </Choice>
                  ),
                }}
              />
              <ColumnHeader label="Records out" right sort={sortBy('records_out')} />
              <ColumnHeader label="Took" sort={sortBy('duration')} />
              <ColumnHeader
                label="State"
                filter={{
                  on: states.length > 0,
                  onClear: () => set('state'),
                  width: 'w-52',
                  guide: 'run-states',
                  menu: STATES.map((s) => (
                    <Choice key={s} on={states.includes(s)} onChange={() => toggle('state', s)} count={counts && (counts.states[s] ?? 0)}>
                      <StateBadge state={s} />
                    </Choice>
                  )),
                }}
              />
            </TableRow>
          </TableHeader>
          <TableBody aria-busy={!loaded} className="aria-busy:opacity-60">
            {rows.map((e) => (
              <TableRow key={e.execution_id} className="run-row cursor-pointer" data-open={e.execution_id === run ? '' : undefined} onClick={() => navigate(runAddress(at, e.execution_id))}>
                <TableCell className="num">
                  {clock(e.created_at)}
                  {dayWord(e.created_at) && <span className="sub">{dayWord(e.created_at)}</span>}
                </TableCell>
                <TableCell>
                  <RunLink id={e.execution_id} className="primary-cell block w-fit max-w-[36ch] truncate" title={e.pipeline_name} onClick={(ev) => ev.stopPropagation()}>
                    {e.pipeline_name}
                  </RunLink>
                  <span className="sub">
                    {[e.mode, e.parent_execution_id && `depth ${e.depth}`].filter(Boolean).join(' · ')}
                  </span>
                  {e.reason && (
                    <span className="sub max-w-[24ch] truncate" title={e.reason}>
                      {e.reason}
                    </span>
                  )}
                </TableCell>
                <TableCell className="whitespace-nowrap text-muted-foreground">{triggerLabel(e.triggered_by)}</TableCell>
                <TableCell>
                  <CopyText text={e.execution_id}>
                    <span className="mono">{shortId(e.execution_id)}</span>
                  </CopyText>
                </TableCell>
                <TableCell className="jobs-cell">
                  <JobsCell e={e}>
                    {e.jobs.failed > 0 && (
                      <span style={{ color: 'var(--fail)', fontWeight: 600 }}> · {num(e.jobs.failed)} failed</span>
                    )}
                  </JobsCell>
                </TableCell>
                <TableCell className="text-right">
                  {e.state === 'pending' || !e.records_known ? <span className="dim">—</span> : num(e.records_out)}
                </TableCell>
                <TableCell className="num">
                  {duration(took(e, now))}
                  {!e.completed_at && <span className="sub">so far</span>}
                </TableCell>
                <TableCell>
                  <StateBadge state={e.state} />
                  {e.records_failed > 0 && (
                    <span className="sub mt-1" style={{ color: 'var(--fail)', fontWeight: 600 }}>
                      {plural(e.records_failed, 'record')} failed
                    </span>
                  )}
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
        {page.error ? (
          <Empty title="The executions could not be read">{page.error}</Empty>
        ) : rows.length > 0 ? null : !loaded ? (
          <Skeleton rows={8} />
        ) : before !== null ? (
          <Empty
            title="No more executions"
            action={
              <Button variant="outline" onClick={() => set('after')}>
                Go to the first page
              </Button>
            }
          >
            The runs that were on this page are no longer in the list.
          </Empty>
        ) : chips.length > 0 ? (
          <Empty
            title="No executions match these filters"
            action={
              <Button variant="outline" onClick={clear}>
                Clear all filters
              </Button>
            }
          >
            Clear one of the filters above, or all of them.
          </Empty>
        ) : (
          <Empty title="No executions">Nothing has run yet, or its runs are no longer kept.</Empty>
        )}
        <div className="table-foot">
          <span className="num">
            {page.error
              ? ''
              : !loaded
                ? 'Loading…'
                : rows.length === 0
                  ? 'No results'
                  : `${placed ? `${num(first)}–${num(last)}` : num(rows.length)}${total === null ? '' : ` of ${plural(total, 'run')}`}`}
          </span>
          {loaded && rows.length > 0 && (
            <span>
              Sorted by {SORTS[sort].name}
              {sort !== 'pipeline' && `, ${SORTS[sort][order]}`}, over all pages
            </span>
          )}
          <div className="right">
            <Button variant="outline" size="icon-sm" aria-label="Previous page" disabled={!before} onClick={newer}>
              <ChevronLeft />
            </Button>
            {known && (
              <span className="num">
                Page {num(cursors.length + 1)}
                {total !== null && placed && total >= first && ` of ${num(Math.ceil(total / PAGE))}`}
              </span>
            )}
            <Button variant="outline" size="icon-sm" aria-label="Next page" disabled={!page.more} onClick={older}>
              <ChevronRight />
            </Button>
          </div>
        </div>
      </Card>
    </>
  )
}
