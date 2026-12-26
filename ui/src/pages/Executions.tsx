import { useEffect, useEffectEvent, useMemo, useState } from 'react'
import { useLocation, useNavigate } from 'react-router-dom'
import { ArrowDown, ArrowUp, ChevronLeft, ChevronRight, Search, X } from 'lucide-react'
import { serverNow } from '../api/client'
import { useExecutionList, useExecutionPage, useMaxRangeDays, useStore } from '../api/store'
import type { ExecutionStateFilter } from '../api/executionQuery'
import type { Execution } from '../api/types'
import { Pick, SearchPick, Segmented } from '../components/controls'
import { Crumbs } from '../components/Crumbs'
import { RunLink } from '../components/RunLink'
import { runAddress } from '../lib/runAddress'
import { useLevel } from '../components/levels'
import { CopyText, Empty, FailedRecordsTag, JobsCell, Skeleton, StateBadge, useLoaded } from '../components/bits'
import { useAddressParams } from '../lib/addressParams'
import { TRIGGER_LABEL, clock, dayWord, duration, isIdOf, num, plural, shortId, triggerLabel } from '../lib/format'
import { Card } from '@/components/ui/card'
import { InputGroup, InputGroupAddon, InputGroupInput } from '@/components/ui/input-group'
import { Button } from '@/components/ui/button'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table'

const STATE_FILTERS: { value: ExecutionStateFilter; label: string }[] = [
  { value: 'all', label: 'All' },
  { value: 'active', label: 'Active' },
  { value: 'failed', label: 'Failed' },
  { value: 'completed', label: 'Completed' },
  { value: 'cancelled', label: 'Cancelled' },
]
const RANGES: Record<string, number | null> = { '6h': 6, '24h': 24, '7d': 24 * 7, '30d': 24 * 30, all: null }
const PAGE = 15
/** For each later page that was paged to: the cursor of the page before it (null: the newest), so
 * Previous goes back exactly, also after the browser's Back and from another page of the console.
 * Keyed by the list as well, since one run's id can be a cursor of two lists. */
const pageBefore = new Map<string, string | null>()

function took(e: Execution, now: number) {
  const end = e.completed_at ? Date.parse(e.completed_at) : now
  return end - Date.parse(e.created_at)
}

/** One page of the manager's list at a time: the state, pipeline, trigger and range filters
 * and the paging are the manager's (`GET /executions`), so a deployment with a million runs
 * pages through them; the text box and the sort work on the page shown. */
export function Executions() {
  const pipelines = useStore((s) => s.pipelines)
  const { history } = useLevel()
  const maxDays = useMaxRangeDays()
  const [params, change] = useAddressParams()
  const [sort, setSort] = useState<{ key: 'started' | 'took' | 'jobs'; dir: 1 | -1 }>({ key: 'started', dir: -1 })

  const state = (params.get('state') ?? 'all') as ExecutionStateFilter
  const pipeline = params.get('pipeline') ?? ''
  const trigger = params.get('trigger') ?? ''
  const range = params.get('range') ?? 'all'
  const q = params.get('q') ?? ''
  const before = params.get('before')
  const run = params.get('run')
  const at = useLocation()
  const navigate = useNavigate()
  // A cursor is one list's (Postgres's is a run's id, the history's its own): when the history
  // turns on or off under a later page, the cursor is dropped and the newest page read.
  const [cursorList, setCursorList] = useState<string | null>(null)
  const list = useExecutionList()
  const pageKey = (cursor: string | null) => JSON.stringify([list, state, pipeline, trigger, range, cursor])
  // The cursors of the pages before this one, the newest first. A link that opened a later page
  // has none, and Previous goes to the newest page.
  const cursors: (string | null)[] = []
  for (let c = pageBefore.get(pageKey(before)); c !== undefined; c = pageBefore.get(pageKey(c))) cursors.unshift(c)
  const foreign = before !== null && cursorList !== null && cursorList !== list
  const page = useExecutionPage({ state, pipeline, trigger, hours: RANGES[range] ?? null, before: foreign ? null : before }, PAGE)
  const loaded = useLoaded(`${state}${pipeline}${trigger}${range}${before}`, 250) && !page.loading

  const set = (k: string, v: string) => {
    change((p) => {
      if (v) p.set(k, v)
      else p.delete(k)
      if (k !== 'before' && k !== 'q') p.delete('before')
    }, k === 'q')
  }
  const clear = () => change((p) => [...p.keys()].forEach((k) => p.delete(k)))
  const drop = useEffectEvent(() => set('before', ''))
  useEffect(() => {
    if (foreign) drop()
  }, [foreign])
  const older = () => {
    pageBefore.set(pageKey(page.next), before)
    setCursorList(list)
    set('before', page.next ?? '')
  }
  const newer = () => set('before', cursors[cursors.length - 1] ?? '')

  const now = serverNow()
  const rows = useMemo(() => {
    const t = q.trim().toLowerCase()
    const found = page.rows.filter((e) => !t || isIdOf(e.execution_id, t) || e.pipeline_name.toLowerCase().includes(t))
    const key = (e: Execution) => (sort.key === 'started' ? Date.parse(e.created_at) : sort.key === 'took' ? took(e, now) : e.total_jobs)
    return found.sort((a, b) => (key(a) - key(b)) * sort.dir)
  }, [page.rows, q, sort, now])

  // Its number is known only when the pages were turned from the newest one.
  const known = before === null || cursors[0] === null
  const first = cursors.length * PAGE + 1
  const filtered = Boolean(pipeline || trigger || q || range !== 'all' || state !== 'all')

  const sortBtn = (key: typeof sort.key, label: string) => (
    <button
      className="inline-flex cursor-pointer items-center gap-1 whitespace-nowrap hover:text-foreground"
      onClick={() => setSort((s) => ({ key, dir: s.key === key ? ((-s.dir) as 1 | -1) : -1 }))}
      aria-label={`Sort by ${label}`}
    >
      {label}
      {sort.key === key && (sort.dir === -1 ? <ArrowDown size={12} /> : <ArrowUp size={12} />)}
    </button>
  )

  return (
    <>
      <Crumbs title="Executions" items={[{ label: 'Executions' }]} />
      <div className="page-head">
        <div>
          <h1>Executions</h1>
          <p>Every run of every pipeline, newest first.</p>
        </div>
      </div>

      <Card render={<section />}>
        <div className="filters" role="search">
          <Segmented aria-label="State" data-guide="run-states" value={state} choices={STATE_FILTERS} onChange={(v) => set('state', v === 'all' ? '' : v)} />
          <InputGroup className="w-40 max-w-72 grow">
            <InputGroupInput
              placeholder="Filter this page"
              aria-label="Filter this page by execution ID or pipeline"
              value={q}
              onChange={(e) => set('q', e.target.value)}
            />
            <InputGroupAddon>
              <Search aria-hidden="true" />
            </InputGroupAddon>
          </InputGroup>
          <SearchPick
            label="Pipeline"
            value={pipeline}
            onChange={(v) => set('pipeline', v)}
            options={[{ value: '', label: 'All pipelines' }, ...pipelines.map((p) => ({ value: p.name, label: p.name }))]}
          />
          <Pick
            label="Started by"
            value={trigger}
            onChange={(v) => set('trigger', v)}
            options={[
              { value: '', label: 'Any trigger' },
              ...Object.entries(TRIGGER_LABEL).map(([value, label]) => ({ value, label })),
            ]}
          />
          <Pick
            label="Time range"
            value={range}
            onChange={(v) => set('range', v === 'all' ? '' : v)}
            options={[
              { value: '6h', label: 'Last 6 hours' },
              { value: '24h', label: 'Last 24 hours' },
              { value: '7d', label: `Last 7 days${history ? '' : ' (needs history)'}`, disabled: !history || maxDays < 7 },
              {
                value: '30d',
                label: `Last 30 days${history ? (maxDays < 30 ? ` (${plural(maxDays, 'day')} kept)` : '') : ' (needs history)'}`,
                disabled: !history || maxDays < 30,
              },
              { value: 'all', label: history ? `Any time (${plural(maxDays, 'day')} kept)` : 'Any time (about a day kept)' },
            ]}
          />
          {filtered && (
            <Button variant="ghost" size="sm" onClick={clear}>
              <X /> Clear filters
            </Button>
          )}
        </div>

        {page.note && !page.error && (
          <p role="status" className="px-4 py-2.5 text-sm text-warn">
            {page.note}
          </p>
        )}
        {page.error ? (
          <Empty title="The executions could not be read">{page.error}</Empty>
        ) : !loaded ? (
          <Skeleton rows={8} />
        ) : rows.length === 0 ? (
          <Empty
            title={q && page.rows.length ? 'No execution on this page matches' : 'No executions match these filters'}
            action={
              <Button variant="outline" onClick={clear}>
                Clear filters
              </Button>
            }
          >
            {q && page.rows.length
              ? 'The text filter reads only the page shown; page on, or clear it.'
              : pipeline
                ? `${pipeline} has no ${state === 'all' ? '' : state + ' '}runs in this range.`
                : 'Widen the time range or pick another state.'}
          </Empty>
        ) : (
            <Table data-guide="runs">
              <TableHeader>
                <TableRow>
                  <TableHead scope="col" aria-sort={sort.key === 'started' ? (sort.dir === -1 ? 'descending' : 'ascending') : 'none'}>
                    {sortBtn('started', 'Started')}
                  </TableHead>
                  <TableHead scope="col">Pipeline</TableHead>
                  <TableHead scope="col">Execution</TableHead>
                  <TableHead scope="col" aria-sort={sort.key === 'jobs' ? (sort.dir === -1 ? 'descending' : 'ascending') : 'none'}>
                    {sortBtn('jobs', 'Jobs')}
                  </TableHead>
                  <TableHead scope="col" className="text-right">Records out</TableHead>
                  <TableHead scope="col" aria-sort={sort.key === 'took' ? (sort.dir === -1 ? 'descending' : 'ascending') : 'none'}>
                    {sortBtn('took', 'Took')}
                  </TableHead>
                  <TableHead scope="col">State</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {rows.map((e) => (
                  <TableRow key={e.execution_id} className="run-row cursor-pointer" data-open={e.execution_id === run ? '' : undefined} onClick={() => navigate(runAddress(at, e.execution_id))}>
                    <TableCell className="num">
                      {clock(e.created_at)}
                      {dayWord(e.created_at) && <span className="sub">{dayWord(e.created_at)}</span>}
                    </TableCell>
                    <TableCell>
                      <RunLink id={e.execution_id} className="primary-cell" onClick={(ev) => ev.stopPropagation()}>
                        {e.pipeline_name}
                      </RunLink>
                      <span className="sub">
                        {triggerLabel(e.triggered_by)}
                        {e.parent_execution_id && ` · depth ${e.depth}`}
                        {e.mode && ` · ${e.mode}`}
                      </span>
                      {e.reason && (
                        <span className="sub max-w-[34ch] truncate" title={e.reason}>
                          {e.reason}
                        </span>
                      )}
                    </TableCell>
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
                      {e.state === 'pending' ? '—' : duration(took(e, now))}
                      {!e.completed_at && e.state !== 'pending' && <span className="sub">so far</span>}
                    </TableCell>
                    <TableCell>
                      <span className="flex items-center gap-1.5">
                        <StateBadge state={e.state} />
                        {e.records_failed > 0 && <FailedRecordsTag count={e.records_failed} />}
                      </span>
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
        )}
        <div className="table-foot">
          <span className="num">
            {page.error
              ? ''
              : !loaded
                ? 'Loading…'
                : page.rows.length === 0
                  ? 'No results'
                  : known
                    ? `${num(first)}–${num(first + page.rows.length - 1)}${page.more ? '' : ` of ${num(first + page.rows.length - 1)}`}`
                    : plural(page.rows.length, 'older run')}
          </span>
          {sort.key !== 'started' && <span>Sorted within this page; pages go newest first.</span>}
          <div className="right">
            <Button variant="outline" size="icon-sm" aria-label="Previous page" disabled={!before} onClick={newer}>
              <ChevronLeft />
            </Button>
            {known && <span className="num">Page {num(cursors.length + 1)}</span>}
            <Button variant="outline" size="icon-sm" aria-label="Next page" disabled={!page.more} onClick={older}>
              <ChevronRight />
            </Button>
          </div>
        </div>
      </Card>
    </>
  )
}
