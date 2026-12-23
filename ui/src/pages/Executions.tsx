import { useEffect, useEffectEvent, useMemo, useState } from 'react'
import { Link, useNavigate, useSearchParams } from 'react-router-dom'
import { ArrowDown, ArrowUp, ChevronLeft, ChevronRight, Search, X } from 'lucide-react'
import { useExecutionList, useExecutionPage, useMaxRangeDays, useStore, type ExecutionStateFilter } from '../api/store'
import type { Execution } from '../api/types'
import { Crumbs } from '../components/Crumbs'
import '../components/queue-run.css'
import { useLevel } from '../components/levels'
import { CopyText, Empty, JobFlow, Magnitude, MiniPlate, Skeleton, StateBadge, useLoaded } from '../components/bits'
import { clock, dayWord, duration, num, shortId, triggerLabel } from '../lib/format'

const STATE_FILTERS: { value: ExecutionStateFilter; label: string }[] = [
  { value: 'all', label: 'All' },
  { value: 'active', label: 'Active' },
  { value: 'failed', label: 'Failed' },
  { value: 'completed', label: 'Completed' },
  { value: 'cancelled', label: 'Cancelled' },
]
const RANGES: Record<string, number | null> = { '6h': 6, '24h': 24, '7d': 24 * 7, '30d': 24 * 30, all: null }
const PAGE = 15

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
  const [params, setParams] = useSearchParams()
  const navigate = useNavigate()
  const [sort, setSort] = useState<{ key: 'started' | 'took' | 'jobs'; dir: 1 | -1 }>({ key: 'started', dir: -1 })

  const state = (params.get('state') ?? 'all') as ExecutionStateFilter
  const pipeline = params.get('pipeline') ?? ''
  const trigger = params.get('trigger') ?? ''
  const range = params.get('range') ?? 'all'
  const q = params.get('q') ?? ''
  const before = params.get('before')
  // The cursors of the pages before this one, so Previous goes back exactly; a link that
  // opened a later page has none, and Previous goes to the newest page.
  const [trail, setCursors] = useState<(string | null)[]>([])
  // The newest page has no cursor, so nothing before it.
  const cursors = before === null ? [] : trail
  // A cursor is one list's (Postgres's is a run's id, the history's its own): when the history
  // turns on or off under a later page, the cursor is dropped and the newest page read.
  const [cursorList, setCursorList] = useState<string | null>(null)
  const list = useExecutionList()
  const foreign = before !== null && cursorList !== null && cursorList !== list
  const page = useExecutionPage({ state, pipeline, trigger, hours: RANGES[range] ?? null, before: foreign ? null : before }, PAGE)
  const loaded = useLoaded(`${state}${pipeline}${trigger}${range}${before}`, 250) && !page.loading

  const set = (k: string, v: string) => {
    const next = new URLSearchParams(params)
    if (v) next.set(k, v)
    else next.delete(k)
    if (k !== 'before' && k !== 'q') {
      next.delete('before')
      setCursors([])
    }
    setParams(next, { replace: true })
  }
  const clear = () => {
    setCursors([])
    setParams({}, { replace: true })
  }
  const drop = useEffectEvent(() => set('before', ''))
  useEffect(() => {
    if (foreign) drop()
  }, [foreign])
  const older = () => {
    setCursors([...cursors, before])
    setCursorList(list)
    set('before', page.next ?? '')
  }
  const newer = () => {
    set('before', cursors[cursors.length - 1] ?? '')
    setCursors(cursors.slice(0, -1))
  }

  const now = Date.now()
  const rows = useMemo(() => {
    const t = q.trim().toLowerCase()
    const found = page.rows.filter((e) => !t || e.execution_id.startsWith(t) || e.pipeline_name.includes(t))
    const key = (e: Execution) => (sort.key === 'started' ? Date.parse(e.created_at) : sort.key === 'took' ? took(e, now) : e.total_jobs)
    return found.sort((a, b) => (key(a) - key(b)) * sort.dir)
  }, [page.rows, q, sort, now])

  const known = cursors.length > 0 || !before
  const first = cursors.length * PAGE + 1
  const filtered = Boolean(pipeline || trigger || q || range !== 'all' || state !== 'all')

  const sortBtn = (key: typeof sort.key, label: string) => (
    <button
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
          <p>Every run of every pipeline, newest first. Open one to see its jobs, errors and child runs.</p>
        </div>
      </div>

      <section className="panel">
        <div className="filters" role="search">
          <div className="segmented" role="group" aria-label="State" data-guide="run-states">
            {STATE_FILTERS.map((f) => (
              <button key={f.value} aria-pressed={state === f.value} onClick={() => set('state', f.value === 'all' ? '' : f.value)}>
                {f.label}
              </button>
            ))}
          </div>
          <div className="search">
            <Search size={15} />
            <input
              className="input input-sm"
              placeholder="Filter this page"
              aria-label="Filter this page by execution ID or pipeline"
              value={q}
              onChange={(e) => set('q', e.target.value)}
            />
          </div>
          <select className="select select-sm" aria-label="Pipeline" value={pipeline} onChange={(e) => set('pipeline', e.target.value)}>
            <option value="">All pipelines</option>
            {pipelines.map((p) => (
              <option key={p.name} value={p.name}>
                {p.name}
              </option>
            ))}
          </select>
          <select className="select select-sm" aria-label="Started by" value={trigger} onChange={(e) => set('trigger', e.target.value)}>
            <option value="">Any trigger</option>
            <option value="api">Manual / API</option>
            <option value="schedule">Schedule</option>
            <option value="dlq">DLQ</option>
            <option value="pipeline_start">Started by a job</option>
          </select>
          <select className="select select-sm" aria-label="Time range" value={range} onChange={(e) => set('range', e.target.value === 'all' ? '' : e.target.value)}>
            <option value="6h">Last 6 hours</option>
            <option value="24h">Last 24 hours</option>
            <option value="7d" disabled={!history || maxDays < 7}>
              Last 7 days{history ? '' : ' (needs history)'}
            </option>
            <option value="30d" disabled={!history || maxDays < 30}>
              Last 30 days{history ? (maxDays < 30 ? ` (${maxDays} days kept)` : '') : ' (needs history)'}
            </option>
            <option value="all">{history ? `Any time (${maxDays} days kept)` : 'Any time (about a day kept)'}</option>
          </select>
          {filtered && (
            <button className="btn btn-sm btn-ghost" onClick={clear}>
              <X size={13} /> Clear filters
            </button>
          )}
        </div>

        {page.error ? (
          <Empty title="The executions could not be read">{page.error}</Empty>
        ) : !loaded ? (
          <Skeleton rows={8} />
        ) : rows.length === 0 ? (
          <Empty
            title={q && page.rows.length ? 'No execution on this page matches' : 'No executions match these filters'}
            action={
              <button className="btn" onClick={clear}>
                Clear filters
              </button>
            }
          >
            {q && page.rows.length
              ? 'The text filter reads only the page shown; page on, or clear it.'
              : pipeline
                ? `${pipeline} has no ${state === 'all' ? '' : state + ' '}runs in this range.`
                : 'Widen the time range or pick another state.'}
          </Empty>
        ) : (
          <div className="table-wrap">
            <table className="table stack-sm" data-guide="runs">
              <thead>
                <tr>
                  <th scope="col" aria-sort={sort.key === 'started' ? (sort.dir === -1 ? 'descending' : 'ascending') : 'none'}>
                    {sortBtn('started', 'Started')}
                  </th>
                  <th scope="col">Pipeline</th>
                  <th scope="col" className="hide-sm">Execution</th>
                  <th scope="col" aria-sort={sort.key === 'jobs' ? (sort.dir === -1 ? 'descending' : 'ascending') : 'none'}>
                    {sortBtn('jobs', 'Jobs')}
                  </th>
                  <th scope="col" className="r hide-sm">Records out</th>
                  <th scope="col" aria-sort={sort.key === 'took' ? (sort.dir === -1 ? 'descending' : 'ascending') : 'none'}>
                    {sortBtn('took', 'Took')}
                  </th>
                  <th scope="col">State</th>
                </tr>
              </thead>
              <tbody>
                {rows.map((e) => (
                  <tr key={e.execution_id} className="clickable" onClick={() => navigate(`/executions/${e.execution_id}`)}>
                    <td className="time-cell num s-c">
                      {clock(e.created_at)}
                      {dayWord(e.created_at) && <span className="sub">{dayWord(e.created_at)}</span>}
                    </td>
                    <td className="s-a">
                      <div className="pipe-id">
                        <MiniPlate name={e.pipeline_name} />
                        <div className="pipe-id-text">
                      <Link className="primary-cell" to={`/executions/${e.execution_id}`} onClick={(ev) => ev.stopPropagation()}>
                        {e.pipeline_name}
                      </Link>
                      <span className="sub">
                        {triggerLabel(e.triggered_by)}
                        {e.parent_execution_id && ` · depth ${e.depth}`}
                        {e.mode && ` · ${e.mode}`}
                      </span>
                      {e.reason && (
                        <span className="sub reason-line" title={e.reason}>
                          {e.reason}
                        </span>
                      )}
                        </div>
                      </div>
                    </td>
                    <td className="hide-sm">
                      <CopyText text={e.execution_id}>
                        <span className="mono">{shortId(e.execution_id)}</span>
                      </CopyText>
                    </td>
                    <td className="s-e jobs-cell">
                      <JobFlow e={e} />
                      <span className="sub num">
                        {num(e.total_jobs)} jobs
                        {e.jobs.failed > 0 && (
                          <span style={{ color: 'var(--fail)', fontWeight: 600 }}> · {num(e.jobs.failed)} failed</span>
                        )}
                      </span>
                    </td>
                    <td className="r hide-sm">
                      {e.state === 'pending' || !e.records_known ? <span className="muted">—</span> : <Magnitude n={e.records_out} />}
                    </td>
                    <td className="num s-d">
                      {e.state === 'pending' ? '—' : duration(took(e, now))}
                      {!e.completed_at && e.state !== 'pending' && <span className="sub">so far</span>}
                    </td>
                    <td className="s-b">
                      <StateBadge state={e.state} />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
        <div className="table-foot">
          <span className="num">
            {page.rows.length === 0
              ? 'No results'
              : known
                ? `${num(first)}–${num(first + page.rows.length - 1)}${page.more ? '' : ` of ${num(first + page.rows.length - 1)}`}`
                : `${num(page.rows.length)} older runs`}
          </span>
          {sort.key !== 'started' && <span className="hide-sm">Sorted within this page; pages go newest first.</span>}
          <div className="right">
            <button className="btn btn-sm btn-icon" aria-label="Previous page" disabled={!before} onClick={newer}>
              <ChevronLeft size={15} />
            </button>
            {known && <span className="num">Page {num(cursors.length + 1)}</span>}
            <button className="btn btn-sm btn-icon" aria-label="Next page" disabled={!page.more} onClick={older}>
              <ChevronRight size={15} />
            </button>
          </div>
        </div>
      </section>
    </>
  )
}
