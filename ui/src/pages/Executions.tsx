import { useMemo, useState } from 'react'
import { Link, useNavigate, useSearchParams } from 'react-router-dom'
import { ArrowDown, ArrowUp, ChevronLeft, ChevronRight, Search, X } from 'lucide-react'
import { useRecordsKnown, useStore } from '../api/store'
import type { Execution, ExecutionState } from '../api/types'
import { Crumbs } from '../components/Crumbs'
import { useLevel } from '../components/levels'
import { CopyText, Empty, JobFlow, Magnitude, MiniPlate, Skeleton, StateBadge, useLoaded } from '../components/bits'
import { clock, dayWord, duration, num, shortId } from '../lib/format'

type StateFilter = 'all' | 'active' | ExecutionState
const STATE_FILTERS: { value: StateFilter; label: string }[] = [
  { value: 'all', label: 'All' },
  { value: 'active', label: 'Active' },
  { value: 'failed', label: 'Failed' },
  { value: 'completed', label: 'Completed' },
  { value: 'cancelled', label: 'Cancelled' },
]
const RANGES: Record<string, number> = { '6h': 6, '24h': 24, '7d': 24 * 7, '30d': 24 * 30, all: Infinity }
const PAGE = 15

const isActive = (e: Execution) => e.state === 'running' || e.state === 'paused' || e.state === 'pending'

function took(e: Execution, now: number) {
  const end = e.completed_at ? Date.parse(e.completed_at) : now
  return end - Date.parse(e.created_at)
}

export function Executions() {
  const recordsKnown = useRecordsKnown()
  const executions = useStore((s) => s.executions)
  const pipelines = useStore((s) => s.pipelines)
  const { history } = useLevel()
  const [params, setParams] = useSearchParams()
  const navigate = useNavigate()
  const [sort, setSort] = useState<{ key: 'started' | 'took' | 'jobs'; dir: 1 | -1 }>({ key: 'started', dir: -1 })

  const state = (params.get('state') ?? 'all') as StateFilter
  const pipeline = params.get('pipeline') ?? ''
  const trigger = params.get('trigger') ?? ''
  const range = params.get('range') ?? 'all'
  const q = params.get('q') ?? ''
  const page = Number(params.get('page') ?? '1')
  const loaded = useLoaded(`${state}${pipeline}${trigger}${range}${q}`, 250)

  const set = (k: string, v: string) => {
    const next = new URLSearchParams(params)
    if (v) next.set(k, v)
    else next.delete(k)
    if (k !== 'page') next.delete('page')
    setParams(next, { replace: true })
  }

  const now = Date.now()
  const base = useMemo(
    () =>
      executions.filter((e) => {
        if (pipeline && e.pipeline_name !== pipeline) return false
        if (trigger && e.triggered_by !== trigger) return false
        if (now - Date.parse(e.created_at) > RANGES[range] * 3600_000) return false
        const t = q.trim().toLowerCase()
        if (t && !e.execution_id.startsWith(t) && !e.pipeline_name.includes(t)) return false
        return true
      }),
    [executions, pipeline, trigger, range, q, now],
  )
  const counts = useMemo(() => {
    const c: Record<string, number> = { all: base.length, active: base.filter(isActive).length }
    for (const e of base) c[e.state] = (c[e.state] ?? 0) + 1
    return c
  }, [base])
  const rows = useMemo(() => {
    const filtered = base.filter((e) => (state === 'all' ? true : state === 'active' ? isActive(e) : e.state === state))
    const key = (e: Execution) => (sort.key === 'started' ? Date.parse(e.created_at) : sort.key === 'took' ? took(e, now) : e.total_jobs)
    return filtered.sort((a, b) => (key(a) - key(b)) * sort.dir)
  }, [base, state, sort, now])

  const pages = Math.max(1, Math.ceil(rows.length / PAGE))
  const shown = rows.slice((page - 1) * PAGE, page * PAGE)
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
          <div className="segmented" role="group" aria-label="State">
            {STATE_FILTERS.map((f) => (
              <button key={f.value} aria-pressed={state === f.value} onClick={() => set('state', f.value === 'all' ? '' : f.value)}>
                {f.label} <span className="count num">{counts[f.value] ?? 0}</span>
              </button>
            ))}
          </div>
          <div className="search">
            <Search size={15} />
            <input
              className="input input-sm"
              placeholder="Execution ID or pipeline"
              aria-label="Filter by execution ID or pipeline"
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
            <option value="7d" disabled={!history}>
              Last 7 days{history ? '' : ' (needs history)'}
            </option>
            <option value="30d" disabled={!history}>
              Last 30 days{history ? '' : ' (needs history)'}
            </option>
            <option value="all">{history ? 'Any time (30 days kept)' : 'Any time (about a day kept)'}</option>
          </select>
          {filtered && (
            <button className="btn btn-sm btn-ghost" onClick={() => setParams({}, { replace: true })}>
              <X size={13} /> Clear filters
            </button>
          )}
        </div>

        {!loaded ? (
          <Skeleton rows={8} />
        ) : rows.length === 0 ? (
          <Empty
            title="No executions match these filters"
            action={
              <button className="btn" onClick={() => setParams({}, { replace: true })}>
                Clear filters
              </button>
            }
          >
            {pipeline ? `${pipeline} has no ${state === 'all' ? '' : state + ' '}runs in this range.` : 'Widen the time range or pick another state.'}
          </Empty>
        ) : (
          <div className="table-wrap">
            <table className="table stack-sm">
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
                {shown.map((e) => (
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
                        {e.triggered_by === 'schedule'
                          ? 'Schedule'
                          : e.triggered_by === 'pipeline_start'
                            ? `Started by a job · depth ${e.depth}`
                            : e.triggered_by === 'dlq'
                              ? 'DLQ'
                              : 'Manual / API'}
                        {e.mode && ` · ${e.mode}`}
                      </span>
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
                      {e.state === 'pending' || !recordsKnown ? <span className="muted">—</span> : <Magnitude n={e.records_out} />}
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
            {rows.length === 0 ? 'No results' : `${(page - 1) * PAGE + 1}–${Math.min(page * PAGE, rows.length)} of ${num(rows.length)}`}
          </span>
          <span className="hide-sm">Record volume dots grow by order of magnitude.</span>
          <div className="right">
            <button className="btn btn-sm btn-icon" aria-label="Previous page" disabled={page <= 1} onClick={() => set('page', String(page - 1))}>
              <ChevronLeft size={15} />
            </button>
            <span className="num">
              Page {page} of {pages}
            </span>
            <button className="btn btn-sm btn-icon" aria-label="Next page" disabled={page >= pages} onClick={() => set('page', String(page + 1))}>
              <ChevronRight size={15} />
            </button>
          </div>
        </div>
      </section>
    </>
  )
}
