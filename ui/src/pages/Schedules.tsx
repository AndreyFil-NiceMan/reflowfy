import { useState } from 'react'
import { Link } from 'react-router-dom'
import { Pause, Play } from 'lucide-react'
import { failure, pauseSchedules, resumeSchedules, useStore } from '../api/store'
import { Crumbs } from '../components/Crumbs'
import { Flap, stateLabel, useNow } from '../components/bits'
import { Dialog, useToast } from '../components/overlays'
import { ago, clock, countdown, cronText, dayWord } from '../lib/format'

export function Schedules() {
  const schedules = useStore((s) => s.schedules)
  const now = useNow(1000)
  const toast = useToast()
  const [target, setTarget] = useState<{ pipeline: string; schedule: string | null } | null>(null)
  const [reason, setReason] = useState('')
  const ask = (pipeline: string, schedule: string | null) => {
    setReason('')
    setTarget({ pipeline, schedule })
  }
  const [filter, setFilter] = useState<'all' | 'active' | 'paused'>('all')

  const rows = [...schedules]
    .filter((s) => (filter === 'all' ? true : filter === 'paused' ? s.paused : !s.paused))
    .sort((a, b) => Date.parse(a.next_run_at) - Date.parse(b.next_run_at))
  const paused = schedules.filter((s) => s.paused).length
  const pipelines = [...new Set(schedules.map((s) => s.pipeline_name))]

  return (
    <>
      <Crumbs title="Schedules" items={[{ label: 'Schedules' }]} />
      <div className="page-head">
        <div>
          <h1>Schedules</h1>
          <p>
            Cron schedules declared on pipeline classes. Pausing one keeps it paused across restarts; a manual run of the pipeline still
            works.
          </p>
        </div>
        <div className="actions">
          <div className="segmented" role="group" aria-label="Show">
            <button aria-pressed={filter === 'all'} onClick={() => setFilter('all')}>
              All <span className="count">{schedules.length}</span>
            </button>
            <button aria-pressed={filter === 'active'} onClick={() => setFilter('active')}>
              Active <span className="count">{schedules.length - paused}</span>
            </button>
            <button aria-pressed={filter === 'paused'} onClick={() => setFilter('paused')}>
              Paused <span className="count">{paused}</span>
            </button>
          </div>
        </div>
      </div>

      <section className="board" aria-labelledby="h-next" data-guide="schedules">
        <div className="board-head">
          <h2 className="board-title" id="h-next">
            Next scheduled runs
          </h2>
          <span className="board-title-sub">times local, cron in UTC · {new Date(now).toLocaleTimeString('en-GB')}</span>
        </div>
        {rows.length === 0 ? (
          <p className="board-empty">{filter === 'paused' ? 'No schedule is paused.' : 'No schedules declared.'}</p>
        ) : (
          <div className="board-scroll">
            <table>
              <thead>
                <tr>
                  <th scope="col">Time</th>
                  <th scope="col">Pipeline</th>
                  <th scope="col">Runs</th>
                  <th scope="col">Last run</th>
                  <th scope="col">Departs in</th>
                  <th scope="col">
                    <span className="visually-hidden">Actions</span>
                  </th>
                </tr>
              </thead>
              <tbody>
                {rows.map((s) => (
                  <tr key={`${s.pipeline_name}/${s.schedule_name}`} className={s.paused ? 'paused-row' : undefined}>
                    <td>
                      <span className="time num" style={s.paused ? { color: 'var(--board-dim)', textDecoration: 'line-through' } : undefined}>
                        {clock(s.next_run_at)}
                      </span>
                      {dayWord(s.next_run_at) && <span className="via">{dayWord(s.next_run_at)}</span>}
                    </td>
                    <td>
                      <Link className="dest" to={`/pipelines/${s.pipeline_name}`}>
                        {s.pipeline_name}
                      </Link>
                      <span className="via">
                        {s.schedule_name} · {s.description}
                      </span>
                    </td>
                    <td>
                      <span style={{ fontWeight: 600 }}>{cronText(s.cron)}</span>
                      <span className="via mono">{s.cron}</span>
                    </td>
                    <td>
                      {s.last_execution_id ? (
                        <Link className="board-link" to={`/executions/${s.last_execution_id}`}>
                          <span className={`remark ${s.last_state === 'failed' ? 'remark-fail' : s.last_state === 'completed' ? 'remark-ok' : 'remark-run'}`}>
                            {s.last_state ? stateLabel(s.last_state) : ''}
                          </span>
                          <span>{ago(s.last_run_at)}</span>
                        </Link>
                      ) : (
                        <span className="remark-idle">Not yet</span>
                      )}
                    </td>
                    <td>
                      {s.paused ? (
                        <div>
                          <span className="remark remark-warn">
                            <Pause size={13} aria-hidden="true" /> Paused {ago(s.paused_at)}
                          </span>
                          {s.paused_reason && <span className="via" style={{ maxWidth: 280, whiteSpace: 'normal' }}>{s.paused_reason}</span>}
                        </div>
                      ) : (
                        <div>
                          <span className="countdown num">
                            <Flap value={countdown(s.next_run_at, now)} />
                          </span>
                          {(s.upcoming_runs?.length ?? 0) > 1 && (
                            <span className="via num">then {s.upcoming_runs!.slice(1).map((at) => `${dayWord(at)} ${clock(at)}`.trim()).join(', ')}</span>
                          )}
                        </div>
                      )}
                    </td>
                    <td style={{ textAlign: 'right' }}>
                      {s.paused ? (
                        <button
                          className="btn btn-sm btn-primary"
                          style={{ background: 'var(--amber)', borderColor: 'var(--amber)', color: 'var(--amber-ink)' }}
                          onClick={() => {
                            resumeSchedules(s.pipeline_name, s.schedule_name).then(
                              () => toast('ok', `${s.pipeline_name} / ${s.schedule_name} resumed. It runs at its next cron time, not at once.`),
                              (err: unknown) => toast('fail', failure(err)),
                            )
                          }}
                        >
                          <Play size={12} /> Resume
                        </button>
                      ) : (
                        <button className="btn btn-sm" style={{ background: 'transparent', color: 'var(--board-ink)', borderColor: 'var(--board-line)' }} onClick={() => ask(s.pipeline_name, s.schedule_name)}>
                          <Pause size={12} /> Pause
                        </button>
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
        <div className="board-foot">
          <span>A paused schedule shows its next cron time struck through.</span>
          <span>Resume picks the next cron time from now, so a missed run does not fire at once.</span>
        </div>
      </section>

      <section className="panel" aria-labelledby="h-by-pipeline">
        <div className="panel-head">
          <h2 id="h-by-pipeline">Pause every schedule of a pipeline</h2>
          <span className="meta">POST /schedules/&#123;pipeline&#125;/pause</span>
        </div>
        <table className="table">
          <thead>
            <tr>
              <th scope="col">Pipeline</th>
              <th scope="col">Schedules</th>
              <th scope="col" className="r">
                <span className="visually-hidden">Actions</span>
              </th>
            </tr>
          </thead>
          <tbody>
            {pipelines.map((name) => {
              const own = schedules.filter((s) => s.pipeline_name === name)
              const p = own.filter((s) => s.paused).length
              return (
                <tr key={name}>
                  <td>
                    <Link className="primary-cell" to={`/pipelines/${name}`}>
                      {name}
                    </Link>
                  </td>
                  <td>
                    {own.length} · {p === 0 ? 'all active' : p === own.length ? 'all paused' : `${p} paused`}
                  </td>
                  <td className="r" style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
                    <button className="btn btn-sm" disabled={p === own.length} onClick={() => ask(name, null)}>
                      <Pause size={12} /> Pause all
                    </button>
                    <button
                      className="btn btn-sm"
                      disabled={p === 0}
                      onClick={() => {
                        resumeSchedules(name, null).then(
                          (n) => toast('ok', `${n} ${n === 1 ? 'schedule' : 'schedules'} of ${name} resumed.`),
                          (err: unknown) => toast('fail', failure(err)),
                        )
                      }}
                    >
                      <Play size={12} /> Resume all
                    </button>
                  </td>
                </tr>
              )
            })}
          </tbody>
        </table>
      </section>

      <Dialog
        open={target !== null}
        onClose={() => setTarget(null)}
        title={target?.schedule ? `Pause ${target.pipeline} / ${target.schedule}?` : `Pause every schedule of ${target?.pipeline}?`}
        footer={
          <>
            <button className="btn" onClick={() => setTarget(null)}>
              Back
            </button>
            <button
              className="btn btn-primary"
              onClick={() => {
                if (!target) return
                pauseSchedules(target.pipeline, target.schedule, reason).then(
                  (n) => toast('ok', `${n} ${n === 1 ? 'schedule' : 'schedules'} paused. Manual runs still work.`),
                  (err: unknown) => toast('fail', failure(err)),
                )
                setTarget(null)
              }}
            >
              <Pause size={14} /> Pause
            </button>
          </>
        }
      >
        <p>The scheduler skips it until someone resumes it. Runs already started are not affected.</p>
        <div className="field">
          <label htmlFor="sched-reason">
            Reason <span className="req">optional, shown to everyone</span>
          </label>
          <input id="sched-reason" className="input" value={reason} onChange={(e) => setReason(e.target.value)} placeholder="e.g. CRM maintenance until 14:00, INC-2291" />
        </div>
      </Dialog>
    </>
  )
}
