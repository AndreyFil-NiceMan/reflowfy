import { useEffect, useRef } from 'react'
import { Link } from 'react-router-dom'
import { X } from 'lucide-react'
import { useErrors } from '../api/store'
import type { Execution, Pipeline } from '../api/types'
import { MIN, endOf, startOf, type Window } from '../lib/timeline'
import { JobFlow, StateBadge } from './bits'
import { Facts, runFacts } from './RunTimeline'

/** One run beside the page, which stays in use: Escape or the button closes it. */
export function RunPanel({ e, pipeline, now, onClose, onZoom }: { e: Execution; pipeline: Pipeline | undefined; now: number; onClose: () => void; onZoom: (w: Window) => void }) {
  const [top] = useErrors(e)
  const latest = useRef(onClose)
  useEffect(() => {
    latest.current = onClose
  })
  useEffect(() => {
    const key = (ev: KeyboardEvent) => {
      if (ev.key === 'Escape' && !document.querySelector('dialog[open], .range-menu')) latest.current()
    }
    document.addEventListener('keydown', key)
    return () => document.removeEventListener('keydown', key)
  }, [])
  const start = startOf(e)
  const end = endOf(e, now)
  const margin = Math.max((end - start) * 0.15, MIN / 2)
  return (
    <aside className="run-panel" aria-label={`Run of ${e.pipeline_name}`}>
      <header>
        <h2>{e.pipeline_name}</h2>
        <StateBadge state={e.state} />
        <button type="button" className="btn btn-ghost btn-icon" aria-label="Close" onClick={onClose}>
          <X size={16} aria-hidden="true" />
        </button>
      </header>
      <div className="run-panel-body">
        <JobFlow e={e} large />
        <Facts
          of={[
            ...runFacts(e, now),
            pipeline !== undefined && ['Reads and writes', `${pipeline.source.type} → ${pipeline.destination.type}`],
            Boolean(pipeline?.folder) && ['Folder', `${pipeline!.folder}/`],
            Boolean(e.reason) && ['Reason', e.reason],
          ]}
        />
        {top && (
          <div>
            <b className="fail">{top.error_type}</b>
            <p className="run-panel-error mono">{top.message}</p>
          </div>
        )}
        <div className="run-panel-actions">
          <Link className="btn btn-primary" to={`/executions/${e.execution_id}`}>
            Open run
          </Link>
          {e.jobs.failed > 0 && (
            <Link className="btn" to={`/executions/${e.execution_id}?tab=errors`}>
              See errors
            </Link>
          )}
          <button type="button" className="btn" onClick={() => onZoom([start - margin, end + margin])}>
            Zoom to this run
          </button>
        </div>
      </div>
    </aside>
  )
}
