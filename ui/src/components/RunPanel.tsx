import { useEffect, useRef } from 'react'
import { X } from 'lucide-react'
import { useErrors } from '../api/store'
import type { Execution, Pipeline } from '../api/types'
import { MIN, endOf, kindOf, startOf, type Window } from '../lib/timeline'
import { JobFlow, StateBadge, useNow } from './bits'
import { Facts, runFacts } from './chartParts'
import { RunLink } from './RunLink'
import { Button, buttonVariants } from '@/components/ui/button'

/** One run beside the page, which stays in use: Escape or the button closes it. */
export function RunPanel({ e, pipeline, onClose, onZoom }: { e: Execution; pipeline: Pipeline | undefined; onClose: () => void; onZoom: (w: Window) => void }) {
  // Of its own: the page's clock may be half a minute behind.
  const now = useNow(5000)
  const [top] = useErrors(e)
  const latest = useRef(onClose)
  useEffect(() => {
    latest.current = onClose
  })
  useEffect(() => {
    const key = (ev: KeyboardEvent) => {
      if (ev.key === 'Escape' && !document.querySelector('[data-slot$=-content][data-open]:not([data-slot=tooltip-content])')) latest.current()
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
        <StateBadge state={kindOf(e)} />
        <Button type="button" variant="ghost" size="icon-sm" className="ml-auto" aria-label="Close" onClick={onClose}>
          <X aria-hidden="true" />
        </Button>
      </header>
      <div className="run-panel-body">
        <JobFlow e={e} large />
        <Facts
          of={[
            ...runFacts(e, now),
            pipeline !== undefined && ['Reads and writes', `${pipeline.source.type} → ${pipeline.destination.type}`],
            pipeline !== undefined && ['Folder', `${pipeline.folder}/`],
            Boolean(e.reason) && ['Reason', e.reason],
          ]}
        />
        {top ? (
          <div>
            <b className="fail">{top.error_type}</b>
            <p className="run-panel-error mono">{top.message}</p>
          </div>
        ) : (
          e.error_message && <p className="run-panel-error mono">{e.error_message}</p>
        )}
        <div className="run-panel-actions">
          <RunLink id={e.execution_id} className={buttonVariants()}>
            Open run
          </RunLink>
          {e.jobs.failed > 0 && (
            <RunLink id={e.execution_id} spot={{ view: 'errors' }} className={buttonVariants({ variant: 'outline' })}>
              See errors
            </RunLink>
          )}
          <Button type="button" variant="outline" onClick={() => onZoom([start - margin, end + margin])}>
            Zoom to this run
          </Button>
        </div>
      </div>
    </aside>
  )
}
