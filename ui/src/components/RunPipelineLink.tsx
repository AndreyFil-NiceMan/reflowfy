import { Play } from 'lucide-react'
import type { ComponentProps } from 'react'
import { Link } from 'react-router-dom'
import type { Pipeline } from '../api/types'
import { noRoute } from '../lib/pipelines'

/** The Create run button of a pipeline: a link to its form, or why there is none. */
export function RunPipelineLink({ p, ...props }: { p: Pipeline } & Omit<ComponentProps<typeof Link>, 'to'>) {
  if (p.run_path === null)
    return (
      <span className="dim" title={noRoute(p.name)}>
        No run route
      </span>
    )
  return (
    <Link to={`/pipelines/${p.name}/run`} {...props}>
      <Play /> Create run
    </Link>
  )
}
