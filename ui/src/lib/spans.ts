// A trace as the waterfall draws it: the spans of `GET /analytics/jobs/{id}/trace` in tree order.
import type { SpanEvent, TraceSpan } from '../api/schema'

export interface SpanRow {
  span: TraceSpan
  depth: number
  status: 'ok' | 'error' | 'skipped'
  attrs: string
  events: string[]
}

/** The page already says these of the job, and `mode=skipped` is how the row looks. */
const SAID = new Set(['kind', 'job_id', 'execution_id', 'pipeline', 'exception.type'])

const pairs = (attributes: Record<string, string>) =>
  Object.entries(attributes)
    .filter(([k]) => !SAID.has(k))
    .map(([k, v]) => `${k}=${v}`)

function eventText(e: SpanEvent): string {
  const { error_type, attempt, max_attempts, record_index } = e.attributes
  if (e.name === 'retry') return `attempt ${attempt} of ${max_attempts} failed: ${error_type}`
  if (e.name === 'record_failed') return `record ${Number(record_index) + 1} failed: ${error_type}`
  return [e.name, ...pairs(e.attributes)].join(' ')
}

/** Parents before their children, siblings in the order they began. A span whose parent is not
 * in the answer (the job's own, or one dropped from a long trace) starts at the left. */
export function spanRows(spans: TraceSpan[]): SpanRow[] {
  const known = new Set(spans.map((s) => s.span_id))
  const children = new Map<string | null, TraceSpan[]>()
  for (const s of spans) {
    const parent = s.parent_span_id && known.has(s.parent_span_id) ? s.parent_span_id : null
    children.set(parent, [...(children.get(parent) ?? []), s])
  }
  const rows: SpanRow[] = []
  const add = (parent: string | null, depth: number) => {
    for (const span of children.get(parent) ?? []) {
      const error = span.attributes['exception.type']
      rows.push({
        span,
        depth,
        status: span.failed ? 'error' : span.attributes.mode === 'skipped' ? 'skipped' : 'ok',
        attrs: [...(error ? [error] : []), ...pairs(span.attributes)].join(' · '),
        events: span.events.map(eventText),
      })
      add(span.span_id, depth + 1)
    }
  }
  add(null, 0)
  return rows
}
