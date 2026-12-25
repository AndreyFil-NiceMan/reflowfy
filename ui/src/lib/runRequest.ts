// What the run panel sends, written as the request a reader can copy.
import { url } from '../api/client'
import { foundBody, runRequest, scheduleBody } from '../api/live'
import type { ExecutionMode, Pipeline } from '../api/types'
import { stringify } from './exactJson'
import { num } from './format'
import { noRoute } from './pipelines'
import type { RunForm } from './runForm'

interface Request {
  route: string
  query?: Record<string, string | number | null>
  body?: unknown
}

export function requestOf(p: Pipeline, form: RunForm, mode: ExecutionMode | null): Request {
  const { params, options, found } = form
  if (form.later) {
    const at = Date.parse(form.when)
    return { route: '/dlq/schedule', body: scheduleBody(p.name, params, Number.isNaN(at) ? new Date() : new Date(at), options) }
  }
  if (found) return { route: '/archaeologist/run', body: foundBody(p.name, found, params, mode, options) }
  if (p.run_path === null) throw new Error(noRoute(p.name))
  return { route: p.run_path, ...runRequest(p, params, mode, options) }
}

const INLINE_BODY = 2000
const BRIEF = 80
/** A body in short: its own shape, with what is long in it cut to its size. */
function brief(v: unknown, depth = 0): string {
  const text = stringify(v)
  if (text.length <= BRIEF || typeof v === 'number') return text
  if (Array.isArray(v)) return `[… ${num(v.length)} ${v.length === 1 ? 'item' : 'items'}]`
  if (typeof v !== 'object' || v === null) return `"… ${num(text.length)} characters"`
  const entries = Object.entries(v)
  if (depth > 1) return `{… ${num(entries.length)} ${entries.length === 1 ? 'key' : 'keys'}}`
  const pad = '  '.repeat(depth + 1)
  return `{\n${entries.map(([k, x]) => `${pad}${JSON.stringify(k)}: ${brief(x, depth + 1)}`).join(',\n')}\n${'  '.repeat(depth)}}`
}

/** The request as a shell line that can be pasted. A long body goes in a file of its own, `file`:
 * its whole text, and the same in short. */
export function curlOf(r: Request, token: boolean): { command: string; file: { text: string; brief: string } | null } {
  const quote = (s: string) => `'${s.replace(/'/g, `'\\''`)}'`
  const lines = [`curl -X POST "$REFLOWFY_URL"${quote(url(r.route, r.query))}`]
  if (token) lines.push('-H "Authorization: Bearer $REFLOWFY_API_TOKEN"')
  let file: { text: string; brief: string } | null = null
  if (r.body !== undefined) {
    const text = stringify(r.body, 2)
    lines.push('-H "Content-Type: application/json"')
    if (text.length > INLINE_BODY) file = { text, brief: brief(r.body) }
    lines.push(`-d ${file ? '@body.json' : quote(text)}`)
  }
  return { command: lines.join(' \\\n  '), file }
}
