// What the run panel sends, written as the request a reader can copy.
import { url } from '../api/client'
import { foundBody, runRequest, scheduleBody } from '../api/live'
import type { ExecutionMode, Pipeline } from '../api/types'
import { stringify } from './exactJson'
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
  return { route: p.run_path, ...runRequest(p, params, mode, options) }
}

const INLINE_BODY = 2000
/** The request as a shell line that can be pasted. A long body goes in a file of its own, whose length is `file`. */
export function curlOf(r: Request, token: boolean): { command: string; file: number | null } {
  const quote = (s: string) => `'${s.replace(/'/g, `'\\''`)}'`
  const lines = [`curl -X POST "$REFLOWFY_URL"${quote(url(r.route, r.query))}`]
  if (token) lines.push('-H "Authorization: Bearer $REFLOWFY_API_TOKEN"')
  let file: number | null = null
  if (r.body !== undefined) {
    const text = stringify(r.body, 2)
    lines.push('-H "Content-Type: application/json"')
    if (text.length > INLINE_BODY) file = text.length
    lines.push(`-d ${file ? '@body.json' : quote(text)}`)
  }
  return { command: lines.join(' \\\n  '), file }
}
