// The one way the console talks to Reflowfy: same-origin requests to the API (which forwards
// the manager routes it allows), with the token from this tab's sessionStorage.
import type { Answers, ApiConfig } from './schema'
import { parse, stringify } from '../lib/exactJson'

export type { ApiConfig }

export const TOKEN_KEY = 'reflowfy.token'

/** Whether the API wants a token: it refused what this tab sent, or the reader signed out. */
let wanted = false
/** Then nothing is asked until this tab holds one. */
export const isSignedOut = () => wanted && !sessionStorage.getItem(TOKEN_KEY)

const dropped: (() => void)[] = []
/** What else this tab forgets with the token. */
export const onDropToken = (forget: () => void) => void dropped.push(forget)

export function dropToken() {
  sessionStorage.removeItem(TOKEN_KEY)
  wanted = true
  dropped.forEach((forget) => forget())
}

let askSignIn: () => void = () => undefined
/** How the console goes to its sign-in page when the token is refused. Its router does it: an address
 * changed past it is one it cannot stop a Back to, over a form that holds something. */
export function onRefused(go: () => void) {
  askSignIn = go
}

/** How far the server's clock is ahead of this computer's, in ms, as its answers say. */
let ahead = 0

/** The time on the server. A range is asked for in its time: from a computer a few minutes behind,
 * "30 days back" is more than the 30 days it answers for. */
export const serverNow = (now = Date.now()) => now + ahead

/** An answer was made somewhere between `sent` and now, in the second its `Date` header names. */
function readClock(res: Response, sent: number) {
  const date = Date.parse(res.headers.get('date') ?? '')
  if (Number.isNaN(date)) return
  ahead = Math.min(Math.max(ahead, date - Date.now()), date + 1000 - sent)
}

export class ApiError extends Error {
  readonly status: number
  constructor(status: number, message: string) {
    super(message)
    this.status = status
  }
}

export type Query = Record<string, string | number | readonly string[] | null | undefined>

export interface Call {
  method?: 'GET' | 'POST' | 'PATCH' | 'DELETE'
  query?: Query
  body?: unknown
  /** A POST that only reads: with no answer, nothing can have been done. */
  reads?: boolean
  /** Sign-in checks a token before it is stored. */
  token?: string
}

/** Fill `{name}` in a route template, each value percent-encoded. */
export function path(template: string, values: Record<string, string>): string {
  return template.replace(/\{(\w+)\}/g, (_, k: string) => encodeURIComponent(values[k] ?? ''))
}

/** `route?query`, without the values that are not set; a list is one parameter for each value. */
export function url(route: string, query?: Query): string {
  const qs = new URLSearchParams()
  for (const [k, v] of Object.entries(query ?? {})) for (const one of Array.isArray(v) ? v : [v]) if (one !== null && one !== undefined) qs.append(k, String(one))
  const s = qs.toString()
  return s ? `${route}?${s}` : route
}

/** FastAPI answers `{"detail": "..."}` (or a list of validation errors), the run routes
 * `{"detail": {"error": "..."}}`, the proxy `{"error": "..."}`. */
function messageOf(status: number, body: unknown): string {
  if (body && typeof body === 'object') {
    const b = body as { detail?: unknown; error?: unknown }
    if (typeof b.detail === 'string') return b.detail
    if (Array.isArray(b.detail) && b.detail.length) {
      const first = b.detail[0] as { loc?: unknown[]; msg?: string }
      const where = Array.isArray(first.loc) ? first.loc.filter((x) => x !== 'body' && x !== 'query').join('.') : ''
      return where ? `${where}: ${first.msg ?? 'invalid'}` : (first.msg ?? 'Invalid request')
    }
    if (b.detail && typeof b.detail === 'object' && 'error' in b.detail && typeof b.detail.error === 'string') return b.detail.error
    if (typeof b.error === 'string') return b.error
  }
  return status === 502 ? 'The manager is unavailable' : `HTTP ${status}`
}

/** The `{name}`s of a route template. */
type Params<R extends string> = R extends `${string}{${infer K}}${infer Rest}` ? K | Params<Rest> : never

/** A route of the API by its OpenAPI name (`'GET /executions/{execution_id}/stats'`): what it
 * answers is the generated `Answers` type, so a field the API does not declare fails the build. */
export function call<R extends keyof Answers>(
  route: R,
  values: Record<Params<R>, string>,
  rest: Omit<Call, 'method'> = {},
): Promise<Answers[R]> {
  const [method, template] = route.split(' ') as [NonNullable<Call['method']>, string]
  return api<Answers[R]>(path(template, values), { ...rest, method })
}

/** The request may have arrived before the connection was lost: a run started again on the word
 * that nothing had happened sent its data twice. */
export const UNKNOWN_OUTCOME = 'The API did not answer, so it is not known whether this was done. Look before you try again.'

export async function api<T>(route: string, call: Call = {}): Promise<T> {
  const token = call.token ?? sessionStorage.getItem(TOKEN_KEY)
  const headers: Record<string, string> = { Accept: 'application/json' }
  if (token) headers.Authorization = `Bearer ${token}`
  if (call.body !== undefined) headers['Content-Type'] = 'application/json'
  let res: Response
  let text: string
  const sent = Date.now()
  try {
    res = await fetch(url(route, call.query), {
      method: call.method ?? 'GET',
      headers,
      body: call.body === undefined ? undefined : stringify(call.body),
      credentials: 'omit',
    })
    readClock(res, sent)
    text = await res.text()
  } catch {
    throw new ApiError(0, call.reads || (call.method ?? 'GET') === 'GET' ? 'The API did not answer.' : UNKNOWN_OUTCOME)
  }
  let body: unknown = null
  try {
    body = text ? parse(text) : null
  } catch {
    body = null
  }
  // Only what was sent is refused: a token stored since (a sign-in) is another one.
  if (res.status === 401 && call.token === undefined && token === sessionStorage.getItem(TOKEN_KEY)) {
    // The token was revoked or rotated.
    dropToken()
    askSignIn()
  }
  // An API that answers without a token wants none.
  if (res.ok && !token) wanted = false
  if (!res.ok) throw new ApiError(res.status, messageOf(res.status, body))
  return body as T
}

/** `GET /config` answers only on the API; anything else (the static mock, a dev server with no
 * backend) is not a deployment. */
export function isConfig(x: unknown): x is ApiConfig {
  return Boolean(x && typeof x === 'object' && typeof (x as ApiConfig).version === 'string' && typeof (x as ApiConfig).auth === 'boolean')
}
