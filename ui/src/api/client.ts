// The one way the console talks to Reflowfy: same-origin requests to the API (which forwards
// the manager routes it allows), with the token from this tab's sessionStorage.
import type { Answers, ApiConfig } from './schema'
import { parse, stringify } from '../lib/exactJson'

export type { ApiConfig }

export const TOKEN_KEY = 'reflowfy.token'

export class ApiError extends Error {
  readonly status: number
  constructor(status: number, message: string) {
    super(message)
    this.status = status
  }
}

type Query = Record<string, string | number | null | undefined>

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

/** `route?query`, without the values that are not set. */
export function url(route: string, query?: Query): string {
  const qs = new URLSearchParams()
  for (const [k, v] of Object.entries(query ?? {})) if (v !== null && v !== undefined) qs.set(k, String(v))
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
  try {
    res = await fetch(url(route, call.query), {
      method: call.method ?? 'GET',
      headers,
      body: call.body === undefined ? undefined : stringify(call.body),
      credentials: 'omit',
    })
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
  if (res.status === 401 && call.token === undefined) {
    // The token was revoked or rotated: back to sign-in, once.
    sessionStorage.removeItem(TOKEN_KEY)
    if (!location.hash.startsWith('#/sign-in')) location.hash = `#/sign-in?to=${encodeURIComponent(location.hash.slice(1) || '/')}`
  }
  if (!res.ok) throw new ApiError(res.status, messageOf(res.status, body))
  return body as T
}

/** `GET /config` answers only on the API; anything else (the static mock, a dev server with no
 * backend) is not a deployment. */
export function isConfig(x: unknown): x is ApiConfig {
  return Boolean(x && typeof x === 'object' && typeof (x as ApiConfig).version === 'string' && typeof (x as ApiConfig).auth === 'boolean')
}
