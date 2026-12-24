// GET /events: the executions as they change, pushed by the manager through the API.
// `fetch` and not EventSource, which cannot send the bearer token.
import { parse as parseJson } from '../lib/exactJson'
import { ApiError, TOKEN_KEY } from './client'
import type * as A from './schema'

/** What the stream sends: rows of `GET /executions` that changed (first, every one followed),
 * and the stats of the execution asked for. */
export type LiveEvent = { name: 'executions'; data: A.ExecutionSummary[] } | { name: 'execution'; data: A.ExecutionStats }

/** The manager sends at least a comment every 10 s; quiet for this long, the connection is
 * dead (a laptop that slept, a proxy that went) even if nothing said so. */
export const SILENCE_MS = 30_000

/** Read the stream until it ends; rejects when it cannot be opened, breaks off or goes quiet. */
export async function followEvents(execution: string | null, on: (event: LiveEvent) => void, signal: AbortSignal): Promise<void> {
  const silence = new AbortController()
  let timer = 0
  const heard = () => {
    window.clearTimeout(timer)
    timer = window.setTimeout(() => silence.abort(), SILENCE_MS)
  }
  const leave = () => silence.abort()
  signal.addEventListener('abort', leave)
  const token = sessionStorage.getItem(TOKEN_KEY)
  heard()
  try {
    const res = await fetch(execution ? `/events?${new URLSearchParams({ execution }).toString()}` : '/events', {
      headers: { Accept: 'text/event-stream', ...(token ? { Authorization: `Bearer ${token}` } : {}) },
      credentials: 'omit',
      signal: silence.signal,
    })
    if (!res.ok || !res.body) throw new ApiError(res.status, 'Live updates are unavailable')
    const reader = res.body.getReader()
    const text = new TextDecoder()
    let waiting = ''
    for (;;) {
      const { done, value } = await reader.read()
      if (done) return
      heard()
      const parts = (waiting + text.decode(value, { stream: true })).split('\n\n')
      waiting = parts.pop() ?? ''
      for (const part of parts) {
        const event = parse(part)
        if (event) on(event)
      }
    }
  } finally {
    window.clearTimeout(timer)
    signal.removeEventListener('abort', leave)
  }
}

/** One event as sent (`event:` then `data:`); null for a comment, or an event of a newer manager. */
function parse(part: string): LiveEvent | null {
  const line = (field: string) => part.split('\n').find((l) => l.startsWith(`${field}: `))?.slice(field.length + 2)
  const name = line('event')
  const data = line('data')
  if (data === undefined || (name !== 'executions' && name !== 'execution')) return null
  return { name, data: parseJson(data) } as LiveEvent
}
