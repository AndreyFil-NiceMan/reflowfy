// GET /events: the executions as they change, pushed by the manager through the API.
// `fetch` and not EventSource, which cannot send the bearer token.
import { parse as parseJson } from '../lib/exactJson'
import { ApiError, TOKEN_KEY } from './client'
import type * as A from './schema'

/** What the stream sends: rows of `GET /executions` that changed (first, every one followed) with
 * the id a next stream can go on from, and the stats of the execution asked for. `resumed` comes
 * first on a stream that goes on: its rows are only those that changed since. */
export type LiveEvent = { name: 'executions'; data: A.ExecutionSummary[]; id?: string } | { name: 'resumed' } | { name: 'execution'; data: A.ExecutionStats }

/** The manager sends at least a comment every 10 s; quiet for this long, the connection is
 * dead (a laptop that slept, a proxy that went) even if nothing said so. */
export const SILENCE_MS = 30_000

/** Read the stream until it ends; rejects when it cannot be opened, breaks off or goes quiet.
 * `after` is the id of the last rows the stream before it told. */
export async function followEvents(execution: string | null, after: string | null, on: (event: LiveEvent) => void, signal: AbortSignal): Promise<void> {
  const silence = new AbortController()
  let timer = 0
  const heard = () => {
    window.clearTimeout(timer)
    timer = window.setTimeout(() => silence.abort(), SILENCE_MS)
  }
  const leave = () => silence.abort()
  signal.addEventListener('abort', leave)
  const token = sessionStorage.getItem(TOKEN_KEY)
  const query = new URLSearchParams({ ...(execution && { execution }), ...(after && { after }) }).toString()
  heard()
  try {
    const res = await fetch(query ? `/events?${query}` : '/events', {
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
  if (data === undefined || (name !== 'executions' && name !== 'execution' && name !== 'resumed')) return null
  return { name, data: parseJson(data), id: line('id') } as LiveEvent
}
