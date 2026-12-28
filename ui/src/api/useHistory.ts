// One history read for a screen: the API's answer when a deployment with analytics is behind
// the page, the mock's stand-in otherwise.
import { useEffect, useRef, useState } from 'react'
import { useStore } from './store'

const never = () => null

export interface HistoryRead<T> {
  data: T | null
  loading: boolean
  error: string | null
}

/** `load()` when live (again whenever `key` changes), `mock()` otherwise. `enabled` false reads
 * nothing: the screen is showing something else (history off, a range it cannot ask for).
 * `again` says how many ms after an answer (null: a read that failed) to read once more; what
 * is on the screen stays until the next answer, and beside the error of a read that failed.
 * It does as well while `signal` moves, which reads once more at once. */
export function useHistory<T>(
  key: string,
  load: () => Promise<T>,
  mock: () => T,
  enabled = true,
  again: (data: T | null) => number | null = never,
  signal = '',
): HistoryRead<T> {
  const liveMode = useStore((s) => s.source === 'live')
  const [read, setRead] = useState<{ key: string; data: T | null; error: string | null } | null>(null)
  // `load` is a new function each render; `key` names what it reads, so `key` is what re-reads.
  const latest = useRef({ load, again })
  useEffect(() => {
    latest.current = { load, again }
  })
  useEffect(() => {
    if (!liveMode || !enabled) return
    let alive = true
    let timer: number | undefined
    const answered = (data: T | null, error: string | null) => {
      if (!alive) return
      setRead((last) => ({ key, data: error !== null && last?.key === key ? last.data : data, error }))
      const wait = latest.current.again(data)
      if (wait !== null) timer = window.setTimeout(ask, wait)
    }
    const ask = () =>
      void latest.current.load().then(
        (data) => answered(data, null),
        (err: unknown) => answered(null, err instanceof Error ? err.message : 'The history did not answer.'),
      )
    ask()
    return () => {
      alive = false
      window.clearTimeout(timer)
    }
  }, [liveMode, enabled, key, signal])
  if (!enabled) return { data: null, loading: false, error: null }
  if (!liveMode) return { data: mock(), loading: false, error: null }
  const answered = read?.key === key ? read : null
  return { data: answered?.data ?? null, loading: !answered, error: answered?.error ?? null }
}
