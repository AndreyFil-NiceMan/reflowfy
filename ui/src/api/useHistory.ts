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
 * A hidden tab waits with it until it is shown.
 * It does as well when `signal` changes, which reads once more. */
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
  const latest = useRef({ load, again, signal })
  const moved = useRef(() => {})
  useEffect(() => {
    latest.current = { load, again, signal }
  })
  useEffect(() => {
    if (!liveMode || !enabled) return
    let alive = true
    let timer: number | undefined
    let busy = false
    let due = false
    let seen = ''
    const answered = (data: T | null, error: string | null) => {
      if (!alive) return
      busy = false
      setRead((last) => ({ key, data: error !== null && last?.key === key ? last.data : data, error }))
      const wait = seen === latest.current.signal ? latest.current.again(data) : 0
      if (wait !== null) timer = window.setTimeout(next, wait)
    }
    const ask = () => {
      window.clearTimeout(timer)
      busy = true
      due = false
      seen = latest.current.signal
      void latest.current.load().then(
        (data) => answered(data, null),
        (err: unknown) => answered(null, err instanceof Error ? err.message : 'The history did not answer.'),
      )
    }
    const next = () => {
      if (document.hidden) due = true
      else ask()
    }
    const shown = () => {
      if (due) next()
    }
    document.addEventListener('visibilitychange', shown)
    ask()
    // A read under way is waited for: dropped at each move, none would end on a busy run.
    moved.current = () => {
      if (!busy && seen !== latest.current.signal) next()
    }
    return () => {
      alive = false
      window.clearTimeout(timer)
      document.removeEventListener('visibilitychange', shown)
      moved.current = () => {}
    }
  }, [liveMode, enabled, key])
  useEffect(() => moved.current(), [signal])
  if (!enabled) return { data: null, loading: false, error: null }
  if (!liveMode) return { data: mock(), loading: false, error: null }
  const answered = read?.key === key ? read : null
  return { data: answered?.data ?? null, loading: !answered, error: answered?.error ?? null }
}
