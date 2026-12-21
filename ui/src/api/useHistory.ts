// One history read for a screen: the API's answer when a deployment with analytics is behind
// the page, the mock's stand-in otherwise.
import { useEffect, useRef, useState } from 'react'
import { useStore } from './store'

export interface HistoryRead<T> {
  data: T | null
  loading: boolean
  error: string | null
}

/** `load()` when live (again whenever `key` changes), `mock()` otherwise. `enabled` false reads
 * nothing: the screen is showing something else (history off, a range it cannot ask for). */
export function useHistory<T>(key: string, load: () => Promise<T>, mock: () => T, enabled = true): HistoryRead<T> {
  const liveMode = useStore((s) => s.source === 'live')
  const [read, setRead] = useState<{ key: string; data: T | null; error: string | null } | null>(null)
  // `load` is a new function each render; `key` names what it reads, so `key` is what re-reads.
  const latest = useRef(load)
  useEffect(() => {
    latest.current = load
  })
  useEffect(() => {
    if (!liveMode || !enabled) return
    let alive = true
    latest.current().then(
      (data) => alive && setRead({ key, data, error: null }),
      (err: unknown) => alive && setRead({ key, data: null, error: err instanceof Error ? err.message : 'The history did not answer.' }),
    )
    return () => {
      alive = false
    }
  }, [liveMode, enabled, key])
  if (!enabled) return { data: null, loading: false, error: null }
  if (!liveMode) return { data: mock(), loading: false, error: null }
  const answered = read?.key === key ? read : null
  return { data: answered?.data ?? null, loading: !answered, error: answered?.error ?? null }
}
