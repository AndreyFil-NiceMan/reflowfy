import { useCallback, useLayoutEffect, useRef } from 'react'
import { useSearchParams } from 'react-router-dom'

/** The filters and open panel a page keeps in its address, and how to change them. `change` gets
 * the params as the last change left them: the router's own setter hands out those of the last
 * render, so of two filters picked before a render the second undid the first. A text box that shows
 * its value from the address asks for `now`: the router renders a change when it has time, and until
 * then React puts the box back to what it was, without the letter just typed. */
export function useAddressParams(): [URLSearchParams, (change: (params: URLSearchParams) => void, now?: boolean) => void] {
  const [params, setParams] = useSearchParams()
  const latest = useRef(params)
  useLayoutEffect(() => {
    latest.current = params
  }, [params])
  const change = useCallback(
    (edit: (params: URLSearchParams) => void, now = false) => {
      const next = new URLSearchParams(latest.current)
      edit(next)
      latest.current = next
      setParams(next, { replace: true, flushSync: now })
    },
    [setParams],
  )
  return [params, change]
}
