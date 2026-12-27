import { createContext, useCallback, useContext, useLayoutEffect, useRef } from 'react'
import { useLocation, useSearchParams, type createHashRouter } from 'react-router-dom'

/** The console's router (App.tsx). Its state is as it is now, `useNavigation`'s as last rendered. */
export const Router = createContext<ReturnType<typeof createHashRouter> | null>(null)

/** Asks whether the reader is on the way to another page than the one the caller is drawn on. That
 * one is on the screen until the other's code is there, and a moment longer: the router is at the new
 * address before React has drawn its page. */
export function useLeaving(): () => boolean {
  const router = useContext(Router)
  const { pathname } = useLocation()
  return useCallback(() => {
    if (router === null) return false
    const { navigation, location } = router.state
    return (navigation.location ?? location).pathname !== pathname
  }, [router, pathname])
}

/** The filters and open panel a page keeps in its address, and how to change them. `change` gets
 * the params as the last change left them: the router's own setter hands out those of the last
 * render, so of two filters picked before a render the second undid the first. A text box that shows
 * its value from the address asks for `now`: the router renders a change when it has time, and until
 * then React puts the box back to what it was, without the letter just typed.
 *
 * A page being left changes nothing: a new address, even its own, would call off the way to the next
 * one. So the last page the reader chose is where they get, whatever this one still writes, by a
 * timer or by their hand. `change` says whether it wrote. */
export function useAddressParams(): [URLSearchParams, (change: (params: URLSearchParams) => void, now?: boolean) => boolean] {
  const [params, setParams] = useSearchParams()
  const leaving = useLeaving()
  const latest = useRef(params)
  useLayoutEffect(() => {
    latest.current = params
  }, [params])
  const change = useCallback(
    (edit: (params: URLSearchParams) => void, now = false) => {
      if (leaving()) return false
      const next = new URLSearchParams(latest.current)
      edit(next)
      latest.current = next
      setParams(next, { replace: true, flushSync: now })
      return true
    },
    [setParams, leaving],
  )
  return [params, change]
}
