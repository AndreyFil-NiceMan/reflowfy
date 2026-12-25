import { useLayoutEffect, useRef } from 'react'
import { useLocation, useNavigationType } from 'react-router-dom'

/** Where each address of the browser's history was scrolled to, by its key. */
const places = new Map<string, number>()
const scroller = () => document.scrollingElement ?? document.documentElement

/** A page opens at its top, and Back to where it was left. A panel or a filter changes the address
 * of the same page, which then stays where it is. (The router's own ScrollRestoration goes to the
 * top for those too, and cannot wait for a list that is still being read.) */
export function usePageScroll() {
  const { pathname, key } = useLocation()
  const back = useNavigationType() === 'POP'
  const page = pathname.split('/')[1]
  const shown = useRef<string | null>(null)
  const at = useRef(key)

  useLayoutEffect(() => {
    // The browser's own would move the page as a panel is closed with Back.
    history.scrollRestoration = 'manual'
    const note = () => places.set(at.current, scroller().scrollTop)
    window.addEventListener('scroll', note, { passive: true })
    return () => {
      window.removeEventListener('scroll', note)
      history.scrollRestoration = 'auto'
    }
  }, [])

  useLayoutEffect(() => {
    at.current = key
    if (shown.current === page) return void places.set(key, scroller().scrollTop)
    shown.current = page
    return goTo(back ? (places.get(key) ?? 0) : 0)
  }, [key, page, back])
}

/** Scroll there, again as the page grows: its lists are read after it opens. The reader scrolling
 * ends it. */
function goTo(top: number): (() => void) | undefined {
  scroller().scrollTop = top
  if (scroller().scrollTop >= top - 1) return
  const stop = () => {
    grown.disconnect()
    for (const by of ['wheel', 'pointerdown', 'keydown']) window.removeEventListener(by, stop)
  }
  const grown = new ResizeObserver(() => {
    scroller().scrollTop = top
    if (scroller().scrollTop >= top - 1) stop()
  })
  grown.observe(document.body)
  for (const by of ['wheel', 'pointerdown', 'keydown']) window.addEventListener(by, stop)
  return stop
}
