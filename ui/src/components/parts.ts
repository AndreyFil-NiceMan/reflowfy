// What of the console is fetched apart from the first page: each page, the panel of a run and the
// calendar of the time range.
import { part } from './Later'

export const pages = {
  Overview: part(() => import('../pages/Overview').then((m) => m.Overview)),
  Executions: part(() => import('../pages/Executions').then((m) => m.Executions)),
  Pipelines: part(() => import('../pages/Pipelines').then((m) => m.Pipelines)),
  Errors: part(() => import('../pages/Errors').then((m) => m.Errors)),
  Schedules: part(() => import('../pages/Schedules').then((m) => m.Schedules)),
  Dlq: part(() => import('../pages/Dlq').then((m) => m.Dlq)),
  System: part(() => import('../pages/System').then((m) => m.System)),
  Settings: part(() => import('../pages/Settings').then((m) => m.Settings)),
  SignIn: part(() => import('../pages/SignIn').then((m) => m.SignIn)),
}
export const runPanel = part(() => import('./ExecutionPanel').then((m) => m.ExecutionPanel))
export const calendar = part(() => import('@/components/ui/calendar').then((m) => m.Calendar))

// Not in Safari before 26: a moment later, there.
const whenIdle = (then: () => void) => void (window.requestIdleCallback ? window.requestIdleCallback(then) : window.setTimeout(then, 200))

/** The first page has its lists by then, and is still reading and drawing the runs of its range. */
const DRAWN_MS = 1000

/** Fetch what the first page did not need, one part after another whenever the browser has nothing
 * to do, so that going to another page waits for nothing. What cannot be had now is asked for again
 * when it is shown. Returns what stops it. */
export function fetchTheRest(): () => void {
  let rest = [runPanel, calendar, ...Object.values(pages)].filter((p) => !p.code())
  const next = () => {
    const one = rest.shift()
    if (one) whenIdle(() => one.load().then(next, () => undefined))
  }
  const start = window.setTimeout(next, DRAWN_MS)
  return () => {
    window.clearTimeout(start)
    rest = []
  }
}
