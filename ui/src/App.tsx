// The console's routes and its root: main.tsx mounts it, the tests render it on a memory router.
import { useEffect, useMemo, type ReactNode } from 'react'
import { createHashRouter, Link, Navigate, Outlet, RouterProvider, useLocation, useParams, type RouteObject } from 'react-router-dom'
import { onRefused } from './api/client'
import { start } from './api/store'
import { Shell } from './components/Shell'
import { Crumbs } from './components/Crumbs'
import { Empty, Skeleton } from './components/bits'
import { pages } from './components/parts'
import { Later, type Part } from './components/Later'
import { ToastProvider } from './components/overlays'
import { Router } from './lib/addressParams'
import { movedRun } from './lib/runAddress'
import { buttonVariants } from '@/components/ui/button'

function NotFound() {
  return (
    <>
      <Crumbs title="Not found" items={[{ label: 'Not found' }]} />
      <Empty
        title="This page does not exist"
        action={
          <Link className={buttonVariants({ variant: 'outline' })} to="/">
            Go to the overview
          </Link>
        }
      >
        The link may be from an older version of the console.
      </Empty>
    </>
  )
}

/** A link saved while a run had a page of its own. */
function MovedRun() {
  const { id = '' } = useParams()
  return <Navigate replace to={movedRun(id, useLocation().search)} />
}

/** A page whose code is fetched when it is first gone to. The router waits for that with the page
 * before it still on the screen; only the first page of all has none, and shows `waiting`. */
function later<P extends object>(page: Part<P>, props: P, waiting: ReactNode = <Skeleton rows={8} />): Pick<RouteObject, 'lazy' | 'hydrateFallbackElement'> {
  return {
    // Not there: `Later` asks once more, and says so.
    lazy: () => page.load().then(() => null, () => null).then(() => ({ element: <Later of={page} with={props} waiting={waiting} /> })),
    hydrateFallbackElement: <>{waiting}</>,
  }
}

/** Every screen: sign-in outside the shell, the rest inside it. */
export const routes: RouteObject[] = [
  {
    // Toasts render inside the router: a toast may hold a <Link>, which throws outside one.
    element: (
      <ToastProvider>
        <Outlet />
      </ToastProvider>
    ),
    children: [
      { path: '/sign-in', ...later(pages.SignIn, {}, null) },
      {
        element: <Shell />,
        children: [
          { path: '/', ...later(pages.Overview, {}) },
          { path: '/executions', ...later(pages.Executions, {}) },
          { path: '/executions/:id', element: <MovedRun /> },
          // One page, so the list stays as it is while the panels of a pipeline open and close over it.
          { path: '/pipelines/:name?', ...later(pages.Pipelines, {}) },
          { path: '/pipelines/:name/run', ...later(pages.Pipelines, { run: true }) },
          { path: '/schedules', ...later(pages.Schedules, {}) },
          { path: '/dlq', ...later(pages.Dlq, {}) },
          { path: '/errors', ...later(pages.Errors, {}) },
          { path: '/system', ...later(pages.System, {}) },
          { path: '/settings', ...later(pages.Settings, {}) },
          { path: '*', element: <NotFound /> },
        ],
      },
    ],
  },
]

/** Starts the store (the API, or the mock) and renders the routes; `router` is for tests. */
export function App({ router }: { router?: ReturnType<typeof createHashRouter> }) {
  const hashRouter = useMemo(() => router ?? createHashRouter(routes), [router])
  useEffect(() => {
    onRefused(() => {
      const { navigation, location } = hashRouter.state
      const { pathname, search, hash } = navigation.location ?? location
      // In place of the page, which Back would only leave again.
      if (pathname !== '/sign-in') void hashRouter.navigate(`/sign-in?to=${encodeURIComponent(pathname + search + hash)}`, { replace: true })
    })
    return start()
  }, [hashRouter])
  return (
    <Router value={hashRouter}>
      <RouterProvider router={hashRouter} />
    </Router>
  )
}
