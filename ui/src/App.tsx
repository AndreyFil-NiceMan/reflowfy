// The console's routes and its root: main.tsx mounts it, the tests render it on a memory router.
import { useEffect, useMemo } from 'react'
import { createHashRouter, Link, Outlet, RouterProvider, type RouteObject } from 'react-router-dom'
import { start } from './api/store'
import { Shell } from './components/Shell'
import { Crumbs } from './components/Crumbs'
import { Empty } from './components/bits'
import { ToastProvider } from './components/overlays'
import { buttonVariants } from '@/components/ui/button'
import { Overview } from './pages/Overview'
import { Executions } from './pages/Executions'
import { ExecutionDetail } from './pages/ExecutionDetail'
import { Pipelines } from './pages/Pipelines'
import { PipelineDetail } from './pages/PipelineDetail'
import { RunPipeline } from './pages/RunPipeline'
import { Schedules } from './pages/Schedules'
import { Dlq } from './pages/Dlq'
import { Settings } from './pages/Settings'
import { Errors } from './pages/Errors'
import { System } from './pages/System'
import { SignIn } from './pages/SignIn'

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
      { path: '/sign-in', element: <SignIn /> },
      {
        element: <Shell />,
        children: [
          { path: '/', element: <Overview /> },
          { path: '/executions', element: <Executions /> },
          { path: '/executions/:id', element: <ExecutionDetail /> },
          { path: '/pipelines', element: <Pipelines /> },
          { path: '/pipelines/:name', element: <PipelineDetail /> },
          { path: '/pipelines/:name/run', element: <RunPipeline /> },
          { path: '/schedules', element: <Schedules /> },
          { path: '/dlq', element: <Dlq /> },
          { path: '/errors', element: <Errors /> },
          { path: '/system', element: <System /> },
          { path: '/settings', element: <Settings /> },
          { path: '*', element: <NotFound /> },
        ],
      },
    ],
  },
]

/** Starts the store (the API, or the mock) and renders the routes; `router` is for tests. */
export function App({ router }: { router?: ReturnType<typeof createHashRouter> }) {
  useEffect(() => start(), [])
  const hashRouter = useMemo(() => router ?? createHashRouter(routes), [router])
  return <RouterProvider router={hashRouter} />
}
