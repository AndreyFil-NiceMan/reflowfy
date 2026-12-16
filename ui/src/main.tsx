import { StrictMode, useEffect } from 'react'
import { createRoot } from 'react-dom/client'
import { createHashRouter, Link, RouterProvider } from 'react-router-dom'
import './index.css'
import { startTicker } from './api/store'
import { Shell } from './components/Shell'
import { Crumbs } from './components/Crumbs'
import { Empty } from './components/bits'
import { ToastProvider } from './components/overlays'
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
      <Empty title="This page does not exist" action={<Link className="btn" to="/">Go to the overview</Link>}>
        The link may be from an older version of the console.
      </Empty>
    </>
  )
}

const router = createHashRouter([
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
])

function App() {
  useEffect(() => startTicker(), [])
  return (
    <ToastProvider>
      <RouterProvider router={router} />
    </ToastProvider>
  )
}

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    <App />
  </StrictMode>,
)
