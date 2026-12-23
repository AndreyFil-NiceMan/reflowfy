// The guide's lessons: what each step points at, where it lives, and what moves it on.
// A step points at an element by its `data-guide` name, so a restyled page keeps its lesson.
import type { Execution, Pipeline } from '../api/types'

export interface Place {
  pathname: string
  search: string
}

/** What a step may read to find a page to show: a run in the right state, a pipeline to open. */
export interface Known {
  executions: Execution[]
  pipelines: Pipeline[]
  live: boolean
}

export interface Step {
  title: string
  text: string | ((known: Known) => string)
  /** The `data-guide` name of the element it points at. */
  target: string
  /** Is this place the step's page? */
  on: (at: Place) => boolean
  /** The page to open for it; null when the deployment has none to show now. */
  go: (known: Known, at: Place) => string | null
  /** Set on a step the reader does: what to do, and the place that says it is done. */
  task?: { text: string; done: (at: Place) => boolean }
  /** Said instead of pointing when there is nothing to point at. */
  missing: string
}

export interface Lesson {
  id: string
  title: string
  about: string
  steps: Step[]
}

const param = (at: Place, name: string) => new URLSearchParams(at.search).get(name)
const page = (path: string) => ({ on: (at: Place) => at.pathname === path, go: () => path })
const isRun = (at: Place) => /^\/executions\/[^/]+$/.test(at.pathname)
const isRunForm = (at: Place) => /^\/pipelines\/[^/]+\/run$/.test(at.pathname)
const failedRun = ({ executions }: Known) => {
  const e = executions.find((x) => x.state === 'failed')
  return e ? `/executions/${e.execution_id}` : null
}
const firstRunForm = ({ pipelines }: Known) => (pipelines[0] ? `/pipelines/${pipelines[0].name}/run` : null)

const NO_FAILED = 'No run has failed recently, so there is none to open. Come back to this lesson when one does.'
const NO_PIPELINE = 'This deployment has no pipelines yet. Once one is deployed, its form opens here.'

export const LESSONS: Lesson[] = [
  {
    id: 'around',
    title: 'Find your way around',
    about: 'What each part of the Overview tells you',
    steps: [
      {
        ...page('/'),
        title: 'Every page is here',
        text: 'Numbers beside a page need a look: active runs, paused schedules, queued runs that are due.',
        target: 'nav',
        missing: 'The pages are in the sidebar.',
      },
      {
        ...page('/'),
        title: 'Is the platform healthy?',
        text: 'One light per service. Green is fine, amber is struggling, red is down. The System page has the detail.',
        target: 'services',
        missing: 'Service health has not been read yet.',
      },
      {
        ...page('/'),
        title: 'What ran, and what runs next',
        text: 'One row per pipeline and one bar per run. Red bars failed, dashed ones are scheduled. Select a bar to open its run.',
        target: 'timeline',
        missing: 'The timeline fills in once a pipeline has run.',
      },
      {
        ...page('/'),
        title: 'Runs in progress',
        text: 'A run is split into jobs. The bar shows how many are finished, and any that failed are counted in red.',
        target: 'running',
        missing: 'Nothing is running now.',
      },
      {
        ...page('/'),
        title: 'Start here when something is wrong',
        text: 'Failing runs, paused schedules and queued runs that are due, each with a button to the right page.',
        target: 'attention',
        missing: 'Nothing needs attention now. When something does, a list of it appears on this page.',
      },
      {
        ...page('/'),
        title: 'Jump straight to anything',
        text: 'Search finds a pipeline, a page or a run by its ID. Ctrl K or / opens it from anywhere.',
        target: 'search',
        missing: 'Press Ctrl K to open search.',
      },
    ],
  },
  {
    id: 'failed',
    title: 'Find out why a run failed',
    about: 'From the list of runs to the error, and what to do next',
    steps: [
      {
        title: 'Show only the failed runs',
        text: 'Executions lists every run, newest first.',
        target: 'run-states',
        on: (at) => at.pathname === '/executions' && param(at, 'state') !== 'failed',
        go: () => '/executions',
        task: { text: 'Select Failed.', done: (at) => at.pathname === '/executions' && param(at, 'state') === 'failed' },
        missing: 'The filters are still loading.',
      },
      {
        title: 'Open one',
        text: 'The red part of a bar is the share of jobs that failed.',
        target: 'runs',
        on: (at) => at.pathname === '/executions' && param(at, 'state') === 'failed',
        go: () => '/executions?state=failed',
        task: { text: 'Select a run.', done: isRun },
        missing: NO_FAILED,
      },
      {
        title: 'How much of it failed',
        text: 'Jobs are counted by state. Completed jobs have already sent their records; failed ones have not finished.',
        target: 'job-states',
        on: isRun,
        go: failedRun,
        missing: NO_FAILED,
      },
      {
        title: 'See the errors',
        text: 'Failed jobs are grouped by the kind of error, so a hundred failures usually come down to one or two causes.',
        target: 'tab-errors',
        on: (at) => isRun(at) && param(at, 'tab') !== 'errors',
        go: (known, at) => (isRun(at) ? at.pathname : failedRun(known)),
        task: { text: 'Select the Errors tab.', done: (at) => isRun(at) && param(at, 'tab') === 'errors' },
        missing: NO_FAILED,
      },
      {
        title: 'Read the message',
        text: 'A 404 or a missing field needs a fix first: retrying gives the same answer. A timeout often passes on a retry.',
        target: 'run-panel',
        on: (at) => isRun(at) && param(at, 'tab') === 'errors',
        go: (known, at) => {
          const run = isRun(at) ? at.pathname : failedRun(known)
          return run && `${run}?tab=errors`
        },
        missing: NO_FAILED,
      },
      {
        title: 'Retry once the cause is fixed',
        text: 'Only the failed jobs run again. Each starts from the beginning, so records it had already sent may be sent twice.',
        target: 'retry',
        on: isRun,
        go: failedRun,
        missing: 'Retry failed jobs appears at the top of a run that has failed jobs and is not paused.',
      },
    ],
  },
  {
    id: 'run',
    title: 'Run a pipeline',
    about: 'Choose one, fill in its form, and know what will be sent',
    steps: [
      {
        title: 'Choose a pipeline',
        text: 'This button is on every page.',
        target: 'run-pipeline',
        on: (at) => !isRunForm(at),
        go: () => '/pipelines',
        task: { text: 'Select Run pipeline, then Run beside the one you want.', done: isRunForm },
        missing: NO_PIPELINE,
      },
      {
        title: 'Fill in its parameters',
        text: 'The fields come from the pipeline itself. Required ones are marked, and mistakes are shown before anything is sent.',
        target: 'parameters',
        on: isRunForm,
        go: firstRunForm,
        missing: NO_PIPELINE,
      },
      {
        title: 'Decide how fast, and when',
        text: 'A rate limit protects the system you write to. Run later queues the run in the DLQ for a time you set.',
        target: 'run-options',
        on: isRunForm,
        go: firstRunForm,
        missing: NO_PIPELINE,
      },
      {
        title: 'Check it, then start',
        text: ({ live }) =>
          live
            ? 'This is exactly what will be sent. Start runs it for real on this deployment, so the guide leaves that to you.'
            : 'This is exactly what would be sent. You are on demo data, so you can press Start and nothing real happens.',
        target: 'request',
        on: isRunForm,
        go: firstRunForm,
        missing: NO_PIPELINE,
      },
    ],
  },
  {
    id: 'pause',
    title: 'Pause, cancel or plan runs',
    about: 'Stop work safely, hold a schedule, queue a run for later',
    steps: [
      {
        title: 'Stop a run that is going',
        text: 'Pause sends no new jobs until you resume. Cancel ends the run for good. Either way, jobs already running finish.',
        target: 'run-actions',
        on: isRun,
        go: ({ executions }) => {
          const e = executions.find((x) => x.state === 'running')
          return e ? `/executions/${e.execution_id}` : null
        },
        missing: 'Nothing is running now. On a run in progress, Pause and Cancel execution are at the top of its page.',
      },
      {
        ...page('/schedules'),
        title: 'Hold a schedule',
        text: 'Pause one here and say why, so the next person on call knows. It stays paused until someone resumes it.',
        target: 'schedules',
        missing: 'No pipeline here has a schedule.',
      },
      {
        ...page('/dlq'),
        title: 'Queue a run for later',
        text: 'Pick the pipeline, its parameters and a time. Failed jobs do not land here: this list holds only what someone queued.',
        target: 'queue-run',
        missing: 'Queue a run is at the top of this page.',
      },
    ],
  },
]

// ---- What this browser has seen: "seen" once the offer was answered, then each lesson finished ---

const KEY = 'reflowfy.guide'

export function guideMarks(): string[] {
  return (localStorage.getItem(KEY) ?? '').split(',').filter(Boolean)
}

export function markGuide(mark: string): string[] {
  const marks = [...new Set([...guideMarks(), mark])]
  localStorage.setItem(KEY, marks.join(','))
  return marks
}
