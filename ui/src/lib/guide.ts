// The guide's lessons: what each step points at, where it lives, and what moves it on.
// A step points at an element by its `data-guide` name, so a restyled page keeps its lesson.
import type { Execution, Pipeline } from '../api/types'
import { runAddress, type Place, type RunView } from './runAddress'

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
/** A run's panel is open, over whatever page. */
const isRun = (at: Place) => param(at, 'run') !== null
const isView = (at: Place, view: RunView) => isRun(at) && (param(at, 'view') ?? 'overview') === view
const isRunForm = (at: Place) => /^\/pipelines\/[^/]+\/run$/.test(at.pathname)
/** A tab of the run already open, or of one that failed. */
const failedRun = (view: RunView) => ({ executions }: Known, at: Place) => {
  const id = param(at, 'run') ?? executions.find((x) => x.state === 'failed')?.execution_id
  return id ? runAddress(isRun(at) ? at : { pathname: '/executions', search: '?state=failed' }, id, { view }) : null
}
const firstRunForm = ({ pipelines }: Known) => {
  const p = pipelines.find((x) => x.run_path !== null)
  return p ? `/pipelines/${p.name}/run` : null
}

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
        title: 'Choose the time you look at',
        text: 'Pick a range, move back and forward, or zoom. Live follows the clock, and everything on the page is about this range.',
        target: 'range',
        missing: 'The range is at the top of the Overview.',
      },
      {
        ...page('/'),
        title: 'What ran, and what runs next',
        text: 'One row per pipeline and one bar per run. A red bar failed, a green one with a red end failed in part, an empty one had no jobs, and a dashed one is scheduled. Drag across it to zoom in, and select a bar to see its run.',
        target: 'timeline',
        missing: 'The timeline fills in once a pipeline has run.',
      },
      {
        ...page('/'),
        title: 'Start here when something is wrong',
        text: 'The kinds of error in the range, the most failed jobs first. Point at one to see which pipelines it hit.',
        target: 'errors',
        missing: 'The errors of the range are under the timeline.',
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
        text: 'Executions lists every run, newest first. A column’s name opens its filter, its arrow sorts.',
        target: 'run-states',
        on: (at) => at.pathname === '/executions' && param(at, 'state') !== 'failed',
        go: () => '/executions',
        task: { text: 'Select State, then Failed.', done: (at) => at.pathname === '/executions' && param(at, 'state') === 'failed' },
        missing: 'The list is still loading.',
      },
      {
        title: 'Open one',
        text: 'The red part of a bar is the share of jobs that failed. Everything about a run is in the panel it opens in.',
        target: 'runs',
        on: (at) => at.pathname === '/executions' && param(at, 'state') === 'failed' && !isRun(at),
        go: () => '/executions?state=failed',
        task: { text: 'Select a run.', done: isRun },
        missing: NO_FAILED,
      },
      {
        title: 'How much of it failed',
        text: 'Jobs are counted by state. Completed jobs have already sent their records; failed ones have not finished.',
        target: 'job-states',
        on: (at) => isView(at, 'overview'),
        go: failedRun('overview'),
        missing: NO_FAILED,
      },
      {
        title: 'See the errors',
        text: 'Failed jobs are grouped by the kind of error, so a hundred failures usually come down to one or two causes.',
        target: 'tab-errors',
        on: (at) => isRun(at) && !isView(at, 'errors'),
        go: failedRun('overview'),
        task: { text: 'Select the Errors tab.', done: (at) => isView(at, 'errors') },
        missing: NO_FAILED,
      },
      {
        title: 'Read the message',
        text: 'A 404 or a missing field needs a fix first: retrying gives the same answer. A timeout often passes on a retry.',
        target: 'run-panel',
        on: (at) => isView(at, 'errors'),
        go: failedRun('errors'),
        missing: NO_FAILED,
      },
      {
        title: 'Retry once the cause is fixed',
        text: 'Only the failed jobs run again. Each starts from the beginning, so records it had already sent may be sent twice.',
        target: 'retry',
        on: isRun,
        go: failedRun('errors'),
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
        text: 'The Pipelines page lists every pipeline, in the folder its file is in.',
        target: 'pipelines',
        on: (at) => at.pathname.startsWith('/pipelines') && !isRunForm(at),
        go: () => '/pipelines',
        task: { text: 'Open a folder, then select Run beside the one you want.', done: isRunForm },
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
        text: 'The next step. A rate limit protects the system you write to. Later queues the run in the DLQ for a time you set.',
        target: 'run-options',
        on: isRunForm,
        go: firstRunForm,
        missing: NO_PIPELINE,
      },
      {
        title: 'Check it, then start',
        text: ({ live }) =>
          live
            ? 'The last step says what will run, and shows the request itself. Start runs it for real on this deployment, so the guide leaves that to you.'
            : 'The last step says what will run, and shows the request itself. You are on demo data, so you can press Start and nothing real happens.',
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
          return e ? runAddress({ pathname: '/executions', search: '' }, e.execution_id) : null
        },
        missing: 'Nothing is running now. On a run in progress, Pause and Cancel are at the top of its panel.',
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
        text: 'Queue a run opens Pipelines, where the start of a run can be set to Later. Failed jobs do not land here, only what someone queued.',
        target: 'queue-run',
        missing: 'Queue a run is at the top of this page.',
      },
    ],
  },
]

// ---- What this browser has seen: "seen" once the offer was answered, then each lesson finished ---

const KEY = 'reflowfy.guide'

/** What a browser that refuses its storage (blocked, or full) has seen since the page opened. */
let unsaved: string[] = []

export function guideMarks(): string[] {
  let saved = ''
  try {
    saved = localStorage.getItem(KEY) ?? ''
  } catch {
    // Blocked: only this page's marks are known.
  }
  return [...new Set([...saved.split(',').filter(Boolean), ...unsaved])]
}

export function markGuide(mark: string): string[] {
  const marks = [...new Set([...guideMarks(), mark])]
  try {
    localStorage.setItem(KEY, marks.join(','))
  } catch {
    unsaved = marks
  }
  return marks
}
