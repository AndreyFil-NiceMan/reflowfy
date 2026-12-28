// A run has no page of its own: its panel opens over the page the reader is on, and the address of
// that page says which run, and what of it, is shown.

export interface Place {
  pathname: string
  search: string
}

const RUN_VIEWS = ['overview', 'jobs', 'errors', 'lineage', 'hooks', 'params'] as const
export type RunView = (typeof RUN_VIEWS)[number]

/** The tab an address asks for; the first one when it names none there is. */
export const viewOf = (params: URLSearchParams): RunView => RUN_VIEWS.find((v) => v === params.get('view')) ?? 'overview'

export interface RunSpot {
  view?: RunView
  /** Only the jobs in this state. Not `jobs`: that is a filter of the Executions page under it. */
  jstate?: string
  /** The job whose own panel is open. */
  job?: string
}

/** What the panel keeps in the address. `view` is its tab: a pipeline's panel under it has `tab`. */
const OWN = ['run', 'view', 'jstate', 'jerr', 'jid', 'jsort', 'jorder', 'jp', 'job']

/** What leads to the Jobs tab with only the jobs in `state`, and with only one error type: any
 * filter the tab was left with would hide some of them. */
export const onlyJobs = (state: string, error: string | null = null) => ({ view: 'jobs' as const, jstate: state, jerr: error === null ? null : error || NO_TYPE, jid: null, jp: null })

/** In the address: the failed jobs stored without an error type. */
export const NO_TYPE = '-'

export function closeRun(params: URLSearchParams) {
  for (const k of OWN) params.delete(k)
}

/** The address of `id`'s panel over the page at `at`. */
export function runAddress(at: Place, id: string, spot: RunSpot = {}): string {
  // Over the form that starts a run there is no place for another panel.
  const over = at.pathname.endsWith('/run') ? { pathname: '/executions', search: '' } : at
  const params = new URLSearchParams(over.search)
  closeRun(params)
  params.set('run', id)
  for (const [k, v] of Object.entries(spot)) if (v && v !== 'overview') params.set(k, v)
  return `${over.pathname}?${params}`
}

/** Does the page at `at` have a panel of its own open? A run's is then opened inside it, on top. */
export const hasPanel = ({ pathname, search }: Place) =>
  /^\/pipelines\/[^/]+(\/run)?$/.test(pathname) || (pathname === '/schedules' && new URLSearchParams(search).has('schedule'))

/** Where an address of the run page the console used to have leads now. */
export function movedRun(id: string, search: string): string {
  const was = new URLSearchParams(search)
  const jstate = was.get('jobs') ?? undefined
  const view = (was.get('tab') ?? (jstate ? 'jobs' : undefined)) as RunView | undefined
  return runAddress({ pathname: '/executions', search: '' }, id, { view, jstate, job: was.get('job') ?? undefined })
}
