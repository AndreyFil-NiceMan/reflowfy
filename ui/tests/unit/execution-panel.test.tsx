import { act, fireEvent, renderHook, screen, waitFor, within } from '@testing-library/react'
import type { UserEvent } from '@testing-library/user-event'
import { describe, expect, it, vi } from 'vitest'
import { EXECUTIONS } from '../../src/api/mockData'
import { ago, errorGroup, execution, fakeApi, history, historyAttempt, historyStatus, jobRow, noApi, purgedRun, span, stats } from './fakeApi'
import { onSource, pick, renderAt, toastSays } from './render'

const at = (i: number) => `/executions?run=${EXECUTIONS[i].execution_id}`
const tab = (name: RegExp | string) => screen.getByRole('tab', { name })
const panel = () => screen.getByRole('tabpanel')
/** The one on top: the run's panel, or what was opened from it. */
const dialog = () => screen.getAllByRole('dialog').at(-1)!
const runOf = (name: RegExp | string) => screen.findByRole('dialog', { name })
const onTop = (name: RegExp | string) => screen.queryByRole('dialog', { name })
/** Choose an action the More menu holds. */
async function fromMenu(user: UserEvent, action: RegExp) {
  await user.click(screen.getByRole('button', { name: 'More' }))
  await user.click(await screen.findByRole('menuitem', { name: action }))
}

describe('An execution on the mock', () => {
  it('shows why it was started and both limits', async () => {
    noApi()
    const { user } = await renderAt(at(0))
    await onSource('mock')
    expect(within(dialog()).getByText(/Finance needs Q3 returns rebuilt/)).toHaveTextContent(EXECUTIONS[0].reason!)
    await user.click(tab('Configuration'))
    await waitFor(() => expect(panel()).toHaveTextContent('Job rate limit300 jobs / minRecord rate limit90,000 records / min'))
  })

  it('is sent to the DLQ with its parameters and limits, in any state', async () => {
    noApi()
    const { user, store } = await renderAt(at(9)) // failed
    await onSource('mock')
    expect(screen.queryByText('Reason')).not.toBeInTheDocument()
    await fromMenu(user, /Send to DLQ/)
    expect(dialog()).toHaveTextContent('Send to the DLQ')
    expect(screen.getByLabelText(/^tenant/)).toHaveTextContent('us-east')
    expect(screen.getByLabelText(/Job rate limit/)).toHaveValue('120')
    const records = screen.getByLabelText(/Record rate limit/)
    expect(records).toHaveValue('6000')
    await user.clear(records)
    await user.type(records, '500')
    await user.type(screen.getByLabelText(/^Reason/), 'CRM merge is fixed')
    await user.click(within(dialog()).getByRole('button', { name: 'Queue run' }))
    await toastSays(/^customer_sync queued for .* Open DLQ/)
    await waitFor(() => expect(screen.queryByRole('dialog', { name: 'Send to the DLQ' })).not.toBeInTheDocument())
    const { result } = renderHook(() => store.useStore((s) => s.dlq.at(-1)))
    expect(result.current).toMatchObject({
      pipeline_name: 'customer_sync',
      job_payload: { tenant: 'us-east', dry_run: false },
      rate_limit: 120,
      record_rate_limit: 500,
      reason: 'CRM merge is fixed',
    })
  })

  it('pauses a running run and resumes a paused one', async () => {
    noApi()
    const { user } = await renderAt(at(1))
    await onSource('mock')
    await runOf('customer_sync')
    expect(panel()).toHaveTextContent('TriggerSchedule')
    await user.click(tab('Configuration'))
    expect(panel()).toHaveTextContent('Distributed (Kafka + workers)')
    await user.click(tab('Overview'))

    await user.click(screen.getByRole('button', { name: /Pause/ }))
    await toastSays('Paused. Jobs already in flight will finish; nothing new is sent.')
    await screen.findByText(/jobs wait as pending/)
    expect(screen.queryByRole('button', { name: /Retry failed jobs/ })).not.toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: /Resume/ }))
    await toastSays('Resumed. A new dispatch loop picked the execution up.')
  })

  it('cancels through the dialog, and keeping it running changes nothing', async () => {
    noApi()
    const { user } = await renderAt(at(2))
    await onSource('mock')
    await user.click(screen.getByRole('button', { name: 'Cancel' }))
    expect(dialog()).toHaveTextContent('Cancel this execution?')
    await user.click(within(dialog()).getByRole('button', { name: 'Keep running' }))
    await waitFor(() => expect(onTop('Cancel this execution?')).not.toBeInTheDocument())

    await user.click(screen.getByRole('button', { name: 'Cancel' }))
    await user.click(within(dialog()).getByRole('button', { name: 'Cancel execution' }))
    await toastSays(/^Cancelled\. .* jobs that had not started were cancelled\./)
    await waitFor(() => expect(screen.queryByRole('button', { name: 'Cancel' })).not.toBeInTheDocument())
  })

  it('force-fails with a message', async () => {
    noApi()
    const { user } = await renderAt(at(5))
    await onSource('mock')
    await fromMenu(user, /Force fail/)
    await user.click(within(dialog()).getByRole('button', { name: 'Back' }))
    await fromMenu(user, /Force fail/)
    await user.type(screen.getByLabelText('Error message'), 'stuck')
    await user.click(within(dialog()).getByRole('button', { name: 'Mark failed' }))
    await toastSays('Marked failed.')
    await screen.findByText('stuck')
  })

  it('retries failed jobs, all of them or those of one error', async () => {
    noApi()
    const { user } = await renderAt(at(9))
    await onSource('mock')
    expect(screen.getByText(/402 jobs failed/)).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: /Retry failed jobs/ }))
    expect(dialog()).toHaveTextContent('Retry failed jobs')
    await user.click(within(dialog()).getByRole('button', { name: 'Back' }))

    await user.click(tab(/Errors/))
    await waitFor(() => expect(panel()).toHaveTextContent('never retried by job_retry'))
    await user.click(within(panel()).getAllByRole('button', { name: /Retry these/ })[0])
    expect(within(dialog()).getByRole('button', { name: /Requeue matching jobs/ })).toBeInTheDocument()
    await pick(user, within(dialog()).getByRole('combobox'), /^Any/)
    await user.click(within(dialog()).getByRole('button', { name: /Requeue all failed jobs/ }))
    await toastSays(/jobs requeued\. The execution is running again\./)
  })

  it('opens a sample job and lists the failed jobs from the errors tab', async () => {
    noApi()
    const { user, router } = await renderAt(`${at(9)}&view=errors`)
    await onSource('mock')
    await waitFor(() => expect(within(panel()).getAllByRole('button', { name: /Open a sample job/ }).length).toBeGreaterThan(0))
    await user.click(within(panel()).getAllByRole('button', { name: /Open a sample job/ })[0])
    expect(router.state.location.search).toMatch(/job=/)
    await user.click(screen.getByRole('button', { name: 'Close' }))
    expect(router.state.location.search).not.toMatch(/job=/)

    await user.click(within(panel()).getAllByRole('button', { name: 'List these jobs' })[0])
    expect(router.state.location.search).toMatch(/jstate=failed&jerr=\w+/)
    expect(tab(/Jobs/)).toHaveAttribute('aria-selected', 'true')
  })

  it('pages the jobs, filters them by state and opens one', async () => {
    noApi()
    const { user, router } = await renderAt(at(1))
    await onSource('mock')
    await user.click(within(panel()).getByRole('button', { name: /See jobs/ }))
    await waitFor(() => expect(within(panel()).getAllByRole('row').length).toBeGreaterThan(1))
    await user.click(within(panel()).getByRole('button', { name: 'Next page' }))
    expect(router.state.location.search).toContain('jp=2')
    await user.click(within(panel()).getByRole('button', { name: 'Previous page' }))

    await user.click(within(panel()).getByRole('button', { name: 'Filter by state' }))
    await user.click(within(await screen.findByRole('dialog', { name: 'Filter by state' })).getByRole('checkbox', { name: /Failed/ }))
    expect(router.state.location.search).toContain('jstate=failed')
    await user.click(tab('Overview'))
    await user.click(within(screen.getByRole('list', { name: 'Jobs by state' })).getByRole('button', { name: /Completed/ }))
    expect(router.state.location.search).toContain('jstate=completed')
    await user.click(within(panel()).getByRole('button', { name: 'Clear all' }))
    expect(router.state.location.search).not.toContain('jstate=')

    await waitFor(() => expect(within(panel()).getAllByRole('row').length).toBeGreaterThan(1))
    await user.click(within(panel()).getAllByRole('row')[1])
    const drawer = await runOf(/^Job /)
    await user.click(within(drawer).getByRole('button', { name: /^Job details/ }))
    expect(drawer).toHaveTextContent('Source slice')
    expect(drawer).toHaveTextContent('Raw stats')
  })

  it('shows an empty state for a job state with no jobs', async () => {
    noApi()
    await renderAt(`${at(5)}&view=jobs&jstate=failed`)
    await onSource('mock')
    await waitFor(() => expect(panel()).toHaveTextContent(/No jobs planned yet|No jobs match these filters/))
  })

  it('shows the children, the parent, the parameters and the hooks', async () => {
    noApi()
    const { user } = await renderAt(at(0))
    await onSource('mock')
    await user.click(tab(/Child runs/))
    await waitFor(() => expect(panel()).toHaveTextContent('This execution · depth 0'))
    expect(panel()).toHaveTextContent('records pushed')

    await user.click(tab('Configuration'))
    expect(panel()).toHaveTextContent('Runtime parameters')
    expect(panel()).toHaveTextContent('In-flight window')

    await user.click(tab('Timeline'))
    expect(panel()).toHaveTextContent('This pipeline defines no on_execution_* hook.')
    expect(panel()).toHaveTextContent('Execution created (Manual / API)')
  })

  it('links a child run to its parent', async () => {
    noApi()
    const { user } = await renderAt(`${at(3)}&view=lineage`)
    await onSource('mock')
    expect(screen.getByText('depth 1')).toBeInTheDocument()
    await waitFor(() => expect(panel()).toHaveTextContent('Parent · depth 0'))
    await user.click(within(panel()).getByRole('link', { name: 'returns_backfill' }))
    await runOf('returns_backfill')
  })

  it('says a run without children has none, and shows a failed hook', async () => {
    noApi()
    const { user } = await renderAt(`${at(15)}&view=lineage`)
    await onSource('mock')
    await waitFor(() => expect(panel()).toHaveTextContent('No child pipelines'))
    expect(tab(/Timeline/)).toHaveTextContent('!')
    await user.click(tab(/Timeline/))
    expect(panel()).toHaveTextContent('Hook failed: on_execution_failed raised ConnectError')
  })

  it('offers to run a plan that crashed again', async () => {
    noApi()
    const { user, router } = await renderAt(at(21))
    await onSource('mock')
    expect(screen.getByText(/a plan cannot be continued/)).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Run again with the same params' }))
    const run = await screen.findByRole('dialog', { name: 'Run returns_backfill' })
    expect(run).toHaveTextContent(`Filled in from execution ${EXECUTIONS[21].execution_id.slice(0, 8)}`)
    expect(router.state.location.pathname + router.state.location.search).toBe(at(21))
  })

  it('shows a cancelled run as a warning and a finished one with no hook', async () => {
    noApi()
    const { user } = await renderAt(at(13))
    await onSource('mock')
    expect(screen.getByText('Cancelled', { selector: '[data-slot=alert-title]' })).toBeInTheDocument()
    await user.click(tab(/Timeline/))
    await waitFor(() => expect(panel()).toHaveTextContent('This pipeline defines no on_execution_* hook.'))
  })

  it('says an unknown execution is not found', async () => {
    noApi()
    const { user, router } = await renderAt('/executions?state=failed&run=nope-0000')
    await onSource('mock')
    await runOf('Execution')
    expect(screen.getByText('No execution nope-000')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Close' }))
    expect(router.state.location.search).toBe('?state=failed')
  })
})

describe('Where a run opens', () => {
  const failed = EXECUTIONS[9]

  it('is over the page the reader is on, which stays', async () => {
    noApi()
    const { user, router } = await renderAt('/errors?range=24h')
    await onSource('mock')
    await user.click((await screen.findAllByRole('link', { name: /Open a failing job/ }))[0])
    expect(router.state.location.pathname).toBe('/errors')
    expect(await runOf(/^Job /)).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Close' }))
    await waitFor(() => expect(onTop(/^Job /)).toBeNull())
    expect(tab(/Errors/)).toHaveAttribute('aria-selected', 'true')
    await user.click(screen.getByRole('button', { name: 'Close' }))
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
    expect(router.state.location.search).toBe('?range=24h')
  })

  it('is on top of a pipeline\'s panel, and closing it leaves that one', async () => {
    noApi()
    const { user, router } = await renderAt('/pipelines/customer_sync?tab=runs')
    await onSource('mock')
    await user.click((await within(await runOf('customer_sync')).findAllByRole('row'))[1])
    expect(router.state.location.pathname).toBe('/pipelines/customer_sync')
    expect(await screen.findByRole('tablist', { name: 'Execution details' })).toBeInTheDocument()
    await user.keyboard('{Escape}')
    expect(await screen.findByRole('tablist', { name: 'Pipeline details' })).toBeInTheDocument()
    expect(router.state.location.search).toBe('?tab=runs')
  })

  it.each([
    ['', ''],
    ['?tab=errors&job=j-1', '&view=errors&job=j-1'],
    ['?jobs=failed', '&view=jobs&jstate=failed'],
  ])('is the panel for a saved link to the page it had: %s', async (was, now) => {
    noApi()
    const { router } = await renderAt(`/executions/${failed.execution_id}${was}`)
    await onSource('mock')
    await waitFor(() => expect(router.state.location.search).toBe(`?run=${failed.execution_id}${now}`))
    expect(router.state.location.pathname).toBe('/executions')
  })
})

describe('A run that counts 0 jobs', () => {
  const show = async (over: Parameters<typeof execution>[0]) => {
    const api = fakeApi()
    api.db.executions.unshift(execution({ execution_id: 'e-zero-01', total_jobs: 0, jobs_dispatched: 0, jobs_completed: 0, records_in: 0, records_out: 0, records_skipped: 0, ...over }))
    const view = await renderAt('/executions?run=e-zero-01')
    await onSource('live')
    await runOf('orders_sync')
    return view
  }
  const head = () => screen.getByRole('region', { name: 'Jobs' })

  it('says so when its source had nothing, and offers other parameters', async () => {
    const { user } = await show({ state: 'completed', no_data: true, completed_at: '2026-12-01T10:00:00' })
    expect(screen.getByRole('note')).toHaveTextContent('This run has no jobs. The source had nothing to process for these parameters')
    expect(within(dialog()).getByText('No jobs')).toBeInTheDocument()
    expect(head()).toHaveTextContent('none created · plan complete')
    expect(screen.getByRole('button', { name: 'Change parameters and run again' })).toBeInTheDocument()
    await user.click(tab(/Jobs/))
    await waitFor(() => expect(panel()).toHaveTextContent('planning created none'))
    await user.click(tab(/Timeline/))
    expect(panel()).toHaveTextContent('Plan complete: no jobs')
  })

  it('is still planning while its plan is not whole', async () => {
    const { user } = await show({ state: 'running', plan_complete: false })
    expect(head()).toHaveTextContent('planning…')
    await user.click(tab(/Jobs/))
    await waitFor(() => expect(panel()).toHaveTextContent('No jobs planned yet'))
    expect(screen.queryByText('This run has no jobs.')).not.toBeInTheDocument()
  })

  it('is a failure when it ended while planning', async () => {
    const { user } = await show({ state: 'failed', plan_complete: false, error_message: 'SourceError: refused', completed_at: '2026-12-01T10:00:00' })
    expect(screen.getByText('SourceError: refused')).toBeInTheDocument()
    expect(head()).toHaveTextContent('plan incomplete')
    await user.click(tab(/Jobs/))
    await waitFor(() => expect(panel()).toHaveTextContent('Planning did not finish'))
    expect(screen.queryByText('This run has no jobs.')).not.toBeInTheDocument()
  })

  it('says that resuming a paused one only ends it', async () => {
    await show({ state: 'paused' })
    expect(screen.getByRole('note')).toHaveTextContent('Resume ends the run.')
    expect(screen.queryByText(/jobs wait as pending/)).not.toBeInTheDocument()
    expect(screen.queryByRole('link', { name: 'Change parameters and run again' })).not.toBeInTheDocument()
  })
})

describe('A run whose jobs are counted before its plan is whole', () => {
  const planning = { execution_id: 'e-plan-01', total_jobs: 0, jobs_dispatched: 0, jobs_completed: 0, plan_complete: false }
  const jobs = (state: 'pending' | 'cancelled') => Array.from({ length: 3 }, (_, i) => jobRow({ job_id: `j-${i}`, execution_id: 'e-plan-01', state }))

  it('shows the jobs saved so far', async () => {
    const api = fakeApi()
    const e = execution(planning)
    api.db.executions.unshift(e)
    api.db.stats.set('e-plan-01', stats(e, { jobs_pending: 3 }))
    api.db.jobs.set('e-plan-01', jobs('pending'))
    const { user } = await renderAt('/executions?run=e-plan-01')
    await onSource('live')
    await waitFor(() => expect(screen.getByRole('region', { name: 'Jobs' })).toHaveTextContent('0 of 3 finished · planning…'))
    await user.click(tab(/Jobs/))
    await waitFor(() => expect(within(panel()).getAllByRole('row')).toHaveLength(4))
    expect(panel()).toHaveTextContent('1–3 of 3')
  })

  it('shows those a failed plan had saved', async () => {
    const api = fakeApi()
    const e = execution({ ...planning, state: 'failed', error_message: 'SourceError: refused', completed_at: '2026-12-01T10:00:00' })
    api.db.executions.unshift(e)
    api.db.stats.set('e-plan-01', stats(e, { jobs_cancelled: 3 }))
    api.db.jobs.set('e-plan-01', jobs('cancelled'))
    const { user } = await renderAt('/executions?run=e-plan-01')
    await onSource('live')
    await waitFor(() => expect(screen.getByRole('region', { name: 'Jobs' })).toHaveTextContent('0 of 3 finished · plan incomplete'))
    expect(screen.getByText(/a plan cannot be continued/)).toBeInTheDocument()
    await user.click(tab(/Jobs/))
    await waitFor(() => expect(within(panel()).getAllByRole('row')).toHaveLength(4))
  })

  it('goes by the plan, not by a message that speaks of planning', async () => {
    const api = fakeApi()
    api.db.executions[1].error_message = 'Wrong region, planning a new run tomorrow'
    await renderAt('/executions?run=e-done-0002')
    await onSource('live')
    expect(await screen.findByText('Wrong region, planning a new run tomorrow')).toBeInTheDocument()
    expect(screen.queryByText(/a plan cannot be continued/)).not.toBeInTheDocument()
  })
})

describe('What only the stats of a run say', () => {
  const later = (route: RegExp) => {
    const api = fakeApi()
    const answer = api.fetch.getMockImplementation() as typeof fetch
    let go = () => {}
    const held = new Promise<void>((done) => (go = done))
    api.fetch.mockImplementation(async (url: string, init?: RequestInit) => {
      if (route.test(url)) await held
      return answer(url, init)
    })
    return { api, go }
  }

  it('is not made up until they have been read', async () => {
    const { go } = later(/\/stats$/)
    const { user } = await renderAt('/executions?run=e-run-0001')
    await onSource('live')
    await runOf('orders_sync')
    expect(panel()).toHaveTextContent('ParametersReading…')
    expect(screen.queryByRole('meter')).not.toBeInTheDocument()
    expect(within(screen.getByRole('list', { name: 'Jobs by state' })).getAllByRole('button')).toHaveLength(1) // the completed ones
    await user.click(tab(/Child runs/))
    expect(within(panel()).getByLabelText('Loading')).toBeInTheDocument()
    expect(panel()).not.toHaveTextContent('No child pipelines')
    await user.click(tab('Configuration'))
    expect(panel()).toHaveTextContent('In-flight windowReading…')
    expect(panel()).toHaveTextContent('CheckpointsReading…')
    expect(panel()).not.toHaveTextContent('{}')

    await act(async () => go())
    await waitFor(() => expect(panel()).toHaveTextContent('"region": "eu"'))
    expect(panel()).toHaveTextContent('Checkpoints1 of 2')
    await user.click(tab(/Child runs/))
    expect(panel()).toHaveTextContent('No child pipelines')
  })

  it('is said to be unread when it cannot be', async () => {
    const api = fakeApi()
    api.fail('GET', /\/stats$/, 502, { error: 'The manager is unavailable' })
    const { user, router } = await renderAt('/executions?run=e-run-0001&view=lineage')
    await onSource('live')
    await waitFor(() => expect(panel()).toHaveTextContent('This could not be read'))
    await user.click(tab('Overview'))
    expect(panel()).toHaveTextContent('ParametersCould not be read')
    // A run the list does not hold.
    await act(async () => router.navigate('/executions?run=e-far-0009'))
    await waitFor(() => expect(dialog()).toHaveTextContent('This could not be read'))
  })

  it('shows no error type until the errors are read', async () => {
    const { go } = later(/\/e-done-0002\/errors/)
    const { user } = await renderAt('/executions?run=e-done-0002')
    await onSource('live')
    expect(await screen.findByRole('region', { name: 'Errors' })).toHaveTextContent('2 failed jobsAll errors Reading…')
    await user.click(tab(/Errors/))
    expect(within(panel()).getByLabelText('Loading')).toBeInTheDocument()
    await act(async () => go())
    await waitFor(() => expect(panel()).toHaveTextContent('DestinationError'))
  })
})

describe('The errors of a run', () => {
  it('are read again when asked, after they could not be', async () => {
    const api = fakeApi()
    const heal = api.fail('GET', /\/e-done-0002\/errors$/, 502)
    const { user } = await renderAt('/executions?run=e-done-0002&view=errors')
    await onSource('live')
    await waitFor(() => expect(panel()).toHaveTextContent('The errors could not be read'))
    heal()
    await user.click(within(panel()).getByRole('button', { name: 'Try again' }))
    await waitFor(() => expect(panel()).toHaveTextContent('DestinationError'))
  })
})

describe('The error types of a run', () => {
  it('are said to be never retried by the list the Errors page goes by', async () => {
    const api = fakeApi()
    api.db.errors.set('e-done-0002', [errorGroup({ error_type: 'ValueError' })])
    await renderAt('/executions?run=e-done-0002&view=errors')
    await onSource('live')
    expect(await screen.findByRole('region', { name: 'ValueError' })).toHaveTextContent('never retried by job_retry')
  })
})

describe('The page of jobs of a run', () => {
  it('is read once, and only for the list or an open job', async () => {
    const api = fakeApi()
    api.db.jobs.set('e-done-0002', [jobRow({ job_id: 'j-ok', execution_id: 'e-done-0002' })])
    const { user } = await renderAt('/executions?run=e-done-0002')
    await onSource('live')
    await waitFor(() => expect(api.sent('GET', /\/e-done-0002\/stats$/)).not.toHaveLength(0))
    await runOf('orders_sync')
    expect(api.sent('GET', /\/e-done-0002\/jobs$/)).toHaveLength(0)
    await user.click(tab(/Jobs/))
    await waitFor(() => expect(within(panel()).getAllByRole('row')).toHaveLength(2))
    expect(api.sent('GET', /\/e-done-0002\/jobs$/)).toHaveLength(1)
  })

  it('is of every job when the address names a state no job has', async () => {
    fakeApi()
    await renderAt('/executions?run=e-done-0002&view=jobs&jobs=skipped')
    await onSource('live')
    await runOf('orders_sync')
    expect(panel()).toHaveTextContent(/Page 1 of \d/)
  })
})

describe('An address that names no tab there is', () => {
  it('shows the first one', async () => {
    fakeApi()
    await renderAt('/executions?run=e-done-0002&view=bogus')
    await onSource('live')
    await runOf('orders_sync')
    expect(tab('Overview')).toHaveAttribute('aria-selected', 'true')
  })
})

describe('An action on a run', () => {
  /** Each POST waits until it is let go. */
  const held = () => {
    const api = fakeApi()
    const answer = api.fetch.getMockImplementation() as typeof fetch
    const waiting: (() => void)[] = []
    api.fetch.mockImplementation(async (url: string, init?: RequestInit) => {
      if (init?.method && init.method !== 'GET') await new Promise<void>((go) => waiting.push(go))
      return answer(url, init)
    })
    return { api, letGo: () => act(async () => waiting.splice(0).forEach((go) => go())) }
  }

  it('is sent once, however often its button is clicked', async () => {
    const { api, letGo } = held()
    await renderAt('/executions?run=e-run-0001')
    await onSource('live')
    const pause = await screen.findByRole('button', { name: /Pause/ })
    fireEvent.click(pause, { detail: 1 })
    expect(pause).toBeDisabled()
    expect(screen.getByRole('button', { name: 'Cancel' })).toBeDisabled()
    fireEvent.click(pause, { detail: 1 })
    await letGo()
    const resume = await screen.findByRole('button', { name: /Resume/ })
    await waitFor(() => expect(resume).toBeEnabled())
    // The second click of the double click that paused it.
    fireEvent.click(resume, { detail: 2 })
    await letGo()
    expect(api.sent('POST', /./).map((c) => c.path)).toEqual(['/executions/e-run-0001/pause'])
    fireEvent.click(resume, { detail: 1 })
    await letGo()
    expect(api.sent('POST', /\/resume$/)).toHaveLength(1)
  })

  it('is not asked again after leaving its question with Back', async () => {
    fakeApi()
    const { user, router } = await renderAt('/executions?run=e-run-0001')
    await onSource('live')
    await user.click(await screen.findByRole('button', { name: 'Cancel' }))
    await runOf('Cancel this execution?')
    await act(async () => router.navigate('/executions'))
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
    await act(async () => router.navigate('/executions?run=e-run-0001'))
    await runOf('orders_sync')
    expect(onTop('Cancel this execution?')).not.toBeInTheDocument()
  })

  it('retries without the history when that is behind, once the reader says so', async () => {
    const api = fakeApi()
    const synced = api.fail('POST', /retry-failed$/, 409, {
      detail: 'History of 2 failed job(s) is not synced yet; try again in a moment, or retry with force=true to leave them out of history',
    })
    const { user } = await renderAt('/executions?run=e-done-0002')
    await onSource('live')
    await user.click(await screen.findByRole('button', { name: /Retry failed jobs/ }))
    await user.click(within(dialog()).getByRole('button', { name: /Requeue all/ }))
    await waitFor(() => expect(dialog()).toHaveTextContent('left out of it for good'))
    expect(screen.getByRole('region', { name: 'Notifications' })).toBeEmptyDOMElement()
    await user.click(within(dialog()).getByRole('button', { name: 'Try again' }))
    synced()
    await waitFor(() => expect(within(dialog()).getByRole('button', { name: 'Requeue without history' })).toBeEnabled())
    await user.click(within(dialog()).getByRole('button', { name: 'Requeue without history' }))
    await toastSays(/jobs requeued/)
    expect(api.sent('POST', /retry-failed/).map((c) => c.query)).toEqual([{}, {}, { force: 'true' }])
  })

  it('says the history is behind in its own words when the question is closed by then', async () => {
    const api = fakeApi()
    api.fail('POST', /retry-failed$/, 409, { detail: 'History of 2 failed job(s) is not synced yet; retry with force=true' })
    const { user } = await renderAt('/executions?run=e-done-0002')
    await onSource('live')
    let release = () => {}
    const held = new Promise<void>((done) => (release = done))
    const answer = globalThis.fetch
    vi.stubGlobal('fetch', async (...asked: Parameters<typeof fetch>) => {
      if (String(asked[0]).includes('/retry-failed')) await held
      return answer(...asked)
    })
    await user.click(await screen.findByRole('button', { name: /Retry failed jobs/ }))
    await user.click(within(dialog()).getByRole('button', { name: /Requeue all/ }))
    await user.click(within(dialog()).getByRole('button', { name: 'Back' }))
    release()
    await toastSays('Retry them again in a moment')
    expect(screen.getByRole('region', { name: 'Notifications' })).not.toHaveTextContent('force=true')
  })

  it('offers no such retry for any other refusal', async () => {
    const api = fakeApi()
    api.fail('POST', /retry-failed$/, 409, { detail: "Execution 'e-done-0002' is paused; resume it first" })
    const { user } = await renderAt('/executions?run=e-done-0002')
    await onSource('live')
    await user.click(await screen.findByRole('button', { name: /Retry failed jobs/ }))
    await user.click(within(dialog()).getByRole('button', { name: /Requeue all/ }))
    await toastSays('is paused; resume it first')
    await waitFor(() => expect(onTop('Retry failed jobs')).not.toBeInTheDocument())
  })
})

describe('An execution on the API', () => {
  it('asks for its numbers once when it opens: the closed "Run again" form watches nothing', async () => {
    const api = fakeApi()
    await renderAt('/executions?run=e-done-0002')
    const asked = () => api.sent('GET', /^\/executions\/e-done-0002\/stats$/).length
    await waitFor(() => expect(asked()).toBeGreaterThan(0))
    expect(asked()).toBe(1)
  })

  it('lists the first child runs of many, and why one could not start', async () => {
    const api = fakeApi()
    const e = api.db.executions[0]
    const child = (i: number) => ({ execution_id: `c-${i}`, pipeline_name: 'plain', status: 'started' as const, state: 'completed' as const, records: null, depth: 1, params: { day: i }, error: null })
    const runs = [{ ...child(0), status: 'failed' as const, state: null, error: "Pipeline 'plain' not found" }, ...Array.from({ length: 99 }, (_, i) => child(i + 1))]
    api.db.stats.set(e.execution_id, stats(e, { child_pipelines: { counts: { started: 129, failed: 2 }, runs } }))
    await renderAt(`/executions?run=${e.execution_id}&view=lineage`)
    await onSource('live')
    await waitFor(() => expect(panel()).toHaveTextContent('The first 100 of 131 child runs are listed · 2 could not start'))
    expect(tab(/Child runs/)).toHaveTextContent('131')
    expect(panel()).toHaveTextContent("could not start: Pipeline 'plain' not found")
    expect(panel()).toHaveTextContent('parameters only · depth 1')
    expect(panel()).not.toHaveTextContent('records pushed')
  })

  it('shows the last page there is when the filtered state shrinks', async () => {
    const api = fakeApi()
    api.db.jobs.set('e-run-0001', [jobRow({ job_id: 'j-left', state: 'pending' })])
    await renderAt('/executions?run=e-run-0001&view=jobs&jstate=pending&jp=14')
    await onSource('live')
    await waitFor(() => expect(within(panel()).getAllByRole('row')).toHaveLength(2))
    expect(panel()).toHaveTextContent('Page 1 of 1')
    expect(api.sent('GET', /\/jobs$/).at(-1)!.query.offset).toBe('0')
  })

  it('never says a run began in the future', async () => {
    const api = fakeApi()
    Object.assign(api.db.executions[0], { started_at: ago(-1) })
    await renderAt('/executions?run=e-run-0001')
    await onSource('live')
    await waitFor(() => expect(panel()).toHaveTextContent('Running for0 ms'))
  })

  it('reads its stats, jobs and errors, and acts on it', async () => {
    const api = fakeApi()
    api.db.jobs.set('e-done-0002', [
      jobRow({ job_id: 'j-ok', execution_id: 'e-done-0002', batch_number: 1, stats: { records_input: 5, records_output: 5 } }),
      jobRow({ job_id: 'j-bad', execution_id: 'e-done-0002', state: 'failed', batch_number: 1, error_message: 'httpx.ConnectError: refused' }),
    ])
    const { user } = await renderAt('/executions?run=e-done-0002&view=errors')
    await onSource('live')
    await runOf('orders_sync')
    await waitFor(() => expect(panel()).toHaveTextContent(/Error/))

    await user.click(tab(/Jobs/))
    await waitFor(() => expect(within(panel()).getAllByRole('row')).toHaveLength(3))
    await user.click(within(panel()).getAllByRole('row')[2])
    expect(await screen.findByRole('dialog')).toHaveTextContent('ConnectError')
    await user.click(screen.getByRole('button', { name: 'Close' }))

    await user.click(screen.getByRole('button', { name: /Retry failed jobs/ }))
    await user.click(within(dialog()).getByRole('button', { name: /Requeue all failed jobs/ }))
    await toastSays(/jobs requeued/)
    expect(api.sent('POST', /retry-failed/)).toHaveLength(1)
  })

  it('opens a job that is not on the page, and says so when there is none', async () => {
    const api = fakeApi()
    api.db.jobs.set('e-done-0002', [
      ...Array.from({ length: 20 }, (_, i) => jobRow({ job_id: `j-${i}`, execution_id: 'e-done-0002' })),
      jobRow({ job_id: 'j-far', execution_id: 'e-done-0002', state: 'failed', error_message: 'KeyError: far away' }),
    ])
    const { router } = await renderAt('/executions?run=e-done-0002&job=j-far')
    await onSource('live')
    await waitFor(() => expect(screen.getByRole('dialog')).toHaveTextContent('far away'))
    expect(api.sent('GET', /\/jobs\/j-far$/)).toHaveLength(1)

    await act(async () => router.navigate('/executions?run=e-done-0002&job=j-none'))
    await waitFor(() => expect(screen.getByRole('dialog')).toHaveTextContent("has no job 'j-none'"))
  })

  it('retries the jobs of one error type, those stored without one too', async () => {
    const api = fakeApi()
    api.db.errors.set('e-done-0002', [errorGroup({ error_type: null, count: 2 })])
    const { user } = await renderAt('/executions?run=e-done-0002')
    await onSource('live')
    await runOf('orders_sync')
    await user.click(await screen.findByRole('button', { name: /Retry failed jobs/ }))
    await pick(user, within(dialog()).getByRole('combobox'), 'Stored without an error type (2 jobs)')
    await user.click(within(dialog()).getByRole('button', { name: /Requeue matching jobs/ }))
    await toastSays(/jobs requeued/)
    expect(api.sent('POST', /retry-failed/)[0].query).toEqual({ error_type: '' })
  })

  it('says how long its jobs waited for the record rate limit', async () => {
    const api = fakeApi()
    const e = api.db.executions[0]
    e.record_rate_limit = 30
    const record_rate = { jobs_limited: 9, jobs_waited: 7, jobs_stopped: 0, records: 90, wait_seconds: 13, jobs_parked: 0, parks: 0 }
    api.db.stats.set(e.execution_id, stats(e, { record_rate }))
    await renderAt(`/executions?run=${e.execution_id}`)
    await onSource('live')
    await waitFor(() => expect(screen.getByRole('region', { name: 'Jobs' })).toHaveTextContent('7 jobs waited for the record rate limit, 13s in all'))
  })

  it.each([
    ['failed', 'No step was saved for this attempt.'],
    ['running', 'Running now. Its steps are saved when it ends.'],
    ['pending', 'This job has not run yet.'],
  ] as const)('says of a %s job without steps: %s', async (state, said) => {
    const api = fakeApi()
    api.db.jobs.set('e-run-0001', [jobRow({ state })])
    await renderAt('/executions?run=e-run-0001&view=jobs&job=j-0001')
    await onSource('live')
    await waitFor(() => expect(dialog()).toHaveTextContent(said))
  })

  it('does not say of a completed job without steps that it has not run', async () => {
    const api = fakeApi()
    api.db.jobs.set('e-run-0001', [jobRow({ state: 'completed' })])
    await renderAt('/executions?run=e-run-0001&view=jobs&job=j-0001')
    await onSource('live')
    await waitFor(() => expect(dialog()).toHaveTextContent('Steps'))
    expect(dialog()).not.toHaveTextContent('has not run yet')
  })

  it('says what started the run and what each step of a job did', async () => {
    const api = fakeApi()
    Object.assign(api.db.executions.find((e) => e.execution_id === 'e-done-0002')!, {
      triggered_by: 'run_pipeline',
    })
    api.db.jobs.set('e-done-0002', [
      jobRow({
        job_id: 'j-steps',
        execution_id: 'e-done-0002',
        batch_number: 1,
        stats: {
          records_input: 3,
          records_output: 1,
          steps: [{ name: 'drop_odd_ids', mode: 'sync', records_in: 3, records_out: 1, duration_ms: 4.2 }],
          destination_type: 'ApiDestination, KafkaDestination',
          destinations: 2,
        },
      }),
    ])
    const { user } = await renderAt('/executions?run=e-done-0002&view=jobs')
    await onSource('live')
    expect(await screen.findByText(/Chained by a hook/, { selector: 'span' })).toBeInTheDocument()

    await waitFor(() => expect(within(panel()).getAllByRole('row')).toHaveLength(2))
    await user.click(within(panel()).getAllByRole('row')[1])
    const job = await screen.findByRole('dialog')
    expect(job).toHaveTextContent('drop_odd_ids')
    expect(job).toHaveTextContent('3 fetched · 1 sent')
    await user.click(within(job).getByRole('button', { name: /^drop_odd_ids/ }))
    expect(within(job).getByRole('button', { name: /^drop_odd_ids/ })).toHaveTextContent('drop_odd_ids3 → 14 ms')
    expect(job).toHaveTextContent('Runsthe whole batch at once')
    await user.click(within(job).getByRole('button', { name: /^Send to API, Kafka/ }))
    expect(job).toHaveTextContent('To2 destinations')
  })

  it('says when a job\'s records were cut short for the view', async () => {
    const api = fakeApi()
    api.db.jobs.set('e-done-0002', [
      jobRow({ job_id: 'j-push', execution_id: 'e-done-0002', batch_number: 1, job_payload: { source: { type: 'StaticSource', config: {} }, _truncated: { 'source.config.records': 250 } } }),
    ])
    const { user } = await renderAt('/executions?run=e-done-0002&view=jobs')
    await onSource('live')
    await waitFor(() => expect(within(panel()).getAllByRole('row')).toHaveLength(2))
    await user.click(within(panel()).getAllByRole('row')[1])
    const job = await screen.findByRole('dialog')
    await user.click(within(job).getByRole('button', { name: /^Job details/ }))
    expect(job).toHaveTextContent('records250 in the job; the first 20 are shown')
  })

  it('times a run with no started_at from when it was created', async () => {
    fakeApi()
    await renderAt('/executions?run=e-done-0002')
    await onSource('live')
    await waitFor(() => expect(panel()).toHaveTextContent('Took10m')) // created → ended
  })

  it('times the run from when it started, not from when it was created', async () => {
    const api = fakeApi()
    const started = new Date(Date.now() - 25 * 60_000).toISOString().replace('Z', '')
    Object.assign(api.db.executions.find((e) => e.execution_id === 'e-done-0002')!, { started_at: started })
    await renderAt('/executions?run=e-done-0002')
    await onSource('live')
    await waitFor(() => expect(panel()).toHaveTextContent('Took5m')) // waited 5 minutes to plan
  })

  it('says when its jobs could not be read, and reads them again when asked', async () => {
    const api = fakeApi()
    api.db.jobs.set('e-run-0001', [jobRow({ job_id: 'j-1', execution_id: 'e-run-0001' })])
    const heal = api.fail('GET', /^\/executions\/e-run-0001\/jobs$/, 502, { error: 'The manager is unavailable' })
    const { user } = await renderAt('/executions?run=e-run-0001&view=jobs')
    await onSource('live')
    await screen.findByText('The jobs could not be read')
    expect(panel()).toHaveTextContent('The manager is unavailable')
    heal()
    await user.click(screen.getByRole('button', { name: 'Try again' }))
    await waitFor(() => expect(within(panel()).getAllByRole('row').length).toBeGreaterThan(1))
  })

  it('shows no hook for a pipeline that defines none, whatever the row says', async () => {
    const api = fakeApi()
    Object.assign(api.db.executions[1], { hooks_fired_at: '2026-12-01T10:00:00', hooks_finished_at: '2026-12-01T10:00:00' })
    api.db.pipelines[0].end_hooks = []
    const { user } = await renderAt(`/executions?run=${api.db.executions[1].execution_id}`)
    await onSource('live')
    await user.click(await screen.findByRole('tab', { name: /Timeline/ }))
    await waitFor(() => expect(panel()).toHaveTextContent('This pipeline defines no on_execution_* hook.'))
    expect(panel()).not.toHaveTextContent('Hook finished')
  })

  it('names no hook for an end the pipeline has none for', async () => {
    const api = fakeApi()
    const failed = api.db.executions[1]
    Object.assign(failed, { state: 'failed', hooks_fired_at: '2026-12-01T10:00:00', hooks_finished_at: '2026-12-01T10:00:00' })
    api.db.pipelines[0].end_hooks = ['on_execution_complete']
    const { user } = await renderAt(`/executions?run=${failed.execution_id}`)
    await onSource('live')
    await user.click(await screen.findByRole('tab', { name: /Timeline/ }))
    await waitFor(() => expect(panel()).toHaveTextContent('This pipeline defines no on_execution_failed hook.'))
    expect(panel()).not.toHaveTextContent('on_execution_failed fired')
  })

  it.each([
    [['on_execution_complete', 'on_execution_failed'], 'Marked failed. Its on_execution_failed hook will run once.'],
    [['on_execution_complete'], 'Marked failed.'],
  ])('names the hook after a force-fail only when it is defined: %j', async (hooks, said) => {
    const api = fakeApi()
    api.db.pipelines[0].end_hooks = hooks
    const { user } = await renderAt('/executions?run=e-run-0001')
    await onSource('live')
    await screen.findByRole('button', { name: /Pause/ })
    await fromMenu(user, /Force fail/)
    await user.click(within(dialog()).getByRole('button', { name: 'Mark failed' }))
    await toastSays(said)
  })

  it('leaves the question asked meanwhile open when a retry is answered', async () => {
    const api = fakeApi()
    const failed = api.db.executions.find((e) => e.state === 'failed')!
    const { user } = await renderAt(`/executions?run=${failed.execution_id}`)
    await onSource('live')
    let release = () => {}
    const held = new Promise<void>((done) => (release = done))
    const answer = globalThis.fetch
    vi.stubGlobal('fetch', async (...asked: Parameters<typeof fetch>) => {
      if (String(asked[0]).includes('/retry-failed')) await held
      return answer(...asked)
    })
    await user.click(await screen.findByRole('button', { name: /Retry failed jobs/ }))
    await user.click(within(dialog()).getByRole('button', { name: /^Requeue/ }))
    await user.click(within(dialog()).getByRole('button', { name: 'Back' }))
    await fromMenu(user, /Send to DLQ/)
    expect(await screen.findByRole('dialog', { name: 'Send to the DLQ' })).toBeInTheDocument()
    release()
    await toastSays(/requeued/)
    expect(screen.getByRole('dialog', { name: 'Send to the DLQ' })).toBeInTheDocument()
  })

  it('reports what the manager refused', async () => {
    const api = fakeApi()
    api.fail('POST', /\/pause$/, 409, { detail: 'Execution is not running' })
    const { user } = await renderAt('/executions?run=e-run-0001')
    await onSource('live')
    await user.click(await screen.findByRole('button', { name: /Pause/ }))
    await waitFor(() => expect(screen.getByRole('region', { name: 'Notifications' })).not.toBeEmptyDOMElement())
  })

  it('waits for an execution it has not loaded, then says it is missing', async () => {
    fakeApi()
    await renderAt('/executions?run=missing-9999')
    await onSource('live')
    await runOf('Execution')
  })
})

describe('A job on a deployment with telemetry', () => {
  /** The drawer of job `j-1` of a finished run, its trace answers as given. */
  async function openJob(traces: NonNullable<Parameters<typeof history>[0]>['traces'], over = {}) {
    const api = fakeApi()
    api.db.config = { ...api.db.config!, kibana_url: 'https://kibana.example' }
    api.db.history = history({ status: historyStatus({ telemetry: true }), traces })
    api.db.jobs.set('e-done-0002', [jobRow({ job_id: 'j-1', execution_id: 'e-done-0002', batch_number: 1, stats: { records_input: 5 }, ...over })])
    const view = await renderAt('/executions?run=e-done-0002&view=jobs&job=j-1')
    await onSource('live')
    await screen.findByRole('dialog')
    return { ...view, api }
  }
  const steps = () => within(dialog()).getByRole('region', { name: 'Steps' })
  const step = (name: RegExp) => within(steps()).getByRole('button', { name })

  it('puts the trace into its steps, and an earlier attempt\'s when asked', async () => {
    const traces = [
      { trace_id: 'a'.repeat(32), error_type: null },
      { trace_id: 'b'.repeat(32), error_type: 'ConnectionError' },
    ]
    const { user, api } = await openJob({
      'j-1': {
        available: true,
        trace_id: traces[0].trace_id,
        traces,
        truncated: true,
        spans: [span('r', null, 'process_job', 0, 2000), span('f', 'r', 'source.fetch', 100, 0.4, { attributes: { source: 'SqlSource' } }), span('s', 'r', 'destination.send', 500, 1000)],
      },
      [traces[1].trace_id]: {
        available: true,
        trace_id: traces[1].trace_id,
        traces,
        truncated: false,
        spans: [span('r2', null, 'process_job', 0, 10, { failed: true }), span('f2', 'r2', 'source.fetch', 0, 9, { failed: true, attributes: { 'exception.type': 'ConnectionError' } })],
      },
    }, {
      stats: {
        records_input: 5,
        retry_count: 1,
        trace_id: traces[0].trace_id,
        error_history: [{ type: 'ConnectionError', message: 'refused', at: '2026-12-01T09:59:00', trace_id: traces[1].trace_id }],
      },
    })
    await waitFor(() => expect(step(/^Fetch from SQL/)).toHaveTextContent('5<1 ms'))
    expect(step(/^Send/).querySelector('.js-bar')).toHaveStyle({ left: '25%', width: '50%' })
    expect(steps()).toHaveTextContent('Click a step for its details')
    expect(steps()).toHaveTextContent('only its first 3 parts were read')
    expect(within(dialog()).queryByText('refused')).toBeNull()

    await user.click(within(dialog()).getByRole('button', { name: 'Attempt 1' }))
    expect(dialog()).toHaveTextContent('ConnectionErrorrefusedRetried as attempt 2.')
    await waitFor(() => expect(step(/^Fetch/)).toHaveTextContent('Failed here'))
    // The step that failed is open; what never ran is said too.
    expect(step(/^Fetch/)).toHaveAttribute('aria-expanded', 'true')
    expect(steps()).toHaveTextContent('Did not run')
    await user.click(step(/^Fetch/))
    expect(step(/^Fetch/)).toHaveAttribute('aria-expanded', 'false')
    expect(api.sent('GET', /trace$/).at(-1)!.query.trace_id).toBe(traces[1].trace_id)
    expect(within(dialog()).getByRole('button', { name: 'Attempt 2, last' })).toHaveAttribute('aria-pressed', 'false')
  })

  it('never shows an earlier attempt\'s trace as the last one\'s', async () => {
    const trace_id = 'b'.repeat(32)
    await openJob(
      { 'j-1': { available: true, trace_id, traces: [{ trace_id, error_type: 'ConnectionError' }], truncated: false, spans: [span('r', null, 'process_job', 0, 10), span('s', 'r', 'transform lost', 0, 5)] } },
      { stats: { records_input: 5, retry_count: 1, trace_id: 'a'.repeat(32), error_history: [{ type: 'ConnectionError', message: 'refused', trace_id }] } },
    )
    await waitFor(() => expect(steps()).toHaveTextContent('This attempt’s trace was not kept: bars show the order, not the exact start'))
    expect(steps()).not.toHaveTextContent('lost')
  })

  it('opens its logs, filtered by execution and job, or the whole execution\'s; no made-up log is shown', async () => {
    const { user } = await openJob({ 'j-1': { available: false, reason: "this job's trace was not kept (sampling)", traces: [] } })
    const link = within(dialog()).getByRole('link', { name: 'View logs' })
    expect(link.getAttribute('href')).toMatch(/^https:\/\/kibana\.example\/app\/discover#/)
    expect(decodeURIComponent(link.getAttribute('href')!)).toContain('execution_id:"e-done-0002" and job_id:"j-1"')
    await user.click(within(dialog()).getByRole('button', { name: 'Choose which logs' }))
    const whole = decodeURIComponent((await screen.findByRole('menuitem', { name: /The whole execution/ })).getAttribute('href')!)
    expect(whole).toContain('execution_id:"e-done-0002"')
    expect(whole).not.toContain('job_id')
    await user.keyboard('{Escape}')
    await waitFor(() => expect(screen.queryByRole('menuitem', { name: /The whole execution/ })).toBeNull())
    expect(within(dialog()).queryByText('Worker log')).toBeNull()
  })

  it('says when the trace could not be read', async () => {
    await openJob({})
    await waitFor(() => expect(steps()).toHaveTextContent('The trace could not be read (Job not found)'))
  })
})

describe('A run Postgres no longer holds', () => {
  it('is shown from history: what ended how, and its jobs by page and outcome', async () => {
    const api = fakeApi()
    api.db.history = history({ runs: { 'e-hist-1': purgedRun() } })
    const { user } = await renderAt('/executions?run=e-hist-1')
    await onSource('live')
    await runOf('orders_sync')
    expect(screen.getByRole('note')).toHaveTextContent('Shown from history. Postgres no longer holds this run')
    expect(screen.getByText('1 of 30 jobs failed')).toBeInTheDocument()
    // No action changes a run Postgres does not hold.
    expect(screen.queryByRole('button', { name: /Retry|Cancel|Pause/ })).toBeNull()
    expect(panel()).toHaveTextContent('completed 29failed 1')
    expect(panel()).toHaveTextContent('Failed attempts2, retried ones too')
    expect(panel()).toHaveTextContent('A job took420 ms (median)')
    expect(panel()).toHaveTextContent('Skipped records7')
    expect(panel()).toHaveTextContent('Records in1,500')
    expect(panel()).toHaveTextContent('Records out1,450')
    await user.click(tab(/Jobs/))

    const jobs = () => within(screen.getByRole('region', { name: 'Jobs' })).getAllByRole('row').slice(1)
    await waitFor(() => expect(jobs()).toHaveLength(25))
    expect(jobs()[0]).toHaveTextContent('DestinationError')
    expect(jobs()[0]).toHaveTextContent('retry 1')
    await user.click(screen.getByRole('button', { name: 'Older' }))
    await waitFor(() => expect(jobs()).toHaveLength(5))
    expect(screen.getByRole('button', { name: 'Older' })).toBeDisabled()
    await user.click(screen.getByRole('button', { name: 'Newer' }))
    await waitFor(() => expect(jobs()).toHaveLength(25))

    await pick(user, screen.getByRole('combobox', { name: 'Outcome' }), 'failed')
    await waitFor(() => expect(jobs()).toHaveLength(1))
    expect(api.sent('GET', /^\/analytics\/executions\/e-hist-1\/jobs$/).at(-1)!.query).toMatchObject({ outcome: 'failed', limit: '25' })
    await pick(user, screen.getByRole('combobox', { name: 'Outcome' }), 'cancelled')
    await screen.findByText('No cancelled job in the history of this run.')
  })

  it('says why a job was cancelled, in its row and its panel', async () => {
    const api = fakeApi()
    const run = purgedRun()
    const reason = 'The execution ended while this job waited for its record rate limit'
    run.jobs = [{ ...run.jobs[0], job_id: 'j-hist-00', outcome: 'cancelled', error_type: null, error_message: reason }]
    api.db.history = history({ runs: { 'e-hist-1': run }, attempts: { 'j-hist-00': [historyAttempt({ job_id: 'j-hist-00', outcome: 'cancelled', error_message: reason })] } })
    const { user } = await renderAt('/executions?run=e-hist-1&view=jobs')
    await onSource('live')
    await screen.findByText(reason)
    await user.click(screen.getByRole('button', { name: /^Open job/ }))
    await waitFor(() => expect(dialog().querySelector('.job-outcome')).toHaveTextContent(reason))
  })

  it('says that a run had no jobs', async () => {
    const api = fakeApi()
    const run = purgedRun()
    run.jobs = []
    run.detail = {
      ...run.detail,
      execution: { ...run.detail.execution, state: 'completed', total_jobs: 0, jobs_completed: 0, jobs_failed: 0, error_message: null },
      jobs_by_outcome: {},
    }
    api.db.history = history({ runs: { 'e-hist-1': run } })
    await renderAt('/executions?run=e-hist-1')
    await onSource('live')
    expect(await screen.findByText('This run has no jobs.')).toBeInTheDocument()
    expect(screen.getByText('none created')).toBeInTheDocument()
  })

  it('counts the jobs of a failed plan, and calls none that never ran the slowest', async () => {
    const api = fakeApi()
    const run = purgedRun()
    run.detail = {
      ...run.detail,
      execution: { ...run.detail.execution, total_jobs: 0, jobs_completed: 0, jobs_failed: 0 },
      jobs_by_outcome: { cancelled: 2000 },
      durations: { min_ms: null, p50_ms: null, p90_ms: null, p99_ms: null, max_ms: null },
      slowest_jobs: [{ job_id: 'j-hist-07', outcome: 'cancelled', duration_ms: 0, records_output: 0, completed_at: `${ago(9)}Z` }],
    }
    api.db.history = history({ runs: { 'e-hist-1': run } })
    await renderAt('/executions?run=e-hist-1')
    await onSource('live')
    await runOf('orders_sync')
    expect(panel()).toHaveTextContent('2,000 in all')
    expect(panel()).toHaveTextContent('No job finished')
    expect(panel()).not.toHaveTextContent('Slowest job')
  })

  it('is not found when the history does not hold it either', async () => {
    const api = fakeApi()
    api.db.history = history()
    await renderAt('/executions?run=nope-000')
    await onSource('live')
    await runOf('Execution')
    expect(await screen.findByText(/^Neither Postgres nor the history holds it/)).toBeInTheDocument()
    expect(screen.getByText('No execution nope-000')).toBeInTheDocument()
  })

  it('opens a job: each attempt with its errors and steps, and the trace', async () => {
    const api = fakeApi()
    const at = (minutes: number) => new Date(Date.UTC(2026, 11, 19, 12, minutes)).toISOString()
    const kept = 'c'.repeat(32)
    api.db.history = history({
      status: historyStatus({ telemetry: true }),
      runs: { 'e-hist-1': purgedRun() },
      attempts: {
        'j-hist-00': [
          historyAttempt({
            job_id: 'j-hist-00',
            outcome: 'skipped',
            skip_reason: 'nothing new',
            completed_at: at(9),
            trace_id: 'd'.repeat(32),
            started_pipelines: { enrich_users: 2 },
            steps: [
              { index: 0, name: 'stamp', mode: 'per_record', concurrency: 16, duration_ms: 12, records_in: 50, records_out: 47, records_skipped: 3, skip_reasons: { 'no email': 3 } },
              { index: 1, name: 'add_tax', mode: 'sync', concurrency: null, duration_ms: 2, records_in: 47, records_out: 46, records_skipped: 1, skip_reasons: { 'no email': 1 } },
            ],
          }),
          historyAttempt({
            job_id: 'j-hist-00',
            outcome: 'failed',
            completed_at: at(1),
            trace_id: kept,
            error_type: 'DestinationError',
            error_message: 'HTTP 503 Service Unavailable',
            error_traceback: 'Traceback (most recent call last): send',
            error_history: [{ type: 'ConnectionError', message: 'refused', at: at(0), trace_id: null }],
            step_retries: { 'destination:ApiDestination': 2 },
          }),
        ],
      },
      traces: {
        'j-hist-00': {
          available: true,
          trace_id: kept,
          traces: [{ trace_id: kept, error_type: 'DestinationError' }],
          truncated: false,
          spans: [span('r', null, 'process_job', 0, 2000), span('s', 'r', 'destination.send', 500, 1000)],
        },
      },
    })
    const { user, router } = await renderAt('/executions?run=e-hist-1&view=jobs')
    await onSource('live')
    await user.click((await screen.findAllByRole('button', { name: /^Open job/ }))[0])
    expect(router.state.location.search).toBe('?run=e-hist-1&view=jobs&job=j-hist-00')

    await waitFor(() => expect(dialog()).toHaveTextContent('nothing new'))
    expect(dialog()).toHaveTextContent('Completed')
    expect(dialog()).toHaveTextContent('stamp')
    expect(dialog()).toHaveTextContent('enrich_users2 runs')
    // Not kept by the history: the batch, the slice and the message.
    await user.click(within(dialog()).getByRole('button', { name: /^Job details/ }))
    expect(dialog()).toHaveTextContent('Claims')
    expect(dialog()).not.toHaveTextContent('Batch')
    expect(within(dialog()).queryByRole('button', { name: /^Job message/ })).toBeNull()
    expect(dialog()).not.toHaveTextContent('Source slice')
    expect(dialog()).not.toHaveTextContent('reflow.jobs')
    expect(api.sent('GET', /^\/analytics\/jobs\/j-hist-00$/)[0].query).toEqual({ execution_id: 'e-hist-1' })
    const steps = () => within(dialog()).getByRole('region', { name: 'Steps' })
    await waitFor(() => expect(steps()).toHaveTextContent('This attempt’s trace was not kept'))
    expect(steps()).toHaveTextContent('3 skipped')

    // The run before "Retry failed jobs" had failed twice itself.
    const attempts = within(within(dialog()).getByRole('group', { name: 'Attempts of this job' }))
    expect(attempts.getAllByRole('button').map((b) => b.textContent)).toEqual(['Attempt 3, last', 'Attempt 2', 'Attempt 1'])
    await user.click(attempts.getByRole('button', { name: 'Attempt 1' }))
    expect(dialog()).toHaveTextContent('ConnectionErrorrefusedRetried as attempt 2.')
    expect(steps()).toHaveTextContent('this one’s is not available')

    await user.click(attempts.getByRole('button', { name: 'Attempt 2' }))
    expect(dialog()).toHaveTextContent('HTTP 503 Service Unavailable')
    await user.click(within(dialog()).getByRole('button', { name: 'Traceback' }))
    expect(dialog()).toHaveTextContent('Traceback (most recent call last): send')
    await waitFor(() => expect(steps()).toHaveTextContent('Send'))

    await user.click(within(dialog()).getByRole('button', { name: 'Close' }))
    await waitFor(() => expect(router.state.location.search).toBe('?run=e-hist-1&view=jobs'))
  })

  it('says so when a job is not in the history', async () => {
    const api = fakeApi()
    api.db.history = history({ runs: { 'e-hist-1': purgedRun() } })
    await renderAt('/executions?run=e-hist-1&job=j-gone')
    await onSource('live')
    await waitFor(() => expect(dialog()).toHaveTextContent('Job not in the history'))
  })

  it('says so when its jobs cannot be read', async () => {
    const api = fakeApi()
    api.db.history = history({ runs: { 'e-hist-1': purgedRun() } })
    api.fail('GET', /^\/analytics\/executions\/e-hist-1\/jobs$/, 503, { detail: 'ClickHouse did not answer' })
    await renderAt('/executions?run=e-hist-1&view=jobs')
    await onSource('live')
    await screen.findByText('The jobs could not be read')
  })
})

describe('the panel of a job of this deployment', () => {
  const openJob = async (row: Parameters<typeof jobRow>[0]) => {
    const api = fakeApi()
    api.db.jobs.set('e-run-0001', [jobRow(row)])
    const view = await renderAt('/executions?run=e-run-0001&view=jobs&job=j-0001')
    await onSource('live')
    const drawer = await runOf(/^Job /)
    return { ...view, drawer }
  }

  it('prints the stats as the row has them', async () => {
    const stats = { records_input: 5, records_output: 5, throughput_records_per_second: 12.5, trace_kept: false, success: true }
    const { user, drawer } = await openJob({ stats })
    await user.click(within(drawer).getByRole('button', { name: /^Raw stats/ }))
    expect(JSON.parse(drawer.querySelector('pre')!.textContent!)).toEqual(stats)
  })

  it('says by the state that an optional destination failed', async () => {
    const { drawer } = await openJob({ stats: { records_input: 5, records_output: 5, destinations: 2, destinations_failed_optional: 1 } })
    expect(drawer).toHaveTextContent('Completed')
    expect(drawer.querySelector('.job-outcome')).toHaveTextContent('1 of 2 destinations failed. An optional destination does not fail the job.')
  })

  it('says why a cancelled job stopped, and not as an error', async () => {
    const reason = 'The execution ended while this job waited for its record rate limit; the rest of its records were not sent'
    const { drawer } = await openJob({ state: 'cancelled', error_message: reason, stats: { records_input: 60, records_output: 10 } })
    expect(drawer.querySelector('.job-outcome')).toHaveTextContent(`the rest not sent${reason}`)
    expect(drawer.querySelector('.job-error')).toBeNull()
    const row = document.querySelector('[role=tabpanel] tbody tr')!
    expect(row).toHaveTextContent(reason)
    expect(row.querySelector('.text-fail')).toBeNull()
  })

  it('says that a cancelled job never ran, and gives it no time', async () => {
    const { drawer } = await openJob({ state: 'cancelled', attempts: 0, stats: null })
    expect(drawer).toHaveTextContent('Cancelled before it ran.')
    expect(drawer.querySelector('.job-outcome strong')).toBeNull()
    expect(within(drawer).queryByRole('button', { name: /^Raw stats/ })).toBeNull()
    expect(document.querySelector('[role=tabpanel] tbody tr')).toHaveTextContent('Cancelled——')
  })
})
