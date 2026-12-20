import { screen, waitFor, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { EXECUTIONS } from '../../src/api/mockData'
import { fakeApi, jobRow, noApi } from './fakeApi'
import { onSource, renderAt, titled, toastSays } from './render'

const at = (i: number) => `/executions/${EXECUTIONS[i].execution_id}`
const tab = (name: RegExp | string) => screen.getByRole('tab', { name })
const panel = () => screen.getByRole('tabpanel')
const dialog = () => screen.getByRole('dialog')

describe('An execution on the mock', () => {
  it('pauses a running run and resumes a paused one', async () => {
    noApi()
    const { user } = await renderAt(at(1))
    await onSource('mock')
    await titled(`customer_sync ${EXECUTIONS[1].execution_id.slice(0, 8)}`)
    expect(screen.getByText('Started by a schedule')).toBeInTheDocument()
    expect(screen.getByText('Distributed (Kafka + workers)')).toBeInTheDocument()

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
    await user.click(screen.getByRole('button', { name: /Cancel execution/ }))
    expect(dialog()).toHaveTextContent('Cancel this execution?')
    await user.click(within(dialog()).getByRole('button', { name: 'Keep running' }))
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: /Cancel execution/ }))
    await user.click(within(dialog()).getByRole('button', { name: 'Cancel execution' }))
    await toastSays(/^Cancelled\. .* jobs that had not started were cancelled\./)
    await waitFor(() => expect(screen.queryByRole('button', { name: /Cancel execution/ })).not.toBeInTheDocument())
  })

  it('force-fails with a message', async () => {
    noApi()
    const { user } = await renderAt(at(5))
    await onSource('mock')
    await user.click(screen.getByRole('button', { name: /Force fail/ }))
    await user.click(within(dialog()).getByRole('button', { name: 'Back' }))
    await user.click(screen.getByRole('button', { name: /Force fail/ }))
    await user.type(screen.getByLabelText('Error message'), 'stuck')
    await user.click(within(dialog()).getByRole('button', { name: 'Mark failed' }))
    await toastSays('Marked failed. Its on_execution_failed hook will run once.')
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
    await user.selectOptions(within(dialog()).getByRole('combobox'), '')
    await user.click(within(dialog()).getByRole('button', { name: /Requeue all failed jobs/ }))
    await toastSays(/jobs requeued\. The execution is running again\./)
  })

  it('opens a sample job and lists the failed jobs from the errors tab', async () => {
    noApi()
    const { user, router } = await renderAt(`${at(9)}?tab=errors`)
    await onSource('mock')
    await waitFor(() => expect(within(panel()).getAllByRole('button', { name: /Open a sample job/ }).length).toBeGreaterThan(0))
    await user.click(within(panel()).getAllByRole('button', { name: /Open a sample job/ })[0])
    expect(router.state.location.search).toMatch(/job=/)
    await user.click(screen.getByRole('button', { name: 'Close' }))
    expect(router.state.location.search).not.toMatch(/job=/)

    await user.click(within(panel()).getAllByRole('button', { name: 'List failed jobs' })[0])
    expect(router.state.location.search).toContain('jobs=failed')
    expect(tab(/Jobs/)).toHaveAttribute('aria-selected', 'true')
  })

  it('pages the jobs, filters them by state and opens one', async () => {
    noApi()
    const { user, router } = await renderAt(at(1))
    await onSource('mock')
    await waitFor(() => expect(within(panel()).getAllByRole('row').length).toBeGreaterThan(1))
    await user.click(within(panel()).getByRole('button', { name: 'Next page' }))
    expect(router.state.location.search).toContain('jp=2')
    await user.click(within(panel()).getByRole('button', { name: 'Previous page' }))

    await user.click(within(screen.getByRole('group', { name: 'Job state' })).getByRole('button', { name: /Failed/ }))
    expect(router.state.location.search).toContain('jobs=failed')
    await user.click(within(screen.getByRole('group', { name: 'Filter jobs by state' })).getByRole('button', { name: /Completed/ }))
    expect(router.state.location.search).toContain('jobs=completed')
    await user.click(within(screen.getByRole('group', { name: 'Job state' })).getByRole('button', { name: /All/ }))

    await waitFor(() => expect(within(panel()).getAllByRole('row').length).toBeGreaterThan(1))
    await user.click(within(panel()).getAllByRole('row')[1])
    const drawer = await screen.findByRole('dialog')
    expect(drawer).toHaveTextContent('Source slice')
    expect(drawer).toHaveTextContent('Raw stats')
  })

  it('shows an empty state for a job state with no jobs', async () => {
    noApi()
    await renderAt(`${at(5)}?jobs=failed`)
    await onSource('mock')
    await waitFor(() => expect(panel()).toHaveTextContent(/No jobs planned yet|No failed jobs/))
  })

  it('shows the children, the parent, the parameters and the hooks', async () => {
    noApi()
    const { user } = await renderAt(at(0))
    await onSource('mock')
    await user.click(tab(/Child pipelines/))
    await waitFor(() => expect(panel()).toHaveTextContent('This execution · depth 0'))
    expect(panel()).toHaveTextContent('records pushed')

    await user.click(tab('Parameters'))
    expect(panel()).toHaveTextContent('Runtime parameters')
    expect(panel()).toHaveTextContent('In-flight window')

    await user.click(tab('Hooks & timeline'))
    expect(panel()).toHaveTextContent('Hooks run once, when the execution ends.')
    expect(panel()).toHaveTextContent('Execution created (POST /run)')
  })

  it('links a child run to its parent', async () => {
    noApi()
    const { user } = await renderAt(`${at(3)}?tab=lineage`)
    await onSource('mock')
    expect(screen.getByText('depth 1')).toBeInTheDocument()
    expect(screen.getByText(/Started by a job of/)).toBeInTheDocument()
    await waitFor(() => expect(panel()).toHaveTextContent('Parent · depth 0'))
    await user.click(within(panel()).getByRole('link', { name: 'returns_backfill' }))
    await titled(`returns_backfill ${EXECUTIONS[0].execution_id.slice(0, 8)}`)
  })

  it('says a run without children has none, and shows a failed hook', async () => {
    noApi()
    const { user } = await renderAt(`${at(15)}?tab=lineage`)
    await onSource('mock')
    await waitFor(() => expect(panel()).toHaveTextContent('No child pipelines'))
    expect(tab(/Hooks/)).toHaveTextContent('!')
    await user.click(tab(/Hooks/))
    expect(panel()).toHaveTextContent('Hook failed: on_execution_failed raised ConnectError')
  })

  it('offers to run a plan that crashed again', async () => {
    noApi()
    await renderAt(at(21))
    await onSource('mock')
    expect(screen.getByText(/a plan cannot be continued/)).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'Run again with the same params' })).toHaveAttribute(
      'href',
      `/pipelines/returns_backfill/run?from=${EXECUTIONS[21].execution_id}`,
    )
  })

  it('shows a cancelled run as a warning and a finished one with no hook', async () => {
    noApi()
    const { user } = await renderAt(at(13))
    await onSource('mock')
    expect(screen.getByText('Cancelled.')).toBeInTheDocument()
    await user.click(tab(/Hooks/))
    await waitFor(() => expect(panel()).toHaveTextContent('This pipeline defines no on_execution_* hook.'))
  })

  it('says an unknown execution is not found', async () => {
    noApi()
    const { user, router } = await renderAt('/executions/nope-0000')
    await onSource('mock')
    await titled('Execution not found')
    expect(screen.getByText('No execution nope-000')).toBeInTheDocument()
    await user.click(screen.getByRole('link', { name: 'Back to executions' }))
    expect(router.state.location.pathname).toBe('/executions')
  })
})

describe('An execution on the API', () => {
  it('reads its stats, jobs and errors, and acts on it', async () => {
    const api = fakeApi()
    api.db.jobs.set('e-done-0002', [
      jobRow({ job_id: 'j-ok', execution_id: 'e-done-0002', batch_number: 1, stats: { records_input: 5, records_output: 5 } }),
      jobRow({ job_id: 'j-bad', execution_id: 'e-done-0002', state: 'failed', batch_number: 1, error_message: 'httpx.ConnectError: refused' }),
    ])
    const { user } = await renderAt('/executions/e-done-0002?tab=errors')
    await onSource('live')
    await titled('orders_sync e-done-0')
    expect(screen.getByText('Local (in-process)')).toBeInTheDocument()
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
    const { user } = await renderAt('/executions/e-done-0002?tab=jobs')
    await onSource('live')
    expect(await screen.findByText(/Chained by a hook/)).toBeInTheDocument()

    await waitFor(() => expect(within(panel()).getAllByRole('row')).toHaveLength(2))
    await user.click(within(panel()).getAllByRole('row')[1])
    const job = await screen.findByRole('dialog')
    expect(job).toHaveTextContent('drop_odd_ids')
    expect(job).toHaveTextContent('batch · 3 in → 1 out')
    expect(job).toHaveTextContent('Sent to ApiDestination, KafkaDestination · 2 destinations')
  })

  it('says when a job\'s records were cut short for the view', async () => {
    const api = fakeApi()
    api.db.jobs.set('e-done-0002', [
      jobRow({ job_id: 'j-push', execution_id: 'e-done-0002', batch_number: 1, job_payload: { source: { type: 'StaticSource', config: {} }, _truncated: { 'source.config.records': 250 } } }),
    ])
    const { user } = await renderAt('/executions/e-done-0002?tab=jobs')
    await onSource('live')
    await waitFor(() => expect(within(panel()).getAllByRole('row')).toHaveLength(2))
    await user.click(within(panel()).getAllByRole('row')[1])
    expect(await screen.findByRole('dialog')).toHaveTextContent('records250 in the job; the first 20 are shown')
  })

  it('times a run with no started_at from when it was created', async () => {
    fakeApi()
    await renderAt('/executions/e-done-0002')
    await onSource('live')
    expect(await screen.findByText(/Took 10m/)).toBeInTheDocument() // created → ended
  })

  it('times the run from when it started, not from when it was created', async () => {
    const api = fakeApi()
    const started = new Date(Date.now() - 25 * 60_000).toISOString().replace('Z', '')
    Object.assign(api.db.executions.find((e) => e.execution_id === 'e-done-0002')!, { started_at: started })
    await renderAt('/executions/e-done-0002')
    await onSource('live')
    expect(await screen.findByText(/Took 5m/)).toBeInTheDocument() // waited 5 minutes to plan
  })

  it('reports what the manager refused', async () => {
    const api = fakeApi()
    api.fail('POST', /\/pause$/, 409, { detail: 'Execution is not running' })
    const { user } = await renderAt('/executions/e-run-0001')
    await onSource('live')
    await user.click(await screen.findByRole('button', { name: /Pause/ }))
    await waitFor(() => expect(screen.getByRole('status')).not.toBeEmptyDOMElement())
  })

  it('waits for an execution it has not loaded, then says it is missing', async () => {
    fakeApi()
    await renderAt('/executions/missing-9999')
    await onSource('live')
    await titled('Execution not found')
  })
})
