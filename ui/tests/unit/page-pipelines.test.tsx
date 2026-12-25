import { act, screen, waitFor, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { PIPELINES } from '../../src/api/mockData'
import { ago, execution, fakeApi, history, noApi, pipelineHistory } from './fakeApi'
import { onSource, pick, renderAt, titled } from './render'

const folders = () => screen.getAllByRole('button', { name: /\/, \d+ pipelines?$/ }).map((b) => b.getAttribute('aria-label')!.split(',')[0])
const row = (name: string) => screen.getByRole('link', { name }).closest('tr')!
const state = (name: RegExp) => within(screen.getByRole('group', { name: 'State' })).getByRole('button', { name })

describe('Pipelines on the mock', () => {
  it('groups them by folder and filters by state, source, destination and text', async () => {
    noApi()
    const { user } = await renderAt('/pipelines')
    await onSource('mock')
    await titled('Pipelines')
    expect(screen.getByText(`${PIPELINES.length} in 5 folders`)).toBeInTheDocument()
    expect(folders()).toEqual(['crm/', 'finance/', 'ops/', 'orders/', 'search/'])
    expect(screen.getAllByText('On demand').length).toBeGreaterThan(0)
    expect(row('customer_sync')).toHaveTextContent('1 of 2 paused')

    // From and to: only icons, named when pointed at.
    const from = within(row('customer_sync')).getByRole('img', { name: 'PostgreSQL' })
    expect(within(row('customer_sync')).getByRole('img', { name: 'HTTP API' })).toBeInTheDocument()
    expect(screen.queryByText('PostgreSQL')).not.toBeInTheDocument()
    await user.hover(from)
    expect(await screen.findByText('PostgreSQL')).toBeInTheDocument()
    await user.unhover(from)

    // Failing: jobs of its last run failed, also while that run goes on.
    expect(state(/^Failing/)).toHaveTextContent('Failing2')
    await user.click(state(/^Failing/))
    expect(folders()).toEqual(['crm/', 'orders/'])
    expect(row('customer_sync')).toHaveTextContent(/Running.*jobs failed/)
    expect(screen.queryByText('contact_dedup')).not.toBeInTheDocument()
    await user.click(state(/^Schedule paused/))
    expect(folders()).toEqual(['crm/'])
    await user.click(state(/^All/))

    await pick(user, screen.getByRole('combobox', { name: 'Source' }), 'push')
    expect(folders()).toEqual(['crm/', 'orders/'])
    await pick(user, screen.getByRole('combobox', { name: 'Destination' }), 'pipeline')
    expect(folders()).toEqual(['crm/'])
    expect(state(/^All/)).toHaveTextContent('All1')
    await user.click(screen.getByRole('button', { name: 'Clear filters' }))
    expect(folders()).toHaveLength(5)

    await user.type(screen.getByRole('textbox', { name: 'Filter pipelines' }), 'nothing-like-this')
    expect(screen.getByText('No pipeline matches')).toBeInTheDocument()
    await user.click(screen.getAllByRole('button', { name: 'Clear filters' })[1])
    await user.type(screen.getByRole('textbox', { name: 'Filter pipelines' }), 'kafka')
    await waitFor(() => expect(screen.queryByText('customer_sync')).not.toBeInTheDocument())
  })

  it('closes folders, says what is wrong in a closed one, and remembers it', async () => {
    noApi()
    const { user, unmount } = await renderAt('/pipelines')
    await onSource('mock')
    await user.click(screen.getByRole('button', { name: 'crm/, 2 pipelines' }))
    expect(screen.queryByText('customer_sync')).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'crm/, 2 pipelines' }).closest('tr')).toHaveTextContent('1 failing1 running')

    // A filter finds what is in a closed folder too.
    await user.type(screen.getByRole('textbox', { name: 'Filter pipelines' }), 'customer')
    expect(row('customer_sync')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Clear filters' }))
    expect(screen.queryByText('customer_sync')).not.toBeInTheDocument()

    unmount()
    await renderAt('/pipelines')
    await onSource('mock')
    expect(screen.queryByText('customer_sync')).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Close all folders' }))
    expect(screen.queryByText('orders_to_kafka')).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Open all folders' }))
    expect(row('customer_sync')).toBeInTheDocument()
  })

  it('opens a pipeline in a panel over the list, which stays as it was', async () => {
    noApi()
    const { user, router } = await renderAt('/pipelines')
    await onSource('mock')
    await user.type(screen.getByRole('textbox', { name: 'Filter pipelines' }), 'orders')
    await user.click(screen.getByText('orders_to_kafka'))
    expect(router.state.location.pathname).toBe('/pipelines/orders_to_kafka')
    const panel = await screen.findByRole('dialog', { name: 'orders_to_kafka' })
    await titled('orders_to_kafka')
    await user.click(within(panel).getByRole('button', { name: 'Close' }))
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
    expect(router.state.location.pathname).toBe('/pipelines')
    expect(screen.getByRole('textbox', { name: 'Filter pipelines' })).toHaveValue('orders')

    await user.click(within(row('orders_to_kafka')).getAllByRole('cell')[1])
    expect(router.state.location.pathname).toBe('/pipelines/orders_to_kafka')
    await act(async () => router.navigate('/pipelines'))
    await user.click(await screen.findByRole('link', { name: 'Run orders_to_kafka' }))
    expect(router.state.location.pathname).toBe('/pipelines/orders_to_kafka/run')
    // The list stays as it was under the panel that runs it.
    await user.click(within(await screen.findByRole('dialog', { name: 'Run orders_to_kafka' })).getByRole('button', { name: 'Close' }))
    expect(router.state.location.pathname).toBe('/pipelines')
    expect(screen.getByRole('textbox', { name: 'Filter pipelines', hidden: true })).toHaveValue('orders')
  })
})

describe('Pipelines on the API', () => {
  it('lists what the API registered, never run here', async () => {
    const api = fakeApi()
    api.db.executions = api.db.executions.filter((e) => e.pipeline_name !== 'enrich_users')
    await renderAt('/pipelines')
    await onSource('live')
    await screen.findByText('orders_sync')
    expect(screen.getByText('enrich_users')).toBeInTheDocument()
    expect(row('enrich_users')).toHaveTextContent('Never run')
    expect(row('orders_sync')).not.toHaveTextContent('Never run')
  })
})

describe('Pipelines and what the list in hand leaves out', () => {
  it('finds the last run of a pipeline behind 230 newer ones', async () => {
    const api = fakeApi()
    api.db.executions = [
      ...Array.from({ length: 230 }, (_, i) => execution({ execution_id: `e-busy-${i}`, state: 'completed', created_at: ago(i / 10) })),
      execution({ execution_id: 'e-daily', pipeline_name: 'enrich_users', state: 'failed', created_at: ago(600) }),
    ]
    await renderAt('/pipelines')
    await onSource('live')
    await waitFor(() => expect(row('enrich_users')).toHaveTextContent('Failed'))
    expect(row('enrich_users')).not.toHaveTextContent('Never run')
  })

  it('shows what of the project did not load, in the list and on the page of a missing one', async () => {
    const api = fakeApi()
    api.db.problems = ["pipelines/broken.py: ModuleNotFoundError: No module named 'pandaz'", 'pipelines/b.py: two pipelines are named orders']
    const { router, user } = await renderAt('/pipelines')
    await onSource('live')
    const said = await screen.findByText(/No module named 'pandaz'/)
    expect(said.closest('[role=alert]')).toHaveTextContent('2 problems in the project’s files.')
    await user.type(screen.getByLabelText('Filter pipelines'), 'broken')
    expect(screen.getByText(/see the errors above/)).toBeInTheDocument()

    await act(async () => router.navigate('/pipelines/broken'))
    expect(await screen.findByText('It may be in one of the files that did not load.')).toBeInTheDocument()

    api.db.problems = api.db.problems.slice(0, 1)
    await act(async () => router.navigate('/pipelines'))
    expect(await screen.findByText(/2 problems|One problem/)).toBeInTheDocument()
  })
})

describe('Pipelines with history', () => {
  it('shows how each one went over 7 days, from one read', async () => {
    const api = fakeApi()
    api.db.history = history({
      pipelines: [
        pipelineHistory('orders_sync', { runs: 1000, runs_by_state: { completed: 999, failed: 1 }, success_rate: 0.9996, job_p95_ms: 2000 }),
        // Jobs of a run still going: no finished run to rate.
        pipelineHistory('enrich_users', { runs: 0, runs_by_state: {}, success_rate: null, job_p95_ms: 20 }),
      ],
    })
    await renderAt('/pipelines')
    await onSource('live')
    // Rounded down: 100% would say that no run failed.
    await waitFor(() => expect(row('orders_sync')).toHaveTextContent('99.9%'))
    expect(within(row('orders_sync')).getByTitle('999 of 1,000 runs completed')).toBeInTheDocument()
    expect(row('enrich_users')).toHaveTextContent('No finished run')
    const reads = api.sent('GET', /^\/analytics\/pipelines$/)
    expect(reads).toHaveLength(1)
    expect(Math.round((Date.now() - Date.parse(reads[0].query.from)) / 86_400_000)).toBe(7)
  })

  it('says so when the rates cannot be read, and keeps the list', async () => {
    const api = fakeApi()
    api.db.history = history()
    api.fail('GET', /^\/analytics\/pipelines$/, 503, { detail: 'ClickHouse did not answer' })
    await renderAt('/pipelines')
    await onSource('live')
    expect(await screen.findByRole('alert')).toHaveTextContent('Success rates could not be read: ClickHouse did not answer')
    expect(row('orders_sync')).toHaveTextContent('Not read')
  })

  it('has no such column without history', async () => {
    fakeApi()
    await renderAt('/pipelines')
    await onSource('live')
    await screen.findByText('orders_sync')
    expect(screen.queryByText(/^Success/)).toBeNull()
  })
})
