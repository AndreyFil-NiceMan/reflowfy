import { act, screen, waitFor } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { PIPELINES } from '../../src/api/mockData'
import { ago, execution, fakeApi, history, noApi, pipelineHistory } from './fakeApi'
import { onSource, renderAt, titled } from './render'

const folders = () => screen.getAllByRole('heading', { level: 2 }).map((h) => h.textContent)

describe('Pipelines on the mock', () => {
  it('groups them by folder and filters by text and kind', async () => {
    noApi()
    const { user } = await renderAt('/pipelines')
    await onSource('mock')
    await titled('Pipelines')
    expect(screen.getByText(`${PIPELINES.length} pipelines in 5 folders`)).toBeInTheDocument()
    expect(folders()).toEqual(['crm/', 'finance/', 'ops/', 'orders/', 'search/'])
    expect(screen.getAllByText('On demand').length).toBeGreaterThan(0)
    expect(screen.getAllByText('Paused').length).toBeGreaterThan(0)
    expect(screen.getByText('+1')).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: 'Push' }))
    expect(folders()).toEqual(['crm/', 'orders/'])
    expect(screen.getAllByText('1 pipeline')).toHaveLength(2)
    await user.click(screen.getByRole('button', { name: 'Pull' }))
    expect(screen.queryByText('order_enrichment')).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Scheduled' }))
    expect(screen.queryByText('returns_backfill')).not.toBeInTheDocument()

    await user.type(screen.getByRole('textbox', { name: 'Filter pipelines' }), 'nothing-like-this')
    expect(screen.getByText('No pipeline matches')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Clear filters' }))
    expect(folders()).toHaveLength(5)

    await user.type(screen.getByRole('textbox', { name: 'Filter pipelines' }), 'kafka')
    await waitFor(() => expect(screen.queryByText('customer_sync')).not.toBeInTheDocument())
  })

  it('links to a pipeline, its run form and its last run', async () => {
    noApi()
    const { user, router } = await renderAt('/pipelines')
    await onSource('mock')
    await user.click(screen.getAllByRole('link', { name: 'Details' })[0])
    expect(router.state.location.pathname).toMatch(/^\/pipelines\/[a-z_]+$/)
    await router.navigate('/pipelines')
    await user.click(screen.getAllByRole('link', { name: /Run/ }).find((a) => a.getAttribute('href')?.endsWith('/run'))!)
    expect(router.state.location.pathname).toMatch(/\/run$/)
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
    expect(screen.getAllByText('Never run')).toHaveLength(1)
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
    await waitFor(() => expect(screen.getByText('enrich_users').closest('.pipe-row')).toHaveTextContent('Failed'))
    expect(screen.queryByText('Never run')).not.toBeInTheDocument()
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
  const row = (name: string) => screen.getByText(name).closest('.pipe-row') as HTMLElement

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
    await waitFor(() => expect(row('orders_sync')).toHaveTextContent('Succeeded · 7 days99.9%p95 2s'))
    expect(row('orders_sync').querySelector('[title="999 of 1,000 runs completed"]')).toHaveClass('fail-text')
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
    expect(screen.queryByText(/^Succeeded/)).toBeNull()
  })
})
