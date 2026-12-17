import { screen, waitFor, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { PIPELINES } from '../../src/api/mockData'
import { fakeApi, noApi } from './fakeApi'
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

  it('asks which pipeline to run with ?run=1', async () => {
    noApi()
    const { user, router } = await renderAt('/pipelines?run=1')
    await onSource('mock')
    const dialog = screen.getByRole('dialog')
    expect(within(dialog).getByRole('button', { name: 'Continue to parameters' })).toBeDisabled()
    await user.click(within(dialog).getByRole('button', { name: 'Cancel' }))
    expect(router.state.location.search).toBe('')

    await router.navigate('/pipelines?run=1')
    await user.selectOptions(await screen.findByLabelText('Pipeline'), 'customer_sync')
    await user.click(screen.getByRole('button', { name: 'Continue to parameters' }))
    expect(router.state.location.pathname).toBe('/pipelines/customer_sync/run')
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
