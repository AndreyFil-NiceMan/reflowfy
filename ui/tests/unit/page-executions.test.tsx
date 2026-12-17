import { screen, waitFor, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { EXECUTIONS } from '../../src/api/mockData'
import { fakeApi, noApi } from './fakeApi'
import { onSource, renderAt, titled } from './render'

const table = () => screen.getByRole('table')
const bodyRows = () => within(table()).getAllByRole('row').slice(1)

describe('Executions on the mock', () => {
  it('lists the runs 15 to a page and pages through them', async () => {
    noApi()
    const { user, router } = await renderAt('/executions')
    await onSource('mock')
    await titled('Executions')
    await waitFor(() => expect(bodyRows()).toHaveLength(15))
    expect(screen.getByText(`1–15 of ${EXECUTIONS.length}`)).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: 'Next page' }))
    expect(router.state.location.search).toBe('?page=2')
    await waitFor(() => expect(bodyRows()).toHaveLength(EXECUTIONS.length - 15))
    await user.click(screen.getByRole('button', { name: 'Previous page' }))
    expect(router.state.location.search).toBe('?page=1')
  })

  it('filters by state, pipeline, start and text, and clears them', async () => {
    noApi()
    const { user, router } = await renderAt('/executions')
    await onSource('mock')
    const failed = EXECUTIONS.filter((e) => e.state === 'failed')

    await user.click(within(screen.getByRole('group', { name: 'State' })).getByRole('button', { name: /Failed/ }))
    await waitFor(() => expect(bodyRows()).toHaveLength(failed.length))

    await user.selectOptions(screen.getByRole('combobox', { name: 'Pipeline' }), 'customer_sync')
    await waitFor(() => expect(bodyRows()).toHaveLength(failed.filter((e) => e.pipeline_name === 'customer_sync').length))
    expect(router.state.location.search).toBe('?state=failed&pipeline=customer_sync')

    await user.selectOptions(screen.getByRole('combobox', { name: 'Started by' }), 'dlq')
    await screen.findByText('No executions match these filters')
    expect(screen.getByText('customer_sync has no failed runs in this range.')).toBeInTheDocument()
    await user.click(screen.getAllByRole('button', { name: /Clear filters/ })[0])
    expect(router.state.location.search).toBe('')

    await user.type(screen.getByRole('textbox', { name: 'Filter by execution ID or pipeline' }), EXECUTIONS[4].execution_id.slice(0, 8))
    await waitFor(() => expect(bodyRows()).toHaveLength(1))
    expect(bodyRows()[0]).toHaveTextContent(EXECUTIONS[4].pipeline_name)

    await user.click(bodyRows()[0])
    expect(router.state.location.pathname).toBe(`/executions/${EXECUTIONS[4].execution_id}`)
  })

  it('shows active runs and sorts by jobs and time taken', async () => {
    noApi()
    const { user } = await renderAt('/executions?state=active')
    await onSource('mock')
    const active = EXECUTIONS.filter((e) => ['running', 'paused', 'pending'].includes(e.state))
    await waitFor(() => expect(bodyRows()).toHaveLength(active.length))

    await user.click(screen.getByRole('button', { name: 'Sort by Jobs' }))
    expect(bodyRows()[0]).toHaveTextContent(`${Math.max(...active.map((e) => e.total_jobs)).toLocaleString('en-GB')} jobs`)
    await user.click(screen.getByRole('button', { name: 'Sort by Jobs' }))
    expect(bodyRows()[0]).toHaveTextContent(`${Math.min(...active.map((e) => e.total_jobs))} jobs`)
    await user.click(screen.getByRole('button', { name: 'Sort by Took' }))
    expect(screen.getByRole('columnheader', { name: /Took/ })).toHaveAttribute('aria-sort', 'descending')
    await user.click(screen.getByRole('button', { name: 'Sort by Started' }))
    expect(screen.getByRole('columnheader', { name: /Started/ })).toHaveAttribute('aria-sort', 'descending')
  })

  it('limits the time range to what is kept', async () => {
    noApi()
    const { user } = await renderAt('/executions')
    await onSource('mock')
    const range = screen.getByRole('combobox', { name: 'Time range' })
    await user.selectOptions(range, '6h')
    await waitFor(() => expect(bodyRows().length).toBeLessThan(EXECUTIONS.length))
    await user.selectOptions(range, 'all')
  })
})

describe('Executions live', () => {
  it('lists the API runs with how they ran and the records they moved', async () => {
    fakeApi()
    await renderAt('/executions')
    await onSource('live')
    await waitFor(() => expect(bodyRows()).toHaveLength(3))

    const [running, failed, old] = bodyRows()
    expect(running).toHaveTextContent('Manual / API · distributed')
    expect(failed).toHaveTextContent('· local')
    expect(failed).toHaveTextContent('2 failed')
    // Records from before the rollup are not known: a dash, not 0.
    expect(within(old).getAllByText('—').length).toBeGreaterThan(0)
    expect(within(old).queryByText(/Manual \/ API · /)).toBeNull()
  })
})
