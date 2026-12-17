import { screen, waitFor, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { fakeApi, noApi } from './fakeApi'
import { onSource, renderAt, titled } from './render'

const section = () => screen.getByRole('region', { name: 'Error types' })
const rows = () => within(section()).getAllByRole('row').slice(1)
const rowOf = (type: string) => rows().find((r) => r.textContent?.includes(type))!
const range = (name: string) => within(screen.getByRole('group', { name: 'Time range' })).getByRole('button', { name })

describe('Errors on the mock', () => {
  it('groups error types across pipelines and opens a failing job', async () => {
    noApi()
    const { user, router } = await renderAt('/errors')
    await onSource('mock')
    await titled('Errors')
    await waitFor(() => expect(rows().length).toBeGreaterThan(1))
    expect(screen.queryByText(/Needs analytics/)).not.toBeInTheDocument()
    expect(screen.getByRole('columnheader', { name: 'Per hour' })).toBeInTheDocument()

    const permanent = rowOf('PermanentDestinationError')
    expect(permanent).toHaveTextContent('never retried')
    expect(within(permanent).getByRole('link', { name: 'customer_sync' })).toHaveAttribute('href', '/pipelines/customer_sync')
    await user.click(within(permanent).getByRole('link', { name: /Open a failing job/ }))
    expect(router.state.location.pathname).toMatch(/^\/executions\//)
    expect(router.state.location.search).toMatch(/^\?tab=errors&job=/)
  })

  it('widens the range and filters by pipeline', async () => {
    noApi()
    const { user } = await renderAt('/errors')
    await onSource('mock')
    await waitFor(() => expect(rows().length).toBeGreaterThan(1))
    const types = rows().length

    await user.click(range('7 days'))
    expect(range('7 days')).toHaveAttribute('aria-pressed', 'true')
    await waitFor(() => expect(screen.getByRole('columnheader', { name: 'Per day' })).toBeInTheDocument())
    await user.click(range('30 days'))

    await user.selectOptions(screen.getByRole('combobox', { name: 'Pipeline' }), 'invoice_export')
    await waitFor(() => expect(rows().length).toBeLessThan(types))
    for (const r of rows()) expect(r).toHaveTextContent('invoice_export')

    await user.selectOptions(screen.getByRole('combobox', { name: 'Pipeline' }), 'catalog_snapshot')
    await screen.findByText('No errors in this range')
  })
})

describe('Errors on the API', () => {
  it('keeps to the last 24 hours without history', async () => {
    const api = fakeApi()
    api.db.executions[1].error_message = 'DestinationError: HTTP 503 Service Unavailable'
    await renderAt('/errors')
    await onSource('live')
    expect(screen.getByText(/Showing the last 24 hours/)).toBeInTheDocument()
    expect(range('7 days')).toBeDisabled()
    await waitFor(() => expect(rowOf('DestinationError')).toHaveTextContent('orders_sync'))
  })

  it('says when nothing failed', async () => {
    fakeApi({ seed: false })
    await renderAt('/errors')
    await onSource('live')
    expect(await screen.findByText('No errors in this range')).toBeInTheDocument()
    expect(section()).toHaveTextContent('0 types · 0 failed jobs')
  })
})
