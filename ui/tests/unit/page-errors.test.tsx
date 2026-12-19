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

  it('shows the manager\'s grouping of the last 24 hours and opens its sample job', async () => {
    const api = fakeApi()
    api.db.day = {
      hourly: [],
      groups: [
        {
          error_type: 'KeyError',
          count: 7,
          executions: 3,
          pipelines: ['enrich_users', 'orders_sync'],
          first_failed_at: '2026-12-01T09:00:00',
          last_failed_at: '2026-12-01T10:00:00',
          sample_job_id: 'j-k',
          sample_execution_id: 'e-done-0002',
          sample_error_message: "KeyError: 'id'",
        },
      ],
    }
    const { user, router } = await renderAt('/errors')
    await onSource('live')
    await waitFor(() => expect(rowOf('KeyError')).toHaveTextContent('never retried'))
    const row = rowOf('KeyError')
    expect(row).toHaveTextContent("'id'")
    expect(row).toHaveTextContent('3 runs')
    expect(section()).toHaveTextContent('1 types · 7 failed jobs')
    expect(within(row).getByRole('link', { name: 'enrich_users' })).toBeInTheDocument()
    await user.click(within(row).getByRole('link', { name: /Open a failing job/ }))
    expect(router.state.location.pathname).toBe('/executions/e-done-0002')
    expect(router.state.location.search).toBe('?tab=errors&job=j-k')
  })

  it('reads the last 24 hours again when opened, not what the catalog poll last saw', async () => {
    const api = fakeApi({ seed: false })
    const { router } = await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(api.sent('GET', /^\/stats\/errors$/).length).toBeGreaterThan(0))
    // A run fails after the poll read the day: the page shows it as soon as it opens.
    api.db.day = { hourly: [], groups: [{ error_type: 'KeyError', count: 1, executions: 1, pipelines: ['orders_sync'], sample_error_message: 'KeyError: x' }] }
    await router.navigate('/errors')
    await waitFor(() => expect(rowOf('KeyError')).toBeInTheDocument())
  })

  it('says when nothing failed', async () => {
    fakeApi({ seed: false })
    await renderAt('/errors')
    await onSource('live')
    expect(await screen.findByText('No errors in this range')).toBeInTheDocument()
    expect(section()).toHaveTextContent('0 types · 0 failed jobs')
  })
})
