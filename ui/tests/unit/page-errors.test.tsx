import { screen, waitFor, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { errorGroup, fakeApi, history, historyStatus, noApi } from './fakeApi'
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
    const { user, router } = await renderAt('/errors')
    await onSource('mock')
    await waitFor(() => expect(rows().length).toBeGreaterThan(1))
    const types = rows().length

    await user.click(range('7 days'))
    expect(range('7 days')).toHaveAttribute('aria-pressed', 'true')
    await waitFor(() => expect(screen.getByRole('columnheader', { name: 'Per day' })).toBeInTheDocument())
    await user.click(range('30 days'))
    expect(router.state.location.search).toBe('?range=30d')

    await user.selectOptions(screen.getByRole('combobox', { name: 'Pipeline' }), 'invoice_export')
    await waitFor(() => expect(rows().length).toBeLessThan(types))
    for (const r of rows()) expect(r).toHaveTextContent('invoice_export')
    expect(router.state.location.search).toBe('?range=30d&pipeline=invoice_export')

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

  it('keeps what it read, and says so, when the last 24 hours cannot be read again', async () => {
    const api = fakeApi()
    api.db.day = { groups: [errorGroup({ error_type: 'ValueError', count: 3, sample_error_message: 'ValueError: x' })] }
    const { router } = await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(api.sent('GET', /^\/stats\/errors$/).length).toBeGreaterThan(0))
    api.fail('GET', /^\/stats\//, 502, {})
    await router.navigate('/errors')
    await waitFor(() => expect(section()).toHaveTextContent('The last 24 hours could not be read again: The manager is unavailable'))
    expect(section()).toHaveTextContent('1 types · 3 failed jobs')
  })

  it('makes up no totals when the last 24 hours were never read', async () => {
    const api = fakeApi()
    api.fail('GET', /^\/stats\//, 502, {})
    const { router } = await renderAt('/')
    await onSource('live')
    await router.navigate('/errors')
    await waitFor(() => expect(section()).toHaveTextContent('could not be read: The manager is unavailable'))
    expect(section()).toHaveTextContent('not known')
    expect(section()).not.toHaveTextContent('No errors')
  })

  it('reads the last 24 hours again when opened, not what the catalog poll last saw', async () => {
    const api = fakeApi({ seed: false })
    const { router } = await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(api.sent('GET', /^\/stats\/errors$/).length).toBeGreaterThan(0))
    // A run fails after the poll read the day: the page shows it as soon as it opens.
    api.db.day = { groups: [errorGroup({ error_type: 'KeyError', sample_error_message: 'KeyError: x' })] }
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

describe('Errors with history on', () => {
  it('reads each pipeline\'s error types for the range and shows one row per type', async () => {
    const api = fakeApi()
    api.db.history = history()
    const { user } = await renderAt('/errors')
    await onSource('live')
    await waitFor(() => expect(rows()).toHaveLength(2))
    expect(screen.queryByText(/Showing the last 24 hours/)).toBeNull()

    // DestinationError in two pipelines is one row: 4 + 2 failed jobs, 9 + 2 failures.
    const destination = rowOf('DestinationError')
    expect(destination).toHaveTextContent('orders_sync')
    expect(destination).toHaveTextContent('enrich_users')
    expect(destination).toHaveTextContent('6')
    expect(destination).toHaveTextContent('11')
    // The sample is the newest failure's.
    expect(within(destination).getByRole('link', { name: /Open a failing job/ })).toHaveAttribute('href', '/executions/e-hist-2?tab=errors&job=j-hist-2')
    expect(rowOf('KeyError')).toHaveTextContent('never retried')
    // A pipeline with no job in the range is not asked for its errors.
    expect(api.sent('GET', /^\/analytics\/pipelines\/idle\/errors$/)).toHaveLength(0)

    await user.click(range('7 days'))
    await waitFor(() => {
      const asked = api.sent('GET', /^\/analytics\/pipelines\/orders_sync\/errors$/).at(-1)!.query.from
      expect(Date.now() - Date.parse(asked)).toBeGreaterThan(6.9 * 24 * 3600_000)
    })

    const before = api.sent('GET', /^\/analytics\/pipelines$/).length
    await user.selectOptions(screen.getByRole('combobox', { name: 'Pipeline' }), 'orders_sync')
    await waitFor(() => expect(rows()).toHaveLength(1))
    expect(rowOf('DestinationError')).toHaveTextContent('4')
    expect(api.sent('GET', /^\/analytics\/pipelines$/)).toHaveLength(before)
  })

  it('offers only the ranges the deployment keeps', async () => {
    const api = fakeApi()
    api.db.history = history({ status: historyStatus({ retention_days: 14, max_range_days: 14 }) })
    await renderAt('/errors')
    await onSource('live')
    await waitFor(() => expect(range('7 days')).toBeEnabled())
    expect(range('30 days')).toBeDisabled()
    expect(range('30 days')).toHaveAttribute('title', 'This deployment keeps 14 days of history')
  })

  it('says so when the history does not answer', async () => {
    const api = fakeApi()
    api.db.history = history()
    api.fail('GET', /^\/analytics\/pipelines$/, 503, { detail: 'ClickHouse did not answer' })
    await renderAt('/errors')
    await onSource('live')
    await screen.findByText('The history could not be read')
    expect(section()).toHaveTextContent('ClickHouse did not answer')
  })
})
