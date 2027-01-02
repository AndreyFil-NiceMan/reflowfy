import { act, screen, waitFor, within } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { errorGroup, fakeApi, history, historyStatus, noApi } from './fakeApi'
import { onSource, pick, renderAt, titled } from './render'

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
    expect(within(permanent).getByRole('link', { name: 'All runs with failed jobs' })).toHaveAttribute('href', '/executions?pipeline=customer_sync&jobs=failed')
    await user.click(within(permanent).getByRole('link', { name: /Open a failing job/ }))
    expect(router.state.location.pathname).toBe('/errors')
    expect(router.state.location.search).toMatch(/^\?run=[\w-]+&view=errors&job=/)
  })

  it('counts every attempt only at a level with history', async () => {
    noApi()
    const { store } = await renderAt('/errors')
    await onSource('mock')
    await waitFor(() => expect(rows().length).toBeGreaterThan(1))
    expect(screen.getByRole('columnheader', { name: 'Failures' })).toBeInTheDocument()
    act(() => store.setLevel('live'))
    await waitFor(() => expect(screen.queryByRole('columnheader', { name: 'Failures' })).toBeNull())
    expect(rows().length).toBeGreaterThan(1)
    expect(section()).not.toHaveTextContent('every attempt')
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

    await pick(user, screen.getByRole('combobox', { name: 'Pipeline' }), 'invoice_export')
    await waitFor(() => expect(rows().length).toBeLessThan(types))
    for (const r of rows()) expect(r).toHaveTextContent('invoice_export')
    expect(router.state.location.search).toBe('?range=30d&pipeline=invoice_export')

    await pick(user, screen.getByRole('combobox', { name: 'Pipeline' }), 'catalog_snapshot')
    await screen.findByText('No errors in this range')
  })
})

describe('Errors on the API', () => {
  it('keeps to the last 24 hours without history', async () => {
    const api = fakeApi()
    api.db.day = { groups: [errorGroup({ error_type: 'DestinationError', pipelines: ['orders_sync'] })] }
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
    expect(section()).toHaveTextContent('1 type · 7 failed jobs')
    expect(within(row).getByRole('link', { name: 'enrich_users' })).toBeInTheDocument()
    await user.click(within(row).getByRole('link', { name: /Open a failing job/ }))
    expect(router.state.location.pathname).toBe('/errors')
    expect(router.state.location.search).toBe('?run=e-done-0002&view=errors&job=j-k')
  })

  it('says which types are never retried, subclasses of those the default names too', async () => {
    const api = fakeApi()
    api.db.day = { groups: ['SqlTemplateError', 'HookResultError', 'DestinationError'].map((error_type) => errorGroup({ error_type })) }
    await renderAt('/errors')
    await onSource('live')
    await waitFor(() => expect(rowOf('SqlTemplateError')).toHaveTextContent('never retried'))
    expect(rowOf('HookResultError')).toHaveTextContent('never retried')
    expect(rowOf('DestinationError')).not.toHaveTextContent('never retried')
  })

  it('does not show the last 24 hours of an earlier visit when it is opened again', async () => {
    const api = fakeApi()
    api.db.day = { groups: [errorGroup({ error_type: 'ValueError', count: 3, sample_error_message: 'ValueError: x' })] }
    const { router } = await renderAt('/errors')
    await onSource('live')
    await waitFor(() => expect(rowOf('ValueError')).toBeInTheDocument())
    await router.navigate('/settings')
    await titled('Settings')
    api.fail('GET', /^\/stats\//, 502, {})
    await router.navigate('/errors')
    await waitFor(() => expect(section()).toHaveTextContent('The last 24 hours could not be read: The manager is unavailable'))
    expect(section()).toHaveTextContent('not known')
    expect(section()).not.toHaveTextContent('ValueError')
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

  it('makes up no totals when the manager has no such route', async () => {
    const api = fakeApi()
    api.db.day = null
    api.db.executions[1].error_message = 'DestinationError: HTTP 503 Service Unavailable'
    await renderAt('/errors')
    await onSource('live')
    await waitFor(() => expect(section()).toHaveTextContent('The last 24 hours could not be read'))
    expect(section()).toHaveTextContent('not known')
    expect(section()).not.toHaveTextContent('DestinationError')
  })

  it('reads the last 24 hours again when opened, not what it last saw', async () => {
    const api = fakeApi({ seed: false })
    const { router } = await renderAt('/errors')
    await onSource('live')
    await screen.findByText('No errors in this range')
    await router.navigate('/settings')
    await titled('Settings')
    // A run fails after the page was left: it is there as soon as it opens.
    api.db.day = { groups: [errorGroup({ error_type: 'KeyError', sample_error_message: 'KeyError: x' })] }
    await router.navigate('/errors')
    await waitFor(() => expect(rowOf('KeyError')).toBeInTheDocument())
  })

  it('asks for the picked pipeline alone, so the counts and the sample are its own', async () => {
    const api = fakeApi()
    api.db.day = { groups: [errorGroup({ error_type: 'KeyError', count: 7, pipelines: ['enrich_users', 'orders_sync'], sample_error_message: 'KeyError: x' })] }
    const { user } = await renderAt('/errors')
    await onSource('live')
    await waitFor(() => expect(section()).toHaveTextContent('1 type · 7 failed jobs'))
    // What the manager answers for one pipeline.
    api.db.day = { groups: [errorGroup({ error_type: 'KeyError', count: 2, sample_job_id: 'j-own', sample_execution_id: 'e-own', sample_error_message: 'KeyError: x', over_time: [0, 2] })] }
    await pick(user, screen.getByRole('combobox', { name: 'Pipeline' }), 'orders_sync')
    await waitFor(() => expect(section()).toHaveTextContent('1 type · 2 failed jobs'))
    expect(api.sent('GET', /^\/stats\/errors$/).at(-1)!.query).toMatchObject({ pipeline: 'orders_sync', parts: '24' })
    await waitFor(() => expect(rows()).toHaveLength(1))
    expect(within(rowOf('KeyError')).getByRole('link', { name: /Open a failing job/ })).toHaveAttribute('href', '/errors?pipeline=orders_sync&run=e-own&view=errors&job=j-own')
    expect(screen.getByRole('columnheader', { name: 'Per hour' })).toBeInTheDocument()
  })

  it('shows no pipeline another one\'s numbers when its own cannot be read', async () => {
    const api = fakeApi()
    api.db.day = { groups: [errorGroup({ count: 7, pipelines: ['enrich_users', 'orders_sync'] })] }
    const { user } = await renderAt('/errors')
    await onSource('live')
    await waitFor(() => expect(section()).toHaveTextContent('7 failed jobs'))
    api.fail('GET', /^\/stats\/errors$/, 502, {})
    await pick(user, screen.getByRole('combobox', { name: 'Pipeline' }), 'orders_sync')
    await waitFor(() => expect(section()).toHaveTextContent('could not be read: The manager is unavailable'))
    expect(section()).toHaveTextContent('not known')
    expect(section()).not.toHaveTextContent('7')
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
  it('reads every pipeline\'s error types for the range and shows one row per type', async () => {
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
    expect(within(destination).getByRole('link', { name: /Open a failing job/ })).toHaveAttribute('href', '/errors?run=e-hist-2&view=errors&job=j-hist-2')
    expect(rowOf('KeyError')).toHaveTextContent('never retried')

    await user.click(range('7 days'))
    await waitFor(() => {
      const asked = api.sent('GET', /^\/analytics\/errors$/).at(-1)!.query.from
      expect(Date.now() - Date.parse(asked)).toBeGreaterThan(6.9 * 24 * 3600_000)
    })

    const before = api.sent('GET', /^\/analytics\/errors$/).length
    await pick(user, screen.getByRole('combobox', { name: 'Pipeline' }), 'orders_sync')
    await waitFor(() => expect(rows()).toHaveLength(1))
    expect(rowOf('DestinationError')).toHaveTextContent('4')
    expect(api.sent('GET', /^\/analytics\/errors$/)).toHaveLength(before)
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
    api.fail('GET', /^\/analytics\/errors$/, 503, { detail: 'ClickHouse did not answer' })
    await renderAt('/errors')
    await onSource('live')
    await screen.findByText('The history could not be read')
    expect(section()).toHaveTextContent('ClickHouse did not answer')
    expect(section()).toHaveTextContent('not known')
    expect(section()).not.toHaveTextContent('0 types')
  })

  it('counts nothing before the first answer', async () => {
    const api = fakeApi()
    api.db.history = history()
    const answer = api.fetch.getMockImplementation() as typeof fetch
    api.fetch.mockImplementation((...asked: Parameters<typeof fetch>) => (/\/analytics\/errors/.test(String(asked[0])) ? new Promise(() => undefined) : answer(...asked)))
    await renderAt('/errors')
    await onSource('live')
    await waitFor(() => expect(section()).toHaveTextContent('reading'))
    expect(section()).not.toHaveTextContent('0 types')
  })

  it('does not say that the last 24 hours of Postgres could not be read: it shows the history', async () => {
    const api = fakeApi()
    api.db.history = history()
    api.fail('GET', /^\/stats\/errors$/, 502, {})
    await renderAt('/errors')
    await onSource('live')
    await waitFor(() => expect(rows()).toHaveLength(2))
    expect(screen.queryByRole('alert')).toBeNull()
    expect(api.sent('GET', /^\/stats\/errors$/)).toHaveLength(0)
  })

  it('asks for a count per hour or per day, of one pipeline too', async () => {
    const api = fakeApi()
    api.db.history = history()
    const { user } = await renderAt('/errors')
    await onSource('live')
    const parts = () => api.sent('GET', /^\/analytics\/errors$/).at(-1)?.query.parts
    await waitFor(() => expect(parts()).toBe('24'))
    await user.click(range('7 days'))
    await waitFor(() => expect(parts()).toBe('7'))
    await user.click(range('30 days'))
    await waitFor(() => expect(parts()).toBe('30'))
    expect(await screen.findByRole('columnheader', { name: 'Per day' })).toBeInTheDocument()
    await pick(user, screen.getByRole('combobox', { name: 'Pipeline' }), 'orders_sync')
    await waitFor(() => expect(rows()).toHaveLength(1))
    expect(screen.getByRole('columnheader', { name: 'Per day' })).toBeInTheDocument()
    expect(api.sent('GET', /^\/analytics\/pipelines\/orders_sync\/errors$/).at(-1)?.query.parts).toBe('30')
  })

  it('links the runs only of a type that jobs still failed with: Executions finds no others', async () => {
    const api = fakeApi()
    const h = history()
    api.db.history = h
    h.errors.enrich_users[1].failed_jobs = 0
    await renderAt('/errors')
    await onSource('live')
    await waitFor(() => expect(rowOf('KeyError')).toHaveTextContent(/· \d+ runs?/))
    expect(within(rowOf('KeyError')).queryByRole('link', { name: 'All runs with failed jobs' })).toBeNull()
    expect(within(rowOf('DestinationError')).getByRole('link', { name: 'All runs with failed jobs' })).toBeInTheDocument()
  })

  it('reads again while it is open, and keeps the table when that fails', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    try {
      const api = fakeApi()
      const h = history()
      api.db.history = h
      await renderAt('/errors')
      await onSource('live')
      await waitFor(() => expect(rowOf('KeyError')).toHaveTextContent('1'))
      h.errors.enrich_users[1].failed_jobs = 55
      await vi.advanceTimersByTimeAsync(16_000)
      await waitFor(() => expect(rowOf('KeyError')).toHaveTextContent('55'))
      api.fail('GET', /^\/analytics\/errors$/, 503, { detail: 'ClickHouse did not answer' })
      await vi.advanceTimersByTimeAsync(16_000)
      await waitFor(() => expect(section()).toHaveTextContent('The history could not be read again: ClickHouse did not answer'))
      expect(rowOf('KeyError')).toHaveTextContent('55')
    } finally {
      vi.useRealTimers()
    }
  })
})
