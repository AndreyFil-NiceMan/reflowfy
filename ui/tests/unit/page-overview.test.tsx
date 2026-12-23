import { act, screen, waitFor, within } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { EXECUTIONS, SCHEDULES } from '../../src/api/mockData'
import { fakeApi, history, noApi } from './fakeApi'
import { onSource, renderAt, titled } from './render'

const panel = (name: string) => screen.getByRole('region', { name })

describe('Overview on the mock', () => {
  it('shows service health, what runs now, what runs next and what needs attention', async () => {
    noApi()
    const { router, user } = await renderAt('/')
    await onSource('mock')
    await titled('Overview')

    const health = screen.getByRole('list', { name: 'Service health' })
    expect(within(health).getAllByRole('listitem').map((li) => li.textContent)).toEqual(expect.arrayContaining([expect.stringContaining('Kafka')]))

    const now = panel('Now running')
    const active = EXECUTIONS.filter((e) => ['running', 'paused', 'pending'].includes(e.state))
    expect(within(now).getAllByRole('row')).toHaveLength(active.length + 1)
    expect(now).toHaveTextContent(`${active.filter((e) => e.state === 'running').length} running`)

    const next = panel('Next scheduled runs')
    expect(within(next).getAllByRole('row')).toHaveLength(Math.min(8, SCHEDULES.length) + 1)
    expect(next).toHaveTextContent('Paused')

    const attention = panel('Needs attention')
    expect(attention).toHaveTextContent('customer_sync is running with')
    expect(attention).toHaveTextContent('Schedule customer_sync / us_hourly paused')
    expect(within(attention).getByRole('link', { name: 'Open DLQ' })).toHaveAttribute('href', '/dlq')

    expect(panel('Failures by error type')).toHaveTextContent('customer_sync')
    expect(within(panel('Recently finished')).getAllByRole('row')).toHaveLength(8)

    // A running row opens its execution.
    await user.click(within(now).getAllByRole('row')[1])
    expect(router.state.location.pathname).toBe(`/executions/${active[0].execution_id}`)
  })
})

describe('Overview live', () => {
  it('reads health from the API, totals from the runs, and says records are not known', async () => {
    const api = fakeApi()
    for (const e of api.db.executions) Object.assign(e, { records_in: null, records_out: null, records_skipped: null, records_deduplicated: null })
    api.db.dlq = []
    api.db.executions[1].completed_at = null
    await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(screen.getByRole('list', { name: 'Service health' })).toHaveTextContent('reflowfy-api 9.9.9'))

    const last24 = screen.getByLabelText('Last 24 hours')
    expect(last24).toHaveTextContent('Records in → out—')
    expect(panel('Now running')).toHaveTextContent('orders_sync')
    // Grouped from the run's error message until its /errors are read.
    expect(panel('Failures by error type')).toHaveTextContent('Errororders_sync2')
    expect(screen.queryByRole('region', { name: 'Needs attention' })).toBeNull()
  })

  it('shows how fast a run goes only once its /stats were read', async () => {
    const api = fakeApi()
    const heal = api.fail('GET', /^\/executions\/e-run-0001\/stats$/, 502)
    vi.useFakeTimers({ shouldAdvanceTime: true })
    await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(panel('Now running')).toHaveTextContent('orders_sync'))
    const row = () => within(panel('Now running')).getAllByRole('row')[1]
    expect(row()).toHaveTextContent('—')
    heal()
    await act(async () => vi.advanceTimersByTimeAsync(10_100))
    await waitFor(() => expect(row()).not.toHaveTextContent('—'))
    vi.useRealTimers()
  })

  it('says nothing is running when nothing is', async () => {
    const api = fakeApi()
    api.db.executions = api.db.executions.filter((e) => e.state === 'completed')
    await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(panel('Now running')).toHaveTextContent('Nothing is running.'))
    expect(panel('Failures by error type')).toHaveTextContent('No job failed in the last 24 hours.')
  })
})

describe('Overview history', () => {
  const HOUR = 3_600_000
  const hour = (ago: number) => new Date(Math.floor(Date.now() / HOUR) * HOUR - ago * HOUR).toISOString()

  it('adds up every pipeline over the days asked for', async () => {
    const api = fakeApi()
    const base = history().overview
    api.db.history = history({
      overview: {
        ...base,
        jobs: 1200,
        jobs_by_outcome: { completed: 1170, failed: 30 },
        failures: 30,
        success_rate: 0.975,
        records_out: 45_000,
        top_failing: [{ pipeline: 'orders_sync', failures: 30 }],
        hourly: [{ hour: hour(50), jobs: { completed: 1170, failed: 30 }, records_out: 45_000 }],
      },
    })
    const { user } = await renderAt('/')
    await onSource('live')
    const history_ = await screen.findByRole('region', { name: 'History' })
    await waitFor(() => expect(within(history_).getByLabelText('Totals of the range')).toHaveTextContent('Jobs finished1,200Succeeded97.5%Failed attempts30Records out45k'))
    expect(within(history_).getByRole('link', { name: 'orders_sync' })).toHaveAttribute('href', '/pipelines/orders_sync')
    const bars = () => [...within(history_).getByRole('img').children].map((b) => b.getAttribute('title')!)
    expect(bars()).toHaveLength(8)
    expect(bars().filter((t) => t.endsWith('1,200 jobs, 30 failed'))).toHaveLength(1)

    await user.click(within(history_).getByRole('button', { name: '24 h' }))
    await waitFor(() => expect(within(history_).getByRole('img')).toHaveAccessibleName('Jobs per hour, failed in red'))
    expect(bars()).toHaveLength(25)
    const [week, today] = api.sent('GET', /^\/analytics\/overview$/).map((c) => (Date.now() - Date.parse(c.query.from)) / HOUR)
    expect(Math.round(week)).toBe(168)
    expect(Math.round(today)).toBe(24)
  })

  it('says when no job finished, when none failed, and when it cannot be read', async () => {
    const api = fakeApi()
    api.db.history = history()
    const { user } = await renderAt('/')
    await onSource('live')
    const panel_ = await screen.findByRole('region', { name: 'History' })
    await within(panel_).findByText('No job finished in this range.')

    api.db.history.overview = { ...api.db.history.overview, jobs: 1, success_rate: 1, hourly: [{ hour: hour(1), jobs: { completed: 1 }, records_out: 1 }] }
    await user.click(within(panel_).getByRole('button', { name: '24 h' }))
    await within(panel_).findByText('No job failed.')

    api.fail('GET', /^\/analytics\/overview$/, 503, { detail: 'ClickHouse did not answer' })
    await user.click(within(panel_).getByRole('button', { name: '30 days' }))
    await within(panel_).findByText('ClickHouse did not answer')
  })

  it('is not there on a deployment that keeps none', async () => {
    const api = fakeApi()
    await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(panel('Now running')).toHaveTextContent('orders_sync'))
    expect(screen.queryByRole('region', { name: 'History' })).toBeNull()
    expect(api.sent('GET', /^\/analytics\/overview$/)).toHaveLength(0)
  })
})
