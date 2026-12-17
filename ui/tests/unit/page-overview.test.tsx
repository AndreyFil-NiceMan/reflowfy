import { screen, waitFor, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { EXECUTIONS, SCHEDULES } from '../../src/api/mockData'
import { fakeApi, noApi } from './fakeApi'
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

  it('says nothing is running when nothing is', async () => {
    const api = fakeApi()
    api.db.executions = api.db.executions.filter((e) => e.state === 'completed')
    await renderAt('/')
    await onSource('live')
    await waitFor(() => expect(panel('Now running')).toHaveTextContent('Nothing is running.'))
    expect(panel('Failures by error type')).toHaveTextContent('No job failed in the last 24 hours.')
  })
})
