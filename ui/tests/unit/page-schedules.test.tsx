import { screen, waitFor, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { SCHEDULES } from '../../src/api/mockData'
import { fakeApi, noApi } from './fakeApi'
import { onSource, renderAt, titled, toastSays } from './render'

const rows = () => within(screen.getByRole('region', { name: 'Schedules' })).getAllByRole('row').slice(1)
const rowOf = (text: string) => rows().find((r) => r.textContent?.includes(text))!
const show = (name: RegExp) => within(screen.getByRole('group', { name: 'Show' })).getByRole('button', { name })
const pauseForm = () => screen.findByRole('dialog', { name: /^Pause/ })
const panel = (name: string) => screen.findByRole('dialog', { name })

describe('Schedules on the mock', () => {
  it('lists every schedule, paused ones last, and narrows the list', async () => {
    noApi()
    const { user } = await renderAt('/schedules')
    await onSource('mock')
    await titled('Schedules')
    expect(rows()).toHaveLength(SCHEDULES.length)
    expect(rows().at(-1)).toHaveTextContent('us_hourly')
    expect(rows().at(-1)).toHaveTextContent('CRM API returning 404')

    await user.click(show(/Paused/))
    expect(rows()).toHaveLength(1)
    await user.click(show(/Active/))
    expect(rows()).toHaveLength(SCHEDULES.length - 1)
    await user.click(show(/All/))
    await user.type(screen.getByLabelText('Filter schedules'), 'Customer_sync/EU')
    expect(rows()).toHaveLength(1)
    await user.type(screen.getByLabelText('Filter schedules'), 'x')
    expect(screen.getByText('No schedule matches')).toBeInTheDocument()
  })

  it('pauses one schedule with a reason, and cancelling changes nothing', async () => {
    noApi()
    const { user } = await renderAt('/schedules')
    await onSource('mock')
    await user.click(within(rowOf('nightly')).getByRole('button', { name: /^Pause/ }))
    expect(await pauseForm()).toHaveTextContent('Pause orders_to_kafka / nightly')
    // Its pipeline has no other schedule to pause with it.
    expect(screen.queryByRole('checkbox')).not.toBeInTheDocument()
    await user.type(screen.getByLabelText(/Reason/), 'for another one')
    await user.click(screen.getByRole('button', { name: 'Cancel' }))
    await waitFor(() => expect(screen.queryByRole('dialog', { name: /^Pause/ })).not.toBeInTheDocument())

    await user.click(within(rowOf('nightly')).getByRole('button', { name: /^Pause/ }))
    await pauseForm()
    expect(screen.getByLabelText(/Reason/)).toHaveValue('')
    await user.type(screen.getByLabelText(/Reason/), 'Kafka upgrade{Enter}')
    await toastSays('1 schedule paused. Manual runs still work.')
    await waitFor(() => expect(rowOf('nightly')).toHaveTextContent('Kafka upgrade'))
    // Working in the form does not open the row it is in.
    expect(screen.queryByRole('dialog', { name: 'nightly' })).not.toBeInTheDocument()
  })

  it('resumes one schedule from its row', async () => {
    noApi()
    const { user } = await renderAt('/schedules')
    await onSource('mock')
    await user.click(within(rowOf('us_hourly')).getByRole('button', { name: /Resume/ }))
    await toastSays('customer_sync / us_hourly resumed. It runs at its next cron time, not at once.')
    await user.click(show(/Paused/))
    expect(screen.getByText('No schedule is paused')).toBeInTheDocument()
  })

  it('pauses and resumes every schedule of a pipeline', async () => {
    noApi()
    const { user } = await renderAt('/schedules')
    await onSource('mock')
    await user.click(within(rowOf('us_hourly')).getByRole('button', { name: /Resume/ }))
    await user.click(within(rowOf('eu_hourly')).getByRole('button', { name: /^Pause/ }))
    await user.click(within(await pauseForm()).getByRole('checkbox', { name: 'Also its other schedule' }))
    await user.click(within(await pauseForm()).getByRole('button', { name: 'Pause' }))
    await toastSays('2 schedules paused. Manual runs still work.')
    await waitFor(() => expect(show(/Paused/)).toHaveTextContent('2'))

    await user.click(within(rowOf('eu_hourly')).getByRole('button', { name: 'customer_sync' }))
    await user.click(within(await panel('eu_hourly')).getByRole('button', { name: 'Resume all 2' }))
    await toastSays('2 schedules of customer_sync resumed.')
    expect(await within(await panel('eu_hourly')).findByRole('button', { name: 'Pause' })).toBeInTheDocument()
  })

  it('opens a schedule in the panel, and from it the others of its pipeline', async () => {
    noApi()
    const { user, router } = await renderAt('/schedules')
    await onSource('mock')
    await user.click(within(rowOf('eu_hourly')).getByText('hourly at :05'))
    const eu = await panel('eu_hourly')
    expect(eu).toHaveTextContent('tenant=eu-west')
    expect(within(eu).getAllByRole('link', { name: /\d\d:\d\d/ })[0].getAttribute('href')).toMatch(/^\/schedules\?schedule=customer_sync%2Feu_hourly&run=./)
    expect(within(eu).getByRole('link', { name: /Open pipeline/ })).toHaveAttribute('href', '/pipelines/customer_sync')

    await user.click(within(eu).getByRole('button', { name: /us_hourly/ }))
    expect(await panel('us_hourly')).toHaveTextContent('Paused')
    expect(router.state.location.search).toBe('?schedule=customer_sync%2Fus_hourly')
    await user.click(within(await panel('us_hourly')).getByRole('button', { name: 'Close' }))
    await waitFor(() => expect(screen.queryByRole('dialog', { name: 'us_hourly' })).not.toBeInTheDocument())
    expect(router.state.location.search).toBe('')
  })
})

describe('Schedules on the API', () => {
  it('pauses with the reason and resumes through the API', async () => {
    const api = fakeApi()
    const { user } = await renderAt('/schedules')
    await onSource('live')
    await waitFor(() => expect(rows()).toHaveLength(1))
    expect(rowOf('nightly')).toHaveTextContent('Not yet')

    await user.click(within(rowOf('nightly')).getByRole('button', { name: /^Pause/ }))
    await pauseForm()
    await user.type(screen.getByLabelText(/Reason/), 'db maintenance{Enter}')
    await toastSays('1 schedule paused. Manual runs still work.')
    expect(api.sent('POST', /^\/schedules\/orders_sync\/nightly\/pause$/)[0].body).toEqual({ reason: 'db maintenance' })
    await waitFor(() => expect(rowOf('nightly')).toHaveTextContent('db maintenance'))

    await user.click(within(rowOf('nightly')).getByRole('button', { name: /Resume/ }))
    await toastSays(/orders_sync \/ nightly resumed/)
    expect(api.sent('POST', /^\/schedules\/orders_sync\/nightly\/resume$/)).toHaveLength(1)
  })

  it('shows the fire times after the next one, and asks the API for the scheduled runs', async () => {
    const api = fakeApi()
    await renderAt('/schedules?schedule=orders_sync%2Fnightly')
    await onSource('live')
    expect(await panel('nightly')).toHaveTextContent(/(\w+ )*\d\d:\d\d, (\w+ )*\d\d:\d\d/)
    await waitFor(() => expect(api.sent('GET', /^\/executions$/).some((c) => c.query.triggered_by === 'schedule' && c.query.pipeline === 'orders_sync')).toBe(true))
  })

  it('says when the runs of a schedule could not be read', async () => {
    const api = fakeApi()
    await renderAt('/schedules')
    await onSource('live')
    api.fail('GET', /^\/executions$/, 502, { detail: 'The manager is unavailable' })
    await waitFor(() => expect(rows()).toHaveLength(1))
    rowOf('nightly').click()
    expect(await within(await panel('nightly')).findByRole('alert')).toHaveTextContent('The runs could not be read')
  })

  it('links the last run of a schedule', async () => {
    const api = fakeApi()
    api.db.schedules[0].last_execution_id = 'e-done-0002'
    await renderAt('/schedules')
    await onSource('live')
    await waitFor(() => expect(within(rowOf('nightly')).getByRole('link', { name: /ago/ })).toHaveAttribute('href', '/schedules?run=e-done-0002'))
  })

  it.each([
    ['pausing', false],
    ['resuming', true],
  ])('says what the API refused when %s', async (_, paused) => {
    const api = fakeApi()
    api.fail('POST', /\/(pause|resume)$/, 404, { detail: 'No such schedule' })
    api.db.schedules[0].paused = paused
    const { user } = await renderAt('/schedules')
    await onSource('live')
    await waitFor(() => expect(rows()).toHaveLength(1))
    await user.click(within(rowOf('nightly')).getByRole('button', { name: paused ? /Resume/ : /^Pause/ }))
    if (!paused) await user.click(within(await pauseForm()).getByRole('button', { name: 'Pause' }))
    await toastSays(/No such schedule/)
  })

  it('says when no schedule is declared', async () => {
    fakeApi({ seed: false })
    await renderAt('/schedules')
    await onSource('live')
    expect(await screen.findByText('No pipeline has a schedule')).toBeInTheDocument()
  })
})
