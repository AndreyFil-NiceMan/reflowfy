import { screen, waitFor, within } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { SCHEDULES } from '../../src/api/mockData'
import { ago, execution, fakeApi, noApi, SCHEDULE } from './fakeApi'
import { closeToasts, onSource, renderAt, titled, toastSays } from './render'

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
    expect(within(await pauseForm()).queryByRole('checkbox')).not.toBeInTheDocument()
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

  it('moves a schedule on when its time has come', async () => {
    noApi()
    await renderAt('/schedules')
    await onSource('mock')
    const nextOf = () => rowOf('eu_hourly').querySelectorAll('td')[2].textContent
    const before = nextOf()
    // The app's own copy: it is made when the module loads.
    const mock = await import('../../src/api/mockData')
    const at = Date.parse(mock.SCHEDULES.find((s) => s.schedule_name === 'eu_hourly')!.next_run_at) + 1000
    vi.spyOn(Date, 'now').mockReturnValue(at)
    await waitFor(
      () => {
        expect(nextOf()).not.toBe(before)
        expect(nextOf()).toMatch(/^in 59 min/)
      },
      { timeout: 5000 },
    )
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
    await waitFor(() => expect(api.sent('GET', /^\/executions\/page$/).some((c) => c.query.triggered_by === 'schedule' && c.query.pipeline === 'orders_sync')).toBe(true))
  })

  it('says when the runs of a schedule could not be read', async () => {
    const api = fakeApi()
    await renderAt('/schedules')
    await onSource('live')
    api.fail('GET', /^\/executions\/page$/, 502, { detail: 'The manager is unavailable' })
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

  it('keeps the form and its reason when a pause is refused, and checks the length', async () => {
    const api = fakeApi()
    const heal = api.fail('POST', /\/pause$/, 502, {})
    const { user } = await renderAt('/schedules')
    await onSource('live')
    await waitFor(() => expect(rows()).toHaveLength(1))
    await user.click(within(rowOf('nightly')).getByRole('button', { name: /^Pause/ }))
    const form = await pauseForm()
    await user.click(screen.getByLabelText(/Reason/))
    await user.paste('x'.repeat(501))
    expect(form).toHaveTextContent('Keep it to 500 characters; this is 501.')
    await user.keyboard('{Enter}')
    expect(api.sent('POST', /\/pause$/)).toHaveLength(0)

    await user.clear(screen.getByLabelText(/Reason/))
    await user.type(screen.getByLabelText(/Reason/), ' db maintenance {Enter}')
    await toastSays(/The manager is unavailable/)
    expect(screen.getByLabelText(/Reason/)).toHaveValue(' db maintenance ')
    heal()
    await user.click(within(form).getByRole('button', { name: 'Pause' }))
    await toastSays('1 schedule paused.')
    expect(api.sent('POST', /\/pause$/).at(-1)!.body).toEqual({ reason: 'db maintenance' })
    await waitFor(() => expect(screen.queryByRole('dialog', { name: /^Pause/ })).not.toBeInTheDocument())
    await closeToasts(user)
  })

  it('shows a schedule the code no longer declares as one that never runs', async () => {
    const api = fakeApi()
    api.db.schedules.push({ ...SCHEDULE, schedule_name: 'old_name', enabled: false, paused: true, next_run_at: ago(9000), upcoming_runs: [] })
    const { user } = await renderAt('/schedules')
    await onSource('live')
    await waitFor(() => expect(rows()).toHaveLength(2))
    expect(rows()[1]).toHaveTextContent('old_namedaily at 02:00 UTCNot in the code any more')
    expect(within(rows()[1]).queryByRole('button', { name: /Pause|Resume/ })).toBeNull()
    expect(show(/Active/)).toHaveTextContent('1')
    expect(show(/Paused/)).toHaveTextContent('0')

    await user.click(within(rows()[1]).getByRole('button', { name: 'orders_sync' }))
    const old = await panel('old_name')
    expect(old).toHaveTextContent('Not in the code any more')
    expect(old).not.toHaveTextContent('Next runs')
    expect(within(old).queryByRole('button', { name: /Pause|Resume/ })).toBeNull()
  })

  it('says when the address names a schedule there is not', async () => {
    fakeApi()
    await renderAt('/schedules?schedule=nope%2Fx')
    await onSource('live')
    expect(await panel('nope/x')).toHaveTextContent('No schedule named nope/x')
  })

  it('follows the last run as it is pushed, and reads the schedules when one fires', async () => {
    const api = fakeApi()
    api.streams = []
    const run = execution({ execution_id: 'e-tick-0001', pipeline_name: 'orders_sync', triggered_by: 'schedule', state: 'running' })
    await renderAt('/schedules')
    await onSource('live')
    await waitFor(() => expect(rows()).toHaveLength(1))
    await waitFor(() => expect(api.streams).toHaveLength(1))
    Object.assign(api.db.schedules[0], { last_execution_id: 'e-tick-0001', last_execution_state: 'running' })
    api.streams[0].send('executions', [run])
    await waitFor(() => expect(rowOf('nightly')).toHaveTextContent('Running'))
    const asked = api.sent('GET', /^\/schedules$/).length
    api.streams[0].send('executions', [{ ...run, state: 'completed' }])
    await waitFor(() => expect(rowOf('nightly')).toHaveTextContent('Completed'))
    expect(api.sent('GET', /^\/schedules$/)).toHaveLength(asked)
  })

  it('says when no schedule is declared', async () => {
    fakeApi({ seed: false })
    await renderAt('/schedules')
    await onSource('live')
    expect(await screen.findByText('No pipeline has a schedule')).toBeInTheDocument()
  })
})
