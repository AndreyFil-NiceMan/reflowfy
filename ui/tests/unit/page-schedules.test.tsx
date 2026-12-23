import { screen, waitFor, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { SCHEDULES } from '../../src/api/mockData'
import { fakeApi, noApi } from './fakeApi'
import { onSource, renderAt, titled, toastSays } from './render'

const board = () => screen.getByRole('region', { name: 'Next scheduled runs' })
const byPipeline = () => screen.getByRole('region', { name: 'Pause every schedule of a pipeline' })
const boardRows = () => within(board()).getAllByRole('row').slice(1)
const rowOf = (text: string) => boardRows().find((r) => r.textContent?.includes(text))!
const pipelineRow = (name: string) => within(byPipeline()).getAllByRole('row').find((r) => r.textContent?.startsWith(name))!
const dialog = () => screen.getByRole('dialog')
const show = (name: RegExp) => within(screen.getByRole('group', { name: 'Show' })).getByRole('button', { name })

describe('Schedules on the mock', () => {
  it('lists every schedule and filters active and paused ones', async () => {
    noApi()
    const { user } = await renderAt('/schedules')
    await onSource('mock')
    await titled('Schedules')
    expect(boardRows()).toHaveLength(SCHEDULES.length)
    expect(rowOf('us_hourly')).toHaveTextContent('CRM API returning 404')

    await user.click(show(/Paused/))
    expect(boardRows()).toHaveLength(1)
    await user.click(show(/Active/))
    expect(boardRows()).toHaveLength(SCHEDULES.length - 1)
    await user.click(show(/All/))
    expect(boardRows()).toHaveLength(SCHEDULES.length)
  })

  it('pauses one schedule with a reason, and backing out changes nothing', async () => {
    noApi()
    const { user } = await renderAt('/schedules')
    await onSource('mock')
    await user.click(within(rowOf('nightly')).getByRole('button', { name: /Pause/ }))
    expect(dialog()).toHaveTextContent('Pause orders_to_kafka / nightly?')
    await user.type(screen.getByLabelText(/Reason/), 'for another one')
    await user.click(within(dialog()).getByRole('button', { name: 'Back' }))
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()

    await user.click(within(rowOf('nightly')).getByRole('button', { name: /Pause/ }))
    expect(screen.getByLabelText(/Reason/)).toHaveValue('')
    await user.type(screen.getByLabelText(/Reason/), 'Kafka upgrade')
    await user.click(within(dialog()).getByRole('button', { name: /Pause/ }))
    await toastSays('1 schedule paused. Manual runs still work.')
    await waitFor(() => expect(rowOf('nightly')).toHaveTextContent('Kafka upgrade'))
    expect(pipelineRow('orders_to_kafka')).toHaveTextContent('1 · all paused')
  })

  it('resumes one schedule', async () => {
    noApi()
    const { user } = await renderAt('/schedules')
    await onSource('mock')
    await user.click(within(rowOf('us_hourly')).getByRole('button', { name: /Resume/ }))
    await toastSays('customer_sync / us_hourly resumed. It runs at its next cron time, not at once.')
    await user.click(show(/Paused/))
    expect(screen.getByText('No schedule is paused.')).toBeInTheDocument()
  })

  it('pauses and resumes every schedule of a pipeline', async () => {
    noApi()
    const { user } = await renderAt('/schedules')
    await onSource('mock')
    const row = pipelineRow('customer_sync')
    expect(row).toHaveTextContent('2 · 1 paused')

    await user.click(within(row).getByRole('button', { name: /Pause all/ }))
    expect(dialog()).toHaveTextContent('Pause every schedule of customer_sync?')
    await user.click(within(dialog()).getByRole('button', { name: /Pause/ }))
    await toastSays('1 schedule paused. Manual runs still work.')
    await waitFor(() => expect(pipelineRow('customer_sync')).toHaveTextContent('2 · all paused'))
    expect(within(pipelineRow('customer_sync')).getByRole('button', { name: /Pause all/ })).toBeDisabled()

    await user.click(within(pipelineRow('customer_sync')).getByRole('button', { name: /Resume all/ }))
    await toastSays('2 schedules of customer_sync resumed.')
    await waitFor(() => expect(pipelineRow('customer_sync')).toHaveTextContent('2 · all active'))
    expect(within(pipelineRow('customer_sync')).getByRole('button', { name: /Resume all/ })).toBeDisabled()
  })
})

describe('Schedules on the API', () => {
  it('pauses with the reason and resumes through the API', async () => {
    const api = fakeApi()
    const { user } = await renderAt('/schedules')
    await onSource('live')
    await waitFor(() => expect(boardRows()).toHaveLength(1))
    expect(rowOf('nightly')).toHaveTextContent('Not yet')

    await user.click(within(rowOf('nightly')).getByRole('button', { name: /Pause/ }))
    await user.type(screen.getByLabelText(/Reason/), 'db maintenance')
    await user.click(within(dialog()).getByRole('button', { name: /Pause/ }))
    await toastSays('1 schedule paused. Manual runs still work.')
    expect(api.sent('POST', /^\/schedules\/orders_sync\/nightly\/pause$/)[0].body).toEqual({ reason: 'db maintenance' })
    await waitFor(() => expect(rowOf('nightly')).toHaveTextContent('db maintenance'))

    await user.click(within(pipelineRow('orders_sync')).getByRole('button', { name: /Resume all/ }))
    await toastSays('1 schedule of orders_sync resumed.')
    expect(api.sent('POST', /^\/schedules\/orders_sync\/resume$/)).toHaveLength(1)
  })

  it('lists the fire times after the next one', async () => {
    fakeApi()
    await renderAt('/schedules')
    await onSource('live')
    await waitFor(() => expect(rowOf('nightly')).toHaveTextContent(/then (\w+ )*\d\d:\d\d, (\w+ )*\d\d:\d\d/))
  })

  it('links the last run of a schedule', async () => {
    const api = fakeApi()
    api.db.schedules[0].last_execution_id = 'e-done-0002'
    await renderAt('/schedules')
    await onSource('live')
    await waitFor(() => expect(within(rowOf('nightly')).getByRole('link', { name: /ago/ })).toHaveAttribute('href', '/executions/e-done-0002'))
  })

  it('says what the API refused when pausing', async () => {
    const api = fakeApi()
    api.fail('POST', /\/pause$/, 404, { detail: 'No such schedule' })
    const { user } = await renderAt('/schedules')
    await onSource('live')
    await waitFor(() => expect(boardRows()).toHaveLength(1))
    await user.click(within(pipelineRow('orders_sync')).getByRole('button', { name: /Pause all/ }))
    await user.click(within(dialog()).getByRole('button', { name: /Pause/ }))
    await toastSays(/No such schedule/)
  })

  it('says what the API refused when resuming, one or all', async () => {
    const api = fakeApi()
    api.fail('POST', /\/resume$/, 404, { detail: 'No such schedule' })
    api.db.schedules[0].paused = true
    const { user } = await renderAt('/schedules')
    await onSource('live')
    await waitFor(() => expect(boardRows()).toHaveLength(1))
    await user.click(within(rowOf('nightly')).getByRole('button', { name: /Resume/ }))
    await toastSays(/No such schedule/)
    await user.click(screen.getByRole('button', { name: 'Dismiss' }))
    await user.click(within(pipelineRow('orders_sync')).getByRole('button', { name: /Resume all/ }))
    await toastSays(/No such schedule/)
  })

  it('says when no schedule is declared', async () => {
    fakeApi({ seed: false })
    await renderAt('/schedules')
    await onSource('live')
    expect(await screen.findByText('No schedules declared.')).toBeInTheDocument()
  })
})
