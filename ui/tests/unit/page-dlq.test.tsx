import { fireEvent, screen, waitFor, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { ARCHIVE, DLQ } from '../../src/api/mockData'
import { fakeApi, noApi } from './fakeApi'
import { onSource, renderAt, titled, toastSays } from './render'

const panel = () => screen.getByRole('tabpanel')
const rows = () => within(panel()).getAllByRole('row').slice(1)
const rowOf = (text: string) => rows().find((r) => r.textContent?.includes(text))!
const dialog = () => screen.getByRole('dialog')
const tab = (name: RegExp) => screen.getByRole('tab', { name })

/** A datetime-local value an hour from now. */
function inAnHour() {
  const d = new Date(Date.now() + 3_600_000)
  const p = (n: number) => String(n).padStart(2, '0')
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}T${p(d.getHours())}:${p(d.getMinutes())}`
}

async function openForm(user: Awaited<ReturnType<typeof renderAt>>['user']) {
  await user.click(screen.getAllByRole('button', { name: /Queue a run/ })[0])
  expect(dialog()).toHaveTextContent('Queue a run for later')
}

describe('The DLQ on the mock', () => {
  it('lists the queue soonest first and the archive', async () => {
    noApi()
    const { user, router } = await renderAt('/dlq')
    await onSource('mock')
    await titled('DLQ')
    expect(rows()).toHaveLength(DLQ.length)
    expect(rows()[0]).toHaveTextContent('catalog_snapshot')
    expect(rows()[0]).toHaveTextContent('Due: starts on the next poll')
    expect(rowOf('customer_sync')).toHaveTextContent(/in \d/)

    await user.click(tab(/Archive/))
    expect(router.state.location.search).toBe('?tab=archive')
    expect(rows()).toHaveLength(ARCHIVE.length)
    expect(rowOf('legacy_price_feed')).toHaveTextContent('None started')
    expect(within(rowOf('catalog_snapshot')).getByRole('link')).toHaveAttribute('href', `/executions/${ARCHIVE[0].execution_id}`)
    await user.click(tab(/Queued/))
    expect(router.state.location.search).toBe('')
  })

  it('starts a queued run now and links its execution', async () => {
    noApi()
    const { user, router } = await renderAt('/dlq')
    await onSource('mock')
    await user.click(within(rowOf('invoice_export')).getByRole('button', { name: /Run now/ }))
    await toastSays('Started invoice_export now. Open execution')
    expect(rows()).toHaveLength(DLQ.length - 1)
    await user.click(within(screen.getByRole('status')).getByRole('link', { name: 'Open execution' }))
    expect(router.state.location.pathname).toMatch(/^\/executions\//)
  })

  it('cancels a queued run after asking, and keeping it changes nothing', async () => {
    noApi()
    const { user } = await renderAt('/dlq')
    await onSource('mock')
    await user.click(within(rowOf('orders_to_kafka')).getByRole('button', { name: /Cancel/ }))
    expect(dialog()).toHaveTextContent('"filter_status":"inactive"')
    await user.click(within(dialog()).getByRole('button', { name: 'Keep it' }))
    expect(rows()).toHaveLength(DLQ.length)

    await user.click(within(rowOf('orders_to_kafka')).getByRole('button', { name: /Cancel/ }))
    await user.click(within(dialog()).getByRole('button', { name: 'Cancel run' }))
    await toastSays('Queued orders_to_kafka run cancelled and archived.')
    expect(rows()).toHaveLength(DLQ.length - 1)
    expect(tab(/Archive/)).toHaveTextContent(String(ARCHIVE.length + 1))
  })

  it('checks the form before it queues a run', async () => {
    noApi()
    const { user } = await renderAt('/dlq')
    await onSource('mock')
    await openForm(user)
    const payload = screen.getByLabelText(/Params/)
    const submit = () => user.click(within(dialog()).getByRole('button', { name: /Queue run/ }))

    fireEvent.change(payload, { target: { value: '{nope' } })
    await submit()
    expect(screen.getByRole('alert')).toHaveTextContent('Params are not valid JSON')

    fireEvent.change(payload, { target: { value: '{"market": "fr"}' } })
    await submit()
    expect(screen.getByRole('alert')).toHaveTextContent('Choose a pipeline.')

    await user.selectOptions(screen.getByLabelText('Pipeline'), 'catalog_snapshot')
    await submit()
    expect(screen.getByRole('alert')).toHaveTextContent('Choose when it should run.')

    fireEvent.change(screen.getByLabelText('Runs at'), { target: { value: inAnHour() } })
    fireEvent.change(payload, { target: { value: '[1]' } })
    await submit()
    expect(screen.getByRole('alert')).toHaveTextContent('Params must be a JSON object.')

    fireEvent.change(payload, { target: { value: '{"market": "fr"}' } })
    await user.type(screen.getByLabelText(/Note/), 'French prices')
    await submit()
    await toastSays(/^catalog_snapshot queued for /)
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    expect(rows()).toHaveLength(DLQ.length + 1)
    expect(rowOf('French prices')).toHaveTextContent('market')
  })

  it('closes the form without queueing', async () => {
    noApi()
    const { user } = await renderAt('/dlq')
    await onSource('mock')
    await openForm(user)
    await user.click(within(dialog()).getByRole('button', { name: 'Cancel' }))
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
  })
})

describe('The DLQ on the API', () => {
  it('queues, starts and cancels through the API', async () => {
    const api = fakeApi()
    api.db.dlq.push({ id: 8, pipeline_name: 'enrich_users', status: 'cancelled', scheduled_at: '2026-12-01T10:00:00', created_at: '2026-12-01T09:00:00', error_message: '', job_payload: {}, execution_id: null })
    api.db.archive.push({ id: 9, pipeline_name: 'gone', archived_at: '2026-12-02T10:00:00', error_message: 'not registered', job_payload: { a: 1 }, execution_id: null })
    const { user } = await renderAt('/dlq')
    await onSource('live')
    await waitFor(() => expect(rows()).toHaveLength(1))
    expect(tab(/Archive/)).toHaveTextContent('2')

    await openForm(user)
    // The API keeps no note on a DLQ run, so the live form asks for none.
    expect(within(dialog()).queryByLabelText(/^Note/)).not.toBeInTheDocument()
    await user.selectOptions(screen.getByLabelText('Pipeline'), 'orders_sync')
    fireEvent.change(screen.getByLabelText('Runs at'), { target: { value: inAnHour() } })
    fireEvent.change(screen.getByLabelText(/Params/), { target: { value: '{"region": "eu"}' } })
    await user.click(within(dialog()).getByRole('button', { name: /Queue run/ }))
    await toastSays(/^orders_sync queued for /)
    const sent = api.sent('POST', /^\/dlq\/schedule$/)[0].body as Record<string, unknown>
    expect(sent).toMatchObject({ pipeline_name: 'orders_sync', job_payload: { region: 'eu' } })
    expect(sent.delay_minutes).toBeGreaterThanOrEqual(59)
    await waitFor(() => expect(rows()).toHaveLength(2))

    await user.click(within(rows()[0]).getByRole('button', { name: /Run now/ }))
    await toastSays('Started orders_sync now.')
    for (const b of screen.getAllByRole('button', { name: 'Dismiss' })) await user.click(b)
    await waitFor(() => expect(rows()).toHaveLength(1))

    await user.click(within(rows()[0]).getByRole('button', { name: /Cancel/ }))
    await user.click(within(dialog()).getByRole('button', { name: 'Cancel run' }))
    await toastSays('Queued orders_sync run cancelled and archived.')
    expect(api.sent('DELETE', /^\/dlq\/jobs\//)).toHaveLength(1)
    await screen.findByText('Nothing queued')
  })

  it('shows what the API refused', async () => {
    const api = fakeApi()
    api.fail('POST', /\/dispatch$/, 404, { detail: 'DLQ job not found' })
    api.fail('DELETE', /^\/dlq\/jobs\//, 400, { detail: 'Only a pending DLQ job can be cancelled' })
    api.fail('POST', /^\/dlq\/schedule$/, 404, { detail: "Pipeline 'orders_sync' not found" })
    const { user } = await renderAt('/dlq')
    await onSource('live')
    await waitFor(() => expect(rows()).toHaveLength(1))

    await user.click(within(rows()[0]).getByRole('button', { name: /Run now/ }))
    await toastSays(/DLQ job not found/)
    await user.click(screen.getByRole('button', { name: 'Dismiss' }))

    await user.click(within(rows()[0]).getByRole('button', { name: /Cancel/ }))
    await user.click(within(dialog()).getByRole('button', { name: 'Cancel run' }))
    await toastSays(/Only a pending DLQ job can be cancelled/)

    await openForm(user)
    await user.selectOptions(screen.getByLabelText('Pipeline'), 'orders_sync')
    fireEvent.change(screen.getByLabelText('Runs at'), { target: { value: inAnHour() } })
    fireEvent.change(screen.getByLabelText(/Params/), { target: { value: '{}' } })
    await user.click(within(dialog()).getByRole('button', { name: /Queue run/ }))
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent("Pipeline 'orders_sync' not found"))
  })

  it('says when the manager does not answer', async () => {
    const api = fakeApi()
    const { user } = await renderAt('/dlq')
    await onSource('live')
    await waitFor(() => expect(rows()).toHaveLength(1))
    api.fetch.mockImplementation(async () => {
      throw new TypeError('Failed to fetch')
    })
    await user.click(within(rows()[0]).getByRole('button', { name: /Run now/ }))
    await waitFor(() => expect(screen.getByRole('status')).not.toBeEmptyDOMElement())
    await user.click(screen.getByRole('button', { name: 'Dismiss' }))
    await user.click(within(rows()[0]).getByRole('button', { name: /Cancel/ }))
    await user.click(within(dialog()).getByRole('button', { name: 'Cancel run' }))
    await waitFor(() => expect(screen.getByRole('status')).not.toBeEmptyDOMElement())

    await openForm(user)
    await user.selectOptions(screen.getByLabelText('Pipeline'), 'orders_sync')
    fireEvent.change(screen.getByLabelText('Runs at'), { target: { value: inAnHour() } })
    fireEvent.change(screen.getByLabelText(/Params/), { target: { value: '{}' } })
    await user.click(within(dialog()).getByRole('button', { name: /Queue run/ }))
    await waitFor(() => expect(screen.getByRole('alert')).not.toBeEmptyDOMElement())
  })

  it('shows an empty queue and an empty archive', async () => {
    fakeApi({ seed: false })
    const { user } = await renderAt('/dlq')
    await onSource('live')
    expect(await screen.findByText('Nothing queued')).toBeInTheDocument()
    await user.click(within(panel()).getByRole('button', { name: /Queue a run/ }))
    expect(dialog()).toHaveTextContent('Queue a run for later')
    await user.click(within(dialog()).getByRole('button', { name: 'Cancel' }))
    await user.click(tab(/Archive/))
    expect(screen.getByText('The archive is empty')).toBeInTheDocument()
  })
})
