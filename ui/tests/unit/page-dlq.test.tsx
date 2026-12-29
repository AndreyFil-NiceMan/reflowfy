import { act, fireEvent, screen, waitFor, within } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { ARCHIVE, DLQ, EXECUTIONS } from '../../src/api/mockData'
import { shortId } from '../../src/lib/format'
import { ago, archivedRow, dlqRow, execution, fakeApi, noApi, stats } from './fakeApi'
import { closeToasts, onSource, pick, renderAt, titled, toastSays } from './render'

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
    expect(within(rowOf('catalog_snapshot')).getByRole('link')).toHaveAttribute('href', `/dlq?tab=archive&run=${ARCHIVE[0].execution_id}`)
    await user.click(tab(/Queued/))
    expect(router.state.location.search).toBe('')
  })

  it('starts a queued run now and links its execution', async () => {
    noApi()
    const { user, router } = await renderAt('/dlq')
    await onSource('mock')
    await user.click(within(rowOf('invoice_export')).getByRole('button', { name: /Run now/ }))
    await toastSays('Started invoice_export now. Open execution')
    // Its row stays where it was, so the next one does not come under the pointer.
    expect(rows()).toHaveLength(DLQ.length)
    expect(within(rowOf('invoice_export')).getByRole('status')).toHaveTextContent('Started')
    expect(within(rowOf('invoice_export')).queryByRole('button')).toBeNull()
    expect(tab(/Queued/)).toHaveTextContent(String(DLQ.length - 1))
    await user.click(within(screen.getByRole('region', { name: 'Notifications' })).getByRole('link', { name: 'Open execution' }))
    expect(router.state.location.pathname).toBe('/dlq')
    expect(router.state.location.search).toMatch(/^\?run=[0-9a-f-]+$/)
  })

  it('cancels a queued run after asking, and keeping it changes nothing', async () => {
    noApi()
    const { user } = await renderAt('/dlq')
    await onSource('mock')
    await user.click(within(rowOf('orders_to_kafka')).getByRole('button', { name: /Cancel/ }))
    expect(dialog()).toHaveTextContent('filter_status=inactive')
    await user.click(within(dialog()).getByRole('button', { name: 'Keep it' }))
    expect(rows()).toHaveLength(DLQ.length)

    await user.click(within(rowOf('orders_to_kafka')).getByRole('button', { name: /Cancel/ }))
    await user.click(within(dialog()).getByRole('button', { name: 'Cancel run' }))
    await toastSays('Queued orders_to_kafka run cancelled and archived.')
    expect(within(rowOf('orders_to_kafka')).getByRole('status')).toHaveTextContent('Cancelled')
    expect(tab(/Queued/)).toHaveTextContent(String(DLQ.length - 1))
    expect(tab(/Archive/)).toHaveTextContent(String(ARCHIVE.length + 1))
    await user.click(tab(/Archive/))
    await user.click(tab(/Queued/))
    expect(rows()).toHaveLength(DLQ.length - 1)
  })

  it('shows the limits and the reason of queued and archived runs', async () => {
    noApi()
    const { user } = await renderAt('/dlq')
    await onSource('mock')
    expect(rowOf('customer_sync')).toHaveTextContent('60 jobs / min1,200 records / min')
    expect(rowOf('customer_sync')).toHaveTextContent('Re-run US tenant after CRM fix is deployed')
    expect(rowOf('invoice_export')).toHaveTextContent('Pipeline’s own')
    expect(rowOf('orders_to_kafka')).toHaveTextContent('No limit on jobs30,000 records / min')
    await user.click(tab(/Archive/))
    expect(rowOf('legacy_price_feed')).toHaveTextContent('Prices for the EMEA autumn catalogueDid not start: Pipeline')
    expect(rowOf('catalog_snapshot')).not.toHaveTextContent('Did not start')
  })

  it('checks the form before it queues a run', async () => {
    noApi()
    const { user } = await renderAt('/dlq')
    await onSource('mock')
    await openForm(user)
    const submit = () => user.click(within(dialog()).getByRole('button', { name: 'Queue run' }))

    await submit()
    expect(screen.getByRole('alert')).toHaveTextContent('Choose a pipeline.')
    expect(screen.getByLabelText('Pipeline')).toHaveFocus()

    await pick(user, screen.getByLabelText('Pipeline'), /\/customer_sync$/)
    await submit()
    expect(screen.getByRole('alert')).toHaveTextContent('Fix first: tenant.')
    expect(screen.getByLabelText(/^tenant/)).toHaveFocus()
    expect(screen.getByLabelText(/^tenant/)).toHaveAttribute('aria-invalid', 'true')

    await pick(user, screen.getByLabelText(/^tenant/), 'apac')
    fireEvent.change(screen.getByLabelText('Start at'), { target: { value: '2020-01-02T03:04' } })
    await submit()
    expect(screen.getByLabelText('Start at')).toHaveFocus()

    fireEvent.change(screen.getByLabelText('Start at'), { target: { value: inAnHour() } })
    await user.type(screen.getByLabelText(/Record rate limit/), '900')
    await user.type(screen.getByLabelText(/^Reason/), 'APAC contacts')
    await submit()
    await toastSays(/^customer_sync queued for /)
    await waitFor(() => expect(screen.queryByRole('dialog', { name: 'Queue a run for later' })).not.toBeInTheDocument())
    expect(rows()).toHaveLength(DLQ.length + 1)
    expect(rowOf('APAC contacts')).toHaveTextContent('tenant=apac')
    expect(rowOf('APAC contacts')).toHaveTextContent('900 records / min')
  })

  it('starts from an execution, says what could not be copied, and keeps the time and reason', async () => {
    noApi()
    const { user } = await renderAt('/dlq')
    await onSource('mock')
    await openForm(user)
    await user.type(screen.getByLabelText(/^Reason/), 'same again')
    const backfill = EXECUTIONS[0]
    await pick(user, screen.getByLabelText(/^Copy from an execution/), new RegExp(shortId(backfill.execution_id)))
    expect(screen.getByLabelText('Pipeline')).toHaveTextContent(/\/returns_backfill$/)
    expect(screen.getByLabelText(/^from_day/)).toHaveValue('2026-07-01')
    expect(screen.getByLabelText(/Record rate limit/)).toHaveValue('90000')
    // Not declared by the pipeline (and masked): never sent.
    expect(dialog()).toHaveTextContent('Not copied, because returns_backfill does not declare it: api_token.')

    // A push run's records are gone; only their number is known.
    await pick(user, screen.getByLabelText('Pipeline'), /\/order_enrichment$/)
    expect(screen.getByLabelText(/Record rate limit/)).toHaveValue('')
    await pick(user, screen.getByLabelText(/^Copy from an execution/), new RegExp(shortId(EXECUTIONS[3].execution_id)))
    expect(screen.getByLabelText(/^records/)).toHaveValue('')
    expect(dialog()).toHaveTextContent('That run pushed 6,400 records. Only their number is kept, so paste the records again.')
    expect(screen.getByLabelText(/^Reason/)).toHaveValue('same again')
  })

  it('keeps the limits when a pipeline is chosen after them, and drops only the parameters of the one left', async () => {
    noApi()
    const { user } = await renderAt('/dlq')
    await onSource('mock')
    await openForm(user)
    await user.type(screen.getByLabelText(/Job rate limit/), '30')
    await user.type(screen.getByLabelText(/Record rate limit/), '900')
    await pick(user, screen.getByLabelText('Pipeline'), /\/returns_backfill$/)
    expect(screen.getByLabelText(/Job rate limit/)).toHaveValue('30')
    expect(screen.getByLabelText(/Record rate limit/)).toHaveValue('900')
    fireEvent.change(screen.getByLabelText(/^from_day/), { target: { value: '2026-05-05' } })

    await pick(user, screen.getByLabelText('Pipeline'), /\/customer_sync$/)
    await pick(user, screen.getByLabelText('Pipeline'), /\/returns_backfill$/)
    expect(screen.getByLabelText(/^from_day/)).not.toHaveValue('2026-05-05')
    expect(screen.getByLabelText(/Job rate limit/)).toHaveValue('30')
  })

  it('changes nothing when the same pipeline or the same run is chosen again', async () => {
    noApi()
    const { user } = await renderAt('/dlq')
    await onSource('mock')
    await openForm(user)
    const run = new RegExp(shortId(EXECUTIONS[0].execution_id))
    await pick(user, screen.getByLabelText(/^Copy from an execution/), run)
    fireEvent.change(screen.getByLabelText(/^from_day/), { target: { value: '2026-05-05' } })
    await pick(user, screen.getByLabelText('Pipeline'), /\/returns_backfill$/)
    expect(screen.getByLabelText(/^from_day/)).toHaveValue('2026-05-05')
    expect(screen.getByLabelText(/^Copy from an execution/)).toHaveTextContent(run)
    await pick(user, screen.getByLabelText(/^Copy from an execution/), run)
    expect(screen.getByLabelText(/^from_day/)).toHaveValue('2026-05-05')
  })

  it.each(['Cancel', 'Close'])('asks before %s discards what was typed in the form', async (button) => {
    noApi()
    const { user } = await renderAt('/dlq')
    await onSource('mock')
    await openForm(user)
    await user.click(within(dialog()).getByRole('button', { name: button }))
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())

    await openForm(user)
    await user.type(screen.getByLabelText(/^Reason/), 'later')
    await user.click(within(dialog()).getByRole('button', { name: button }))
    expect(screen.getByRole('dialog', { name: 'Discard what you typed?' })).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Discard' }))
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
    await openForm(user)
    expect(screen.getByLabelText(/^Reason/)).toHaveValue('')
  })

  it('queues an archived run again, and says when its pipeline is gone', async () => {
    noApi()
    const { user } = await renderAt('/dlq?tab=archive')
    await onSource('mock')
    await user.click(within(rowOf('legacy_price_feed')).getByRole('button', { name: /Queue again/ }))
    expect(dialog()).toHaveTextContent('legacy_price_feed is not registered any more.')
    await user.click(within(dialog()).getByRole('button', { name: 'Close' }))

    await user.click(within(rowOf('returns_backfill')).getByRole('button', { name: /Queue again/ }))
    expect(screen.getByLabelText(/^from_day/)).toHaveValue('2026-06-01')
    expect(screen.getByLabelText(/Job rate limit/)).toHaveValue('300')
    expect(screen.getByLabelText(/^Reason/)).toHaveValue('Backfill window moved to Q3; replaced by a direct run')
    fireEvent.change(screen.getByLabelText(/^to_day/), { target: { value: '2026-07-15' } })
    await user.click(within(dialog()).getByRole('button', { name: 'Queue run' }))
    await toastSays(/^returns_backfill queued for /)
    await user.click(tab(/Queued/))
    expect(rowOf('returns_backfill')).toHaveTextContent('to_day=2026-07-15')
    expect(rowOf('returns_backfill')).toHaveTextContent('300 jobs / min')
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
  it('says what the manager warned of when a run was queued', async () => {
    const api = fakeApi()
    api.db.pipelines[0].parameters = []
    api.db.warnings = ["parameters ignored, not declared by orders_sync: 'colour' (did you mean 'color'?)"]
    const { user } = await renderAt('/dlq')
    await onSource('live')
    await openForm(user)
    await pick(user, screen.getByLabelText('Pipeline'), /\/orders_sync$/)
    fireEvent.change(screen.getByLabelText(/^Parameters/), { target: { value: '{"colour": 9007199254740993}' } })
    await user.click(within(dialog()).getByRole('button', { name: /Queue run/ }))
    await toastSays(/did you mean 'color'/)
    expect(api.sent('POST', /^\/dlq\/schedule$/)[0].text).toContain('"job_payload":{"colour":9007199254740993}')
  })

  it('queues, starts and cancels through the API', async () => {
    const api = fakeApi()
    api.db.dlq.push(dlqRow({ id: 8, pipeline_name: 'enrich_users', status: 'cancelled', scheduled_at: '2026-12-01T10:00:00', created_at: '2026-12-01T09:00:00' }))
    api.db.archive.push(archivedRow({ id: 9, pipeline_name: 'gone', archived_at: '2026-12-02T10:00:00', error_message: 'not registered', job_payload: { a: 1 } }))
    const { user } = await renderAt('/dlq')
    await onSource('live')
    await waitFor(() => expect(rows()).toHaveLength(1))
    expect(tab(/Archive/)).toHaveTextContent('2')

    await openForm(user)
    await pick(user, screen.getByLabelText('Pipeline'), /\/orders_sync$/)
    await pick(user, screen.getByLabelText(/^region/), 'eu')
    fireEvent.change(screen.getByLabelText('Start at'), { target: { value: inAnHour() } })
    await user.type(screen.getByLabelText(/Job rate limit/), '0')
    await user.type(screen.getByLabelText(/^Reason/), 'after the fix')
    await user.click(within(dialog()).getByRole('button', { name: /Queue run/ }))
    await toastSays(/^orders_sync queued for /)
    const sent = api.sent('POST', /^\/dlq\/schedule$/)[0].body as Record<string, unknown>
    expect(sent).toMatchObject({ pipeline_name: 'orders_sync', job_payload: { region: 'eu', limit: 100 }, rate_limit: 0, reason: 'after the fix' })
    expect(sent).not.toHaveProperty('record_rate_limit')
    expect(sent.delay_minutes).toBeGreaterThanOrEqual(59)
    await waitFor(() => expect(rows()).toHaveLength(2))

    await user.click(within(rows()[0]).getByRole('button', { name: /Run now/ }))
    await toastSays('Started orders_sync now.')
    await closeToasts(user)
    await waitFor(() => expect(tab(/Queued/)).toHaveTextContent('1'))

    await user.click(within(rows()[1]).getByRole('button', { name: /Cancel/ }))
    await user.click(within(dialog()).getByRole('button', { name: 'Cancel run' }))
    await toastSays('Queued orders_sync run cancelled and archived.')
    expect(api.sent('DELETE', /^\/dlq\/jobs\//)).toHaveLength(1)
    await user.click(tab(/Archive/))
    await user.click(tab(/Queued/))
    await screen.findByText('Nothing queued')
  })

  it('sends one request for an entry, and keeps the next one from under the pointer', async () => {
    const api = fakeApi()
    api.db.dlq.push(dlqRow({ id: 8, pipeline_name: 'enrich_users', scheduled_at: ago(-60) }))
    const { user } = await renderAt('/dlq')
    await onSource('live')
    await waitFor(() => expect(rows()).toHaveLength(2))
    await user.dblClick(within(rowOf('orders_sync')).getByRole('button', { name: /Run now/ }))
    expect(within(rowOf('orders_sync')).getByRole('status')).toHaveTextContent(/Start/)
    await toastSays('Started orders_sync now.')
    expect(rows()[0]).toHaveTextContent('orders_sync')
    expect(within(rows()[0]).getByRole('link', { name: 'Open execution' })).toHaveAttribute('href', '/dlq?run=e-dlq-0009')
    expect(api.sent('POST', /\/dispatch$/).map((c) => c.path)).toEqual(['/dlq/jobs/7/dispatch'])
    await closeToasts(user)

    await user.click(within(rowOf('enrich_users')).getByRole('button', { name: /Cancel/ }))
    await user.dblClick(within(dialog()).getByRole('button', { name: 'Cancel run' }))
    await toastSays('Queued enrich_users run cancelled and archived.')
    expect(api.sent('DELETE', /^\/dlq\/jobs\//)).toHaveLength(1)
    expect(rows()[1]).toHaveTextContent('Cancelled')
  })

  it('says at once that an entry was cancelled elsewhere', async () => {
    const api = fakeApi()
    const { user } = await renderAt('/dlq')
    await onSource('live')
    await waitFor(() => expect(rows()).toHaveLength(1))
    api.db.dlq[0].status = 'cancelled'
    await user.click(within(rows()[0]).getByRole('button', { name: /Run now/ }))
    await toastSays(/is not pending/)
    expect(within(rows()[0]).getByRole('status')).toHaveTextContent('Not queued any more')
    expect(tab(/Archive/)).toHaveTextContent('1')
  })

  it('shows how the run of an archived entry stands, or that it was only started', async () => {
    const api = fakeApi()
    const ran = { status: 'completed' as const, processed_at: ago(5) }
    api.db.executions.push(execution({ execution_id: 'e-bad-0001', state: 'failed' }))
    api.db.dlq.push(dlqRow({ id: 8, ...ran, reason: 'went wrong', execution_id: 'e-bad-0001' }))
    api.db.dlq.push(dlqRow({ id: 9, ...ran, reason: 'long ago', execution_id: 'e-old-0001' }))
    await renderAt('/dlq?tab=archive')
    await onSource('live')
    await waitFor(() => expect(rowOf('went wrong')).toHaveTextContent('Failed'))
    expect(rowOf('long ago')).toHaveTextContent('Started')
    expect(panel()).not.toHaveTextContent('Completed')
  })

  it('lists what still waits behind any number of newer entries, and says when a list is cut', async () => {
    const api = fakeApi({ seed: false })
    api.db.dlq = Array.from({ length: 600 }, (_, i) => dlqRow({ id: 10 + i, status: 'completed', created_at: ago(5) }))
    api.db.dlq.push(dlqRow({ id: 1, pipeline_name: 'waits', created_at: ago(9000) }))
    const { user } = await renderAt('/dlq')
    await onSource('live')
    await waitFor(() => expect(rows()).toHaveLength(1))
    expect(rows()[0]).toHaveTextContent('waits')
    expect(panel()).not.toHaveTextContent('Showing')
    expect(tab(/Archive/)).toHaveTextContent('600')
    await user.click(tab(/Archive/))
    expect(panel()).toHaveTextContent('Showing 200 of 600.')
  })

  it('cuts a long parameter, and opens the whole of it', async () => {
    const api = fakeApi()
    const ids = Array.from({ length: 800 }, (_, i) => 100000 + i)
    api.db.dlq[0].job_payload = { ids, records: [{ id: 1 }, { id: 2 }] }
    const { user } = await renderAt('/dlq')
    await onSource('live')
    await waitFor(() => expect(rows()).toHaveLength(1))
    expect(panel()).not.toHaveTextContent('100799')
    await user.click(within(rows()[0]).getByRole('button', { name: /ids/ }))
    expect(await screen.findByRole('dialog', { name: 'ids' })).toHaveTextContent('100799')
    await user.keyboard('{Escape}')
    await user.click(within(rows()[0]).getByRole('button', { name: /Cancel/ }))
    const ask = await screen.findByRole('dialog', { name: 'Cancel this queued run?' })
    expect(ask).toHaveTextContent('records=2 pushed')
    expect(ask).not.toHaveTextContent('100799')
  })

  it('copies a run whose parameters come later, without wiping what was typed', async () => {
    const api = fakeApi()
    api.db.executions.push(execution({ execution_id: 'e-copy-0009', state: 'completed', rate_limit: 45, record_rate_limit: null }))
    const old = api.db.executions.at(-1)!
    api.db.pipelines[0].record_rate_limit = 500
    api.db.stats.set('e-copy-0009', stats(old, { runtime_params: { region: '***', limit: 7, tags: ['postgres://u:***@db/x'], filters: { vip: true } } }))
    const undo = api.fail('GET', /e-copy-0009\/stats$/, 503)
    const { user } = await renderAt('/dlq')
    await onSource('live')
    await waitFor(() => expect(rows()).toHaveLength(1))
    await openForm(user)
    await pick(user, screen.getByLabelText(/^Copy from an execution/), /e-copy-0/)
    expect(screen.getByLabelText(/Job rate limit/)).toHaveValue('45')
    // It went without a record limit, which its pipeline has by now: empty would bring that one in.
    expect(screen.getByLabelText(/Record rate limit/)).toHaveValue('0')
    expect(within(dialog()).getByText('Reading that run’s parameters…')).toBeInTheDocument()
    expect(within(dialog()).getByRole('button', { name: 'Queue run' })).toBeDisabled()
    fireEvent.change(document.getElementById('p-limit')!, { target: { value: '42' } })
    undo()
    await waitFor(() => expect(screen.getByLabelText(/^filters/)).toHaveValue('{"vip":true}'), { timeout: 5000 })
    expect(document.getElementById('p-limit')).toHaveValue('42')
    // Credentials come masked: the fields stay empty and say why.
    expect(screen.getByLabelText(/^region/)).toHaveTextContent('Choose…')
    expect(screen.getByLabelText(/^tags/)).toHaveValue('')
    expect(within(dialog()).getAllByText(/It holds a credential, which is masked here/)).toHaveLength(2)

    await pick(user, screen.getByLabelText(/^region/), 'us')
    await user.click(within(dialog()).getByRole('button', { name: 'Queue run' }))
    await toastSays(/^orders_sync queued for /)
    const [call] = api.sent('POST', /^\/dlq\/schedule$/)
    expect(call.body).toMatchObject({ job_payload: { region: 'us', limit: 42, filters: { vip: true } }, rate_limit: 45 })
    expect(JSON.stringify(call.body)).not.toContain('***')
  })

  it('queues archived pushed records again, but not masked ones', async () => {
    const api = fakeApi()
    const push = { pipeline_name: 'enrich_users', status: 'cancelled' as const, scheduled_at: '2026-12-01T10:00:00', created_at: '2026-12-01T09:00:00' }
    api.db.dlq.push(dlqRow({ id: 8, ...push, reason: 'whole', job_payload: { records: [{ id: 1 }, { id: 2 }] } }))
    api.db.dlq.push(dlqRow({ id: 9, ...push, reason: 'secret', job_payload: { records: [{ id: 1, token: '***' }] } }))
    const { user } = await renderAt('/dlq?tab=archive')
    await onSource('live')
    await waitFor(() => expect(rows()).toHaveLength(2))
    expect(rowOf('whole')).toHaveTextContent('records=2 pushed')
    await user.click(within(rowOf('secret')).getByRole('button', { name: /Queue again/ }))
    expect(await within(dialog()).findByText(/These records held/)).toBeInTheDocument()
    expect(screen.getByLabelText(/^records/)).toHaveValue('')
    expect(dialog()).toHaveTextContent('These records held credentials, which are masked here.')
    await user.click(within(dialog()).getByRole('button', { name: 'Cancel' }))

    await user.click(within(rowOf('whole')).getByRole('button', { name: /Queue again/ }))
    await waitFor(() => expect(screen.getByLabelText(/^records/)).not.toHaveValue(''))
    await user.click(within(dialog()).getByRole('button', { name: 'Queue run' }))
    await toastSays(/^enrich_users queued for /)
    expect(api.sent('POST', /^\/dlq\/schedule$/)[0].body).toMatchObject({ job_payload: { records: [{ id: 1 }, { id: 2 }] }, reason: 'whole' })
  })

  it('reads the pushed records only when a run is queued again, and sends them as they were stored', async () => {
    const api = fakeApi()
    const at = { scheduled_at: '2026-12-01T10:00:00', created_at: '2026-12-01T09:00:00' }
    api.db.dlq.push(dlqRow({ id: 8, ...at, pipeline_name: 'enrich_users', status: 'cancelled', reason: 'taken off', job_payload: { ratio: 2, records: [{ id: 'a' }, { id: 'b' }] } }))
    // The archive counts its own ids.
    api.db.archive.push(archivedRow({ id: 8, pipeline_name: 'enrich_users', reason: 'gave up', job_payload: { records: ['x', 'y', 'z'] } }))
    const { user } = await renderAt('/dlq?tab=archive')
    await onSource('live')
    await waitFor(() => expect(rowOf('gave up')).toHaveTextContent('records=3 pushed'))
    expect(rowOf('taken off')).toHaveTextContent('records=2 pushed')
    for (const c of api.sent('GET', /^\/(dlq|archive)\/jobs/)) expect(c.query.compact).toBe('true')

    const undo = api.fail('GET', /^\/archive\/jobs\/8$/, 502, { detail: 'The manager is unavailable' })
    await user.click(within(rowOf('gave up')).getByRole('button', { name: /Queue again/ }))
    expect(await within(dialog()).findByText(/The 3 records of that run could not be read: The manager is unavailable/)).toBeInTheDocument()
    expect(screen.queryByLabelText(/^records/)).not.toBeInTheDocument()
    await user.click(within(dialog()).getByRole('button', { name: 'Cancel' }))
    undo()

    let answer = () => {}
    const waits = new Promise<void>((r) => (answer = r))
    const real = globalThis.fetch
    globalThis.fetch = async (...a) => {
      if (String(a[0]).endsWith('/dlq/jobs/8')) await waits
      return real(...a)
    }
    await user.click(within(rowOf('taken off')).getByRole('button', { name: /Queue again/ }))
    expect(within(dialog()).getByText('Reading that run’s parameters…')).toBeInTheDocument()
    expect(within(dialog()).getByRole('button', { name: 'Queue run' })).toBeDisabled()
    // Not said of records that are on their way.
    expect(dialog()).not.toHaveTextContent('Only their number is kept')
    await act(async () => answer())
    await waitFor(() => expect(within(dialog()).getByRole('button', { name: 'Queue run' })).toBeEnabled())
    await user.click(within(dialog()).getByRole('button', { name: 'Queue run' }))
    await toastSays(/^enrich_users queued for /)
    expect(api.sent('POST', /^\/dlq\/schedule$/)[0].body).toMatchObject({ job_payload: { ratio: 2, records: [{ id: 'a' }, { id: 'b' }] } })

    await user.click(within(rowOf('gave up')).getByRole('button', { name: /Queue again/ }))
    await waitFor(() => expect((screen.getByLabelText(/^records/) as HTMLTextAreaElement).value).toContain('"z"'))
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
    await closeToasts(user)

    await user.click(within(rows()[0]).getByRole('button', { name: /Cancel/ }))
    await user.click(within(dialog()).getByRole('button', { name: 'Cancel run' }))
    await toastSays(/Only a pending DLQ job can be cancelled/)
    await closeToasts(user)

    await openForm(user)
    await pick(user, screen.getByLabelText('Pipeline'), /\/orders_sync$/)
    await pick(user, screen.getByLabelText(/^region/), 'eu')
    await user.click(within(dialog()).getByRole('button', { name: /Queue run/ }))
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent("Pipeline 'orders_sync' not found"))
  })

  it('says that a run was refused, though its form is closed and another is open', async () => {
    const api = fakeApi()
    api.fail('POST', /^\/dlq\/schedule$/, 404, { detail: 'not today' })
    const { user } = await renderAt('/dlq')
    await onSource('live')
    await openForm(user)
    await pick(user, screen.getByLabelText('Pipeline'), /\/orders_sync$/)
    await pick(user, screen.getByLabelText(/^region/), 'eu')
    let answer = () => {}
    const waits = new Promise<void>((r) => (answer = r))
    const real = globalThis.fetch
    globalThis.fetch = async (...a) => {
      if ((a[1] as RequestInit | undefined)?.method === 'POST') await waits
      return real(...a)
    }
    await user.click(within(dialog()).getByRole('button', { name: /Queue run/ }))
    await user.click(within(dialog()).getByRole('button', { name: 'Close' }))
    await openForm(user)
    await act(async () => answer())
    await toastSays(/orders_sync was not queued: not today/)
    expect(screen.getByRole('dialog', { name: 'Queue a run for later' })).toBeInTheDocument()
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
    await waitFor(() => expect(screen.getByRole('region', { name: 'Notifications' })).not.toBeEmptyDOMElement())
    await closeToasts(user)
    await user.click(within(rows()[0]).getByRole('button', { name: /Cancel/ }))
    await user.click(within(dialog()).getByRole('button', { name: 'Cancel run' }))
    await waitFor(() => expect(screen.getByRole('region', { name: 'Notifications' })).not.toBeEmptyDOMElement())
    await closeToasts(user)

    await openForm(user)
    await pick(user, screen.getByLabelText('Pipeline'), /\/orders_sync$/)
    await pick(user, screen.getByLabelText(/^region/), 'eu')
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
