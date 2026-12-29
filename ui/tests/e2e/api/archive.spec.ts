// The DLQ's archive on a deployment: what was started, cancelled or given up, and queueing one
// again. The clocks stand at a Thursday noon, UTC.
import type { Page } from '@playwright/test'
import { archivedRow, dlqRow, execution, PIPELINE, PUSH_PIPELINE } from '../../fake/api'
import { expect, open, pick, stopClocks, test, toast } from '../fixtures'

test.use({ timezoneId: 'UTC', seed: false })

const NOON = Date.parse('2026-12-17T12:00:00Z')
const at = (minutes: number) => new Date(NOON + minutes * 60_000).toISOString().replace('Z', '')

test.beforeEach(async ({ page, api }) => {
  await stopClocks(page, api, NOON)
  api.db.pipelines = [structuredClone(PIPELINE), structuredClone(PUSH_PIPELINE)]
})

const list = (page: Page) => page.getByRole('tabpanel')
const rows = (page: Page) => list(page).locator('tbody').getByRole('row')
const entry = (page: Page, name: string) => rows(page).filter({ hasText: name })
const again = (page: Page, name: string) => entry(page, name).getByRole('button', { name: 'Queue again…' })
const form = (page: Page) => page.getByRole('dialog', { name: 'Queue again' })
const queued = { created_at: at(-600), scheduled_at: at(-300) }

test('an empty archive says so, and its tab is in the address', async ({ page, server }) => {
  await open(page, '/dlq', server)
  await page.getByRole('tab', { name: /Archive/ }).click()
  await expect(page.getByText('The archive is empty')).toBeVisible()
  await expect(page.getByRole('tab', { name: /Archive/ })).toHaveText('Archive 0')
  await page.reload()
  await expect(page.getByText('The archive is empty')).toBeVisible()
  // From the keyboard, back to the queue.
  await page.getByRole('tab', { name: /Archive/ }).focus()
  await page.keyboard.press('ArrowLeft')
  await page.keyboard.press('Enter')
  await expect(page.getByText('Nothing queued')).toBeVisible()
})

test('lists runs by when they settled, with how each went', async ({ page, api, server }) => {
  api.db.executions = [execution({ execution_id: 'e-bad-0001', state: 'failed', created_at: at(-120), completed_at: at(-100) })]
  api.db.dlq = [
    dlqRow({ id: 1, ...queued, status: 'completed', processed_at: at(-120), execution_id: 'e-bad-0001', reason: 'went wrong', rate_limit: 30, record_rate_limit: 0 }),
    dlqRow({ id: 2, ...queued, status: 'completed', processed_at: at(-1500), execution_id: 'e-purged-0002', reason: 'long ago' }),
    // Never processed: settled when the row last changed, else when it was due.
    dlqRow({ id: 3, ...queued, status: 'cancelled', updated_at: at(-10), reason: 'changed our mind', job_payload: { region: 'us' } }),
    dlqRow({ id: 4, ...queued, status: 'cancelled', reason: 'an old row' }),
  ]
  api.db.archive = [archivedRow({ id: 5, pipeline_name: 'gone', archived_at: at(-20), reason: 'prices', error_message: "Pipeline 'gone' not found" })]
  await open(page, '/dlq?tab=archive', server)
  const cells = (n: number) => rows(page).locator(`td:nth-child(${n})`)
  await expect(cells(1)).toHaveText(['Today 11:50', 'Today 11:40', 'Today 10:00', 'Today 07:00', 'Yesterday 11:00'])
  await expect(cells(2).first()).toHaveText('orders_syncregion=us')
  // Started is not finished: how the run went is the run's to say, when it is still known.
  await expect(cells(3)).toHaveText(['Cancelled', 'Failed', 'Failed', 'Cancelled', 'Started'])
  await expect(cells(4).nth(2)).toHaveText('30 jobs / minNo limit on records')
  await expect(cells(5)).toHaveText(['changed our mind', "pricesDid not start: Pipeline 'gone' not found", 'went wrong', 'an old row', 'long ago'])
  await expect(cells(6)).toHaveText(['None started', 'None started', /^e-bad/, 'None started', /^e-purg/])

  await cells(6).nth(2).getByRole('link').click()
  await expect(page).toHaveURL(/#\/dlq\?tab=archive&run=e-bad-0001$/)
  await expect(page.getByRole('dialog', { name: 'orders_sync' })).toBeVisible()
  await page.goBack()
  await expect(page).toHaveURL(/#\/dlq\?tab=archive$/)
})

test('a long archive says how many older ones are left out', async ({ page, api, server }) => {
  api.db.dlq = [
    ...Array.from({ length: 202 }, (_, i) => dlqRow({ id: i + 1, ...queued, status: 'completed', processed_at: at(-i) })),
    ...Array.from({ length: 3 }, (_, i) => dlqRow({ id: i + 300, ...queued, status: 'cancelled', processed_at: at(-i) })),
  ]
  api.db.archive = Array.from({ length: 205 }, (_, i) => archivedRow({ id: i + 400, archived_at: at(-i) }))
  await open(page, '/dlq?tab=archive', server)
  await expect(page.getByRole('tab', { name: /Archive/ })).toHaveText('Archive 410')
  await expect(list(page)).toContainText('Showing 403 of 410. Older ones are left out.')
  // The queue itself is whole.
  await page.getByRole('tab', { name: /Queued/ }).click()
  await expect(page.getByText('Nothing queued')).toBeVisible()
  await expect(list(page)).not.toContainText('Showing')
})

test('a run is queued again as it was, with what is changed in the form', async ({ page, api, server }) => {
  api.db.archive = [archivedRow({ id: 5, archived_at: at(-20), reason: 'prices', rate_limit: 30, record_rate_limit: 0, job_payload: { region: 'us', limit: 7, filters: { vip: true }, _dlq_retry: 1, old_name: 'x' } })]
  await open(page, '/dlq?tab=archive', server)
  await again(page, 'prices').click()
  await expect(form(page)).toContainText('orders_sync · filled in from the run archived Today 11:40')
  await expect(form(page).getByLabel(/^region/)).toContainText('us')
  await expect(form(page).getByLabel(/^filters/)).toHaveValue('{"vip":true}')
  await expect(form(page).getByLabel(/Job rate limit/)).toHaveValue('30')
  await expect(form(page).getByLabel(/Record rate limit/)).toHaveValue('0')
  await expect(form(page).getByLabel(/^Reason/)).toHaveValue('prices')
  await expect(form(page)).toContainText('Not copied, because orders_sync does not declare it: old_name.')
  await form(page).getByLabel(/^limit/).fill('9')
  await form(page).getByRole('button', { name: 'Queue run' }).click()
  await expect(toast(page)).toContainText('orders_sync queued for 17/12/2026, 13:00:00.')
  await expect(form(page)).toBeHidden()
  expect(api.sent('POST', /^\/dlq\/schedule$/).map((c) => c.body)).toEqual([
    { pipeline_name: 'orders_sync', job_payload: { region: 'us', limit: 9, filters: { vip: true } }, delay_minutes: 60, rate_limit: 30, record_rate_limit: 0, reason: 'prices' },
  ])
  await expect(page.getByRole('tab', { name: /Queued/ })).toHaveText('Queued 1')
})

test('a run of a pipeline that is gone cannot be queued again', async ({ page, api, server }) => {
  api.db.archive = [archivedRow({ id: 5, pipeline_name: 'gone', archived_at: at(-20) })]
  await open(page, '/dlq?tab=archive', server)
  await again(page, 'gone').click()
  await expect(form(page)).toContainText('gone is not registered any more. Nothing can start it, so it cannot be queued.')
  await expect(form(page).getByRole('button', { name: 'Queue run' })).toHaveCount(0)
  await form(page).getByRole('button', { name: 'Close' }).click()
  await expect(form(page)).toBeHidden()
})

test('pushed records are queued again whole, but never the mask of a credential', async ({ page, api, server }) => {
  const push = { ...queued, pipeline_name: 'enrich_users', status: 'cancelled' as const }
  api.db.dlq = [
    dlqRow({ id: 1, ...push, reason: 'whole', job_payload: { records: [{ id: 1 }, { id: 2 }], ratio: 0.25 } }),
    dlqRow({ id: 2, ...push, reason: 'secret', job_payload: { records: [{ id: 1, token: '***' }] } }),
    dlqRow({ id: 3, ...queued, status: 'cancelled', reason: 'masked', job_payload: { region: '***', tags: ['postgres://u:***@db/x'] } }),
  ]
  await open(page, '/dlq?tab=archive', server)
  await expect(entry(page, 'whole')).toContainText('records=2 pushed')
  await again(page, 'secret').click()
  await expect(form(page)).toContainText('These records held credentials, which are masked here. Paste them again.')
  await expect(form(page).getByLabel(/^records/)).toHaveValue('')
  await form(page).getByRole('button', { name: 'Queue run' }).click()
  await expect(form(page).getByRole('alert').first()).toBeVisible()
  await form(page).getByRole('button', { name: 'Cancel' }).click()

  await again(page, 'whole').click()
  await expect(form(page)).toContainText('Pushes 2 objects.')
  await form(page).getByRole('button', { name: 'Queue run' }).click()
  await expect(toast(page)).toContainText('enrich_users queued for')

  await again(page, 'masked').click()
  await expect(form(page).getByText('It holds a credential, which is masked here')).toHaveCount(2)
  await form(page).getByRole('button', { name: 'Queue run' }).click()
  await expect(form(page).getByRole('alert').first()).toContainText('Fix first: region.')
  await pick(page, form(page).getByLabel(/^region/), 'eu')
  await form(page).getByRole('button', { name: 'Queue run' }).click()
  await expect(form(page)).toBeHidden()

  const sent = api.sent('POST', /^\/dlq\/schedule$/)
  expect(sent.map((c) => (c.body as { job_payload: unknown }).job_payload)).toEqual([
    { records: [{ id: 1 }, { id: 2 }], ratio: 0.25 },
    { region: 'eu', limit: 100 },
  ])
  expect(sent.map((c) => c.text).join()).not.toContain('***')
})

test('the pushed records of a run are read when it is queued again, and it says when they cannot be', async ({ page, api, server }) => {
  api.db.archive = [archivedRow({ id: 5, pipeline_name: 'enrich_users', archived_at: at(-20), reason: 'gave up', job_payload: { ratio: 0.25, records: ['a', 'b', 'c'] } })]
  const undo = api.fail('GET', /^\/archive\/jobs\/5$/, 502, { detail: 'The manager is unavailable' })
  await open(page, '/dlq?tab=archive', server)
  await expect(entry(page, 'gave up')).toContainText('records=3 pushed')
  await again(page, 'gave up').click()
  await expect(form(page)).toContainText('The 3 records of that run could not be read: The manager is unavailable (502). Close this and try again.')
  await expect(form(page).getByRole('button', { name: 'Queue run' })).toBeDisabled()
  await form(page).getByRole('button', { name: 'Cancel' }).click()

  // Closed before the answer came, whichever it is: the form that is open by then reads its own.
  for (const answers of [() => undefined, undo]) {
    const release = server.hold('GET', /^\/archive\/jobs\/5$/)
    await again(page, 'gave up').click()
    await expect(form(page).getByRole('status')).toHaveText('Reading that run’s parameters…')
    await expect(form(page).getByRole('button', { name: 'Queue run' })).toBeDisabled()
    await form(page).getByRole('button', { name: 'Cancel' }).click()
    await expect(form(page)).toBeHidden()
    answers()
    release()
  }

  await again(page, 'gave up').click()
  await expect(form(page)).toContainText('Pushes 3 strings.')
  await form(page).getByRole('button', { name: 'Queue run' }).click()
  await expect(toast(page)).toContainText('enrich_users queued for')
  expect(api.sent('POST', /^\/dlq\/schedule$/).map((c) => c.body)).toEqual([
    { pipeline_name: 'enrich_users', job_payload: { ratio: 0.25, records: ['a', 'b', 'c'] }, delay_minutes: 60, reason: 'gave up' },
  ])
})

test('nothing can be typed over the parameters of a run before they are all there', async ({ page, api, server }) => {
  // It declares no parameters: they are one field of JSON, and what is typed there is all that is sent.
  api.db.pipelines.push({ ...structuredClone(PIPELINE), name: 'plain', parameters: [] })
  api.db.archive = [archivedRow({ id: 5, pipeline_name: 'plain', archived_at: at(-20), reason: 'gave up', job_payload: { region: 'eu', records: ['a', 'b', 'c'] } })]
  const release = server.hold('GET', /^\/archive\/jobs\/5$/)
  await open(page, '/dlq?tab=archive', server)
  await again(page, 'gave up').click()
  await expect(form(page).getByRole('status')).toHaveText('Reading that run’s parameters…')
  const params = form(page).locator('#extra-params')
  await expect(params).toHaveCount(0)
  release()
  await expect(params).toHaveValue(/"region": "eu",\s+"records": \[\s*"a",\s*"b",\s*"c"\s*\]/)
  await params.fill((await params.inputValue()).replace('eu', 'us'))
  await form(page).getByRole('button', { name: 'Queue run' }).click()
  await expect(toast(page)).toContainText('plain queued for')
  expect(api.sent('POST', /^\/dlq\/schedule$/)[0].body).toMatchObject({ job_payload: { region: 'us', records: ['a', 'b', 'c'] } })
})
