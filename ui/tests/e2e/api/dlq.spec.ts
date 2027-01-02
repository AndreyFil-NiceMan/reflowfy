// The queue of the DLQ on a deployment: its rows, starting and cancelling one, and what a refusal
// leaves behind. The clocks stand at a Thursday noon, UTC.
import type { Page } from '@playwright/test'
import { dlqRow as row, execution } from '../../fake/api'
import { expect, open, stopClocks, test, titled, toast } from '../fixtures'

test.use({ timezoneId: 'UTC', seed: false })

const NOON = Date.parse('2026-12-17T12:00:00Z')
/** A time as the API writes it, `minutes` from noon. */
const at = (minutes: number) => new Date(NOON + minutes * 60_000).toISOString().replace('Z', '')

const dlqRow = (over: Parameters<typeof row>[0]) => row({ scheduled_at: at(10), created_at: at(-3), ...over })

test.beforeEach(({ page, api }) => stopClocks(page, api, NOON))

const list = (page: Page) => page.getByRole('tabpanel')
const rows = (page: Page) => list(page).locator('tbody').getByRole('row')
const entry = (page: Page, name: string | RegExp) => rows(page).filter({ hasText: name })
const tab = (page: Page, name: RegExp) => page.getByRole('tab', { name })
const ask = (page: Page) => page.getByRole('dialog', { name: 'Cancel this queued run?' })
const run = (page: Page, name: string) => entry(page, name).getByRole('button', { name: 'Run now' })

test('the page waits for the queue, then says that nothing is queued and offers to queue a run', async ({ page, server }) => {
  const release = server.hold('GET', /^\/dlq\/jobs$/)
  await open(page, '/dlq', server)
  await expect(page.getByLabel('Loading').first()).toBeVisible()
  await expect(page.getByText('Nothing queued')).toBeHidden()
  release()
  await expect(page.getByText('Nothing queued')).toBeVisible()
  await titled(page, 'DLQ')
  await expect(tab(page, /Queued/)).toHaveText('Queued 0')
  await expect(list(page).getByRole('link', { name: 'Queue a run' })).toBeVisible()
})

test('queueing a run opens Pipelines, from the top of the page and from an empty list', async ({ page, server }) => {
  for (const n of [0, 1]) {
    await open(page, '/dlq', server)
    await page.getByRole('link', { name: 'Queue a run' }).nth(n).click()
    await expect(page).toHaveURL(/#\/pipelines$/)
    await titled(page, 'Pipelines')
  }
})

test('the queue is soonest first, with what each run was given', async ({ page, api, server }) => {
  api.db.dlq = [
    dlqRow({ id: 1, pipeline_name: 'tomorrow', scheduled_at: at(24 * 60), rate_limit: 0, record_rate_limit: 30_000, reason: 'after the CRM fix' }),
    dlqRow({ id: 2, pipeline_name: 'soon', rate_limit: 60, job_payload: { region: 'us', records: [{ id: 1 }, { id: 2 }] } }),
    // The same time: the order of their ids.
    dlqRow({ id: 4, pipeline_name: 'twin_b', scheduled_at: at(30) }),
    dlqRow({ id: 3, pipeline_name: 'twin_a', scheduled_at: at(30), record_rate_limit: 0 }),
    // It was tried, and waits for the next try.
    dlqRow({ id: 5, pipeline_name: 'overdue', scheduled_at: at(-2), error_message: "Pipeline 'overdue' not found", reason: 'nightly gap' }),
  ]
  await open(page, '/dlq', server)
  const cells = (n: number) => rows(page).locator(`td:nth-child(${n})`)
  await expect(cells(1)).toHaveText(['Today 11:58Due: starts on the next poll', 'Today 12:10in 10 min', 'Today 12:30in 30 min', 'Today 12:30in 30 min', 'Tomorrow 12:00in 24 h 00'])
  await expect(cells(2)).toHaveText([/^overdue/, 'soonqueued 3 min ago', /^twin_a/, /^twin_b/, /^tomorrow/])
  await expect(cells(3).nth(1)).toHaveText('region=usrecords=2 pushed')
  await expect(cells(4)).toHaveText(['Pipeline’s own', '60 jobs / min', 'No limit on records', 'Pipeline’s own', 'No limit on jobs30,000 records / min'])
  await expect(cells(5)).toHaveText(["nightly gapDid not start: Pipeline 'overdue' not found", 'None given', 'None given', 'None given', 'after the CRM fix'])
  await expect(tab(page, /Queued/)).toHaveText('Queued 5')
  await expect(page.getByRole('complementary', { name: 'Main' }).getByLabel('1 due')).toBeVisible()

  await rows(page).nth(1).getByRole('link', { name: 'soon' }).click()
  await expect(page).toHaveURL(/#\/pipelines\/soon$/)
  await page.goBack()
  await expect(rows(page)).toHaveCount(5)
})

test('a run that comes due says so without a reload', async ({ page, api, server }) => {
  api.db.dlq = [dlqRow({ id: 1 })]
  await open(page, '/dlq', server)
  await expect(rows(page)).toContainText('in 10 min')
  await stopClocks(page, api, NOON + 11 * 60_000)
  await expect(rows(page)).toContainText('Due: starts on the next poll')
})

test.describe('run now', () => {
  test('starts one run however often it is clicked, and the rows keep their places', async ({ page, api, server }) => {
    api.db.dlq = [dlqRow({ id: 7, pipeline_name: 'first' }), dlqRow({ id: 8, pipeline_name: 'second', scheduled_at: at(60) })]
    await open(page, '/dlq', server)
    const release = server.hold('POST', /\/dispatch$/)
    await run(page, 'first').dblclick()
    await expect(entry(page, 'first').getByRole('status')).toHaveText('Starting…')
    release()
    await expect(entry(page, 'first').getByRole('status')).toHaveText('Started')
    await expect(toast(page)).toContainText('Started first now. Open execution')
    expect(api.sent('POST', /\/dispatch$/).map((c) => c.path)).toEqual(['/dlq/jobs/7/dispatch'])
    await expect(rows(page).nth(0)).toContainText('first')
    await expect(rows(page).nth(1)).toContainText('second')
    await expect(tab(page, /Queued/)).toHaveText('Queued 1')

    await entry(page, 'first').getByRole('link', { name: 'Open execution' }).click()
    await expect(page).toHaveURL(/#\/dlq\?run=e-dlq-0009$/)
    await expect(page.getByRole('dialog', { name: 'first', exact: true })).toBeVisible()
    await page.goBack()
    await expect(page.getByRole('dialog', { name: 'first', exact: true })).toBeHidden()
  })

  test('says when no run came of it', async ({ page, api, server }) => {
    api.db.dlq = [dlqRow({ id: 7 })]
    api.fail('POST', /\/dispatch$/, 200, { dispatched_count: 0, execution_id: null, execution_ids: [], message: 'Dispatched 0 job(s)' })
    await open(page, '/dlq', server)
    await run(page, 'orders_sync').click()
    await expect(toast(page)).toContainText('The DLQ job started no run')
  })

  test('refused, and still queued, it can be tried again', async ({ page, api, server }) => {
    api.db.dlq = [dlqRow({ id: 7 })]
    const heal = api.fail('POST', /\/dispatch$/, 400, { detail: 'Job 7 could not start: region is required' })
    await open(page, '/dlq', server)
    await run(page, 'orders_sync').click()
    await expect(toast(page)).toContainText('Job 7 could not start: region is required (400)')
    heal()
    await run(page, 'orders_sync').click()
    await expect(entry(page, 'orders_sync').getByRole('status')).toHaveText('Started')
  })

  test('started or cancelled elsewhere meanwhile, the row says that it is not queued any more', async ({ page, api, server }) => {
    api.db.dlq = [dlqRow({ id: 7 })]
    await open(page, '/dlq', server)
    await expect(rows(page)).toHaveCount(1)
    api.db.dlq[0].status = 'cancelled'
    await run(page, 'orders_sync').click()
    await expect(toast(page)).toContainText('is not pending')
    await expect(entry(page, 'orders_sync').getByRole('status')).toHaveText('Not queued any more')
    await expect(entry(page, 'orders_sync').getByRole('link', { name: 'Open execution' })).toHaveCount(0)
    await expect(tab(page, /Archive/)).toHaveText('Archive 1')
  })

  test('without an answer it says that it is not known whether the run started', async ({ page, api, server }) => {
    api.db.dlq = [dlqRow({ id: 7 })]
    await open(page, '/dlq', server)
    await expect(rows(page)).toHaveCount(1)
    await server.down()
    await run(page, 'orders_sync').click()
    await expect(toast(page)).toContainText('it is not known whether this was done')
  })
})

test.describe('cancel', () => {
  test('asks first, and keeping it sends nothing', async ({ page, api, server }) => {
    api.db.dlq = [dlqRow({ id: 7, job_payload: { region: 'us', records: [1, 2, 3] } })]
    await open(page, '/dlq', server)
    await rows(page).getByRole('button', { name: 'Cancel…' }).click()
    await expect(ask(page)).toContainText('orders_sync with these parameters will not start.')
    await expect(ask(page)).toContainText('region=us')
    await expect(ask(page)).toContainText('records=3 pushed')
    await ask(page).getByRole('button', { name: 'Keep it' }).click()
    await expect(ask(page)).toBeHidden()
    await rows(page).getByRole('button', { name: 'Cancel…' }).click()
    await page.keyboard.press('Escape')
    await expect(ask(page)).toBeHidden()
    expect(api.sent('DELETE', /./)).toHaveLength(0)
    await expect(run(page, 'orders_sync')).toBeVisible()
  })

  test('cancels one entry once, and it is in the archive', async ({ page, api, server }) => {
    api.db.dlq = [dlqRow({ id: 7, reason: 'not needed now' }), dlqRow({ id: 8, pipeline_name: 'other', scheduled_at: at(60) })]
    await open(page, '/dlq', server)
    await entry(page, 'orders_sync').getByRole('button', { name: 'Cancel…' }).click()
    const release = server.hold('DELETE', /^\/dlq/)
    await ask(page).getByRole('button', { name: 'Cancel run' }).click()
    await expect(ask(page).getByRole('button', { name: 'Cancelling…' })).toBeDisabled()
    release()
    await expect(ask(page)).toBeHidden()
    await expect(toast(page)).toContainText('Queued orders_sync run cancelled and archived.')
    await expect(entry(page, 'orders_sync').getByRole('status')).toHaveText('Cancelled')
    expect(api.sent('DELETE', /./).map((c) => c.path)).toEqual(['/dlq/jobs/7'])

    // Its row leaves with the list, and Back does not go through the tabs.
    await tab(page, /Archive/).click()
    await expect(page).toHaveURL(/#\/dlq\?tab=archive$/)
    await expect(entry(page, 'not needed now')).toContainText('Cancelled')
    await tab(page, /Queued/).click()
    await expect(page).toHaveURL(/#\/dlq$/)
    await expect(rows(page)).toHaveCount(1)
    await expect(rows(page)).toContainText('other')
  })

  test('refused because it started meanwhile, it closes and says so', async ({ page, api, server }) => {
    api.db.dlq = [dlqRow({ id: 7 })]
    await open(page, '/dlq', server)
    await rows(page).getByRole('button', { name: 'Cancel…' }).click()
    api.fail('DELETE', /^\/dlq/, 400, { detail: "Cannot cancel job with status 'completed'" })
    Object.assign(api.db.dlq[0], { status: 'completed', processed_at: at(0), execution_id: 'e-1' })
    await ask(page).getByRole('button', { name: 'Cancel run' }).click()
    await expect(toast(page)).toContainText("Cannot cancel job with status 'completed' (400)")
    await expect(ask(page)).toBeHidden()
    await expect(rows(page).getByRole('status')).toHaveText('Not queued any more')
  })

  test('another entry can be asked about while the first is being cancelled', async ({ page, api, server }) => {
    api.db.dlq = [dlqRow({ id: 7, pipeline_name: 'first' }), dlqRow({ id: 8, pipeline_name: 'second', scheduled_at: at(60) })]
    await open(page, '/dlq', server)
    const release = server.hold('DELETE', /^\/dlq/)
    await entry(page, 'first').getByRole('button', { name: 'Cancel…' }).click()
    await ask(page).getByRole('button', { name: 'Cancel run' }).click()
    await page.keyboard.press('Escape')
    await expect(entry(page, 'first').getByRole('status')).toHaveText('Cancelling…')
    await entry(page, 'second').getByRole('button', { name: 'Cancel…' }).click()
    await expect(ask(page).getByRole('button', { name: 'Cancel run' })).toBeEnabled()
    release()
    await expect(toast(page)).toContainText('Queued first run cancelled')
    // The answer for the first does not close the question about the second.
    await expect(ask(page)).toContainText('second')
    await ask(page).getByRole('button', { name: 'Keep it' }).click()
    await expect(run(page, 'second')).toBeVisible()
  })

  test('a row that is being started keeps saying so through a change of tab', async ({ page, api, server }) => {
    api.db.dlq = [dlqRow({ id: 7 })]
    await open(page, '/dlq', server)
    const release = server.hold('POST', /\/dispatch$/)
    await run(page, 'orders_sync').click()
    await tab(page, /Archive/).click()
    await expect(page.getByText('The archive is empty')).toBeVisible()
    await tab(page, /Queued/).click()
    await expect(rows(page).getByRole('status')).toHaveText('Starting…')
    release()
    await expect(rows(page).getByRole('status')).toHaveText('Started')
  })
})

test('a long parameter is cut in the row and opened whole', async ({ page, api, server }) => {
  api.db.dlq = [dlqRow({ id: 7, job_payload: { ids: Array.from({ length: 800 }, (_, i) => 100_000 + i) } })]
  await open(page, '/dlq', server)
  await expect(rows(page)).toHaveCount(1)
  await expect(list(page)).not.toContainText('100799')
  await rows(page).getByRole('button', { name: /ids/ }).click()
  await expect(page.getByRole('dialog', { name: 'ids' })).toContainText('100799')
  await page.keyboard.press('Escape')
  await expect(page.getByRole('dialog', { name: 'ids' })).toBeHidden()
})

test('more than the console reads: it says how many there are, and that the others start too', async ({ page, api, server }) => {
  api.db.dlq = Array.from({ length: 503 }, (_, i) => dlqRow({ id: i + 1, pipeline_name: 'bulk', created_at: at(-i - 1) }))
  await open(page, '/dlq', server)
  await expect(tab(page, /Queued/)).toHaveText('Queued 503')
  await expect(list(page)).toContainText('Showing 500 of 503. These were queued last. The others start at their time too.')
  await expect(rows(page)).toHaveCount(500)
  expect(api.sent('GET', /^\/dlq\/jobs$/).slice(0, 3).map((c) => c.query)).toEqual(
    expect.arrayContaining([
      { status_filter: 'pending', limit: '500', compact: 'true' },
      { status_filter: 'completed', limit: '200', compact: 'true' },
      { status_filter: 'cancelled', limit: '200', compact: 'true' },
    ]),
  )
})

test('a run opened from the queue stands at a link that can be opened again', async ({ page, api, server }) => {
  api.db.executions = [execution({ execution_id: 'e-linked-1', pipeline_name: 'linked', created_at: at(-9), updated_at: at(-1) })]
  await open(page, '/dlq?run=e-linked-1', server)
  await expect(page.getByRole('dialog', { name: 'linked' })).toBeVisible()
  await page.reload()
  await expect(page.getByRole('dialog', { name: 'linked' })).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(page).toHaveURL(/#\/dlq$/)
})
