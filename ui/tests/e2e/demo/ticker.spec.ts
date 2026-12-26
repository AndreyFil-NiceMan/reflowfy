// The demo's engine: runs go forward by themselves, and what is asked of a run that has moved on
// meanwhile is refused. page.clock takes the demo forward.
import type { Page } from '@playwright/test'
import { demoAt, expect, open, openRun, pick, test, toast } from '../fixtures'

test.use({ timezoneId: 'UTC' })

const MIN = 60_000
test.beforeEach(({ page }) => demoAt(page, '2026-12-17T12:02:30Z'))

const run = (page: Page, pipeline: string) => page.getByRole('dialog', { name: pipeline, exact: true })
const states = (page: Page) => page.getByRole('list', { name: 'Jobs by state' })
const hide = (page: Page, yes: boolean) =>
  page.evaluate((h) => {
    Object.defineProperty(document, 'hidden', { get: () => h, configurable: true })
  }, yes)

/** Open the newest run of a pipeline in a state. */
async function newest(page: Page, state: string, pipeline: string) {
  await open(page, `/executions?state=${state}&pipeline=${pipeline}`)
  await openRun(page, page.getByRole('table').getByRole('row').nth(1))
}

/** Start one job of order_enrichment, and open its run while the demo stands still. */
async function startOne(page: Page) {
  await open(page, '/pipelines/order_enrichment/run')
  await page.getByRole('button', { name: 'Insert example strings' }).click()
  await page.getByRole('button', { name: 'Next: when and how' }).click()
  await page.getByRole('button', { name: 'Next: check and start' }).click()
  await hide(page, true)
  await page.getByRole('button', { name: 'Start order_enrichment' }).click()
  await page.getByRole('link', { name: 'Open the run' }).click()
  await expect(run(page, 'order_enrichment')).toContainText('Pending')
}

test('a run that was started is planned, runs and completes', async ({ page }) => {
  await startOne(page)
  await run(page, 'order_enrichment').getByRole('tab', { name: /Jobs/ }).click()
  await expect(run(page, 'order_enrichment').getByRole('tabpanel', { name: /Jobs/ })).toContainText('1–1 of 1')
  await expect(run(page, 'order_enrichment').getByRole('tabpanel', { name: /Jobs/ }).getByRole('row').nth(1)).toContainText('Pending')
  await hide(page, false)
  await page.clock.runFor(MIN)
  await expect(run(page, 'order_enrichment').getByRole('tabpanel', { name: /Jobs/ }).getByRole('row').nth(1)).toContainText('Completed')
  await expect(run(page, 'order_enrichment').getByRole('button', { name: 'Run again' })).toBeVisible()
})

test('a run whose jobs fail ends as failed, and says how many', async ({ page }) => {
  await newest(page, 'running', 'customer_sync')
  const panel = run(page, 'customer_sync')
  await expect(panel).toContainText('Running')
  await page.clock.runFor(8 * MIN)
  await expect(panel.getByText(/^\d+ jobs failed$/)).toBeVisible()
  await expect(panel.getByRole('button', { name: 'Retry failed jobs' })).toBeVisible()
  // Every job is one or the other.
  await expect(states(page).getByRole('button', { name: /Running|Pending|Dispatched/ }).filter({ hasText: /[1-9]/ })).toHaveCount(0)
})

test('a run without failures completes, and a paused one does not move', async ({ page }) => {
  await newest(page, 'running', 'audit_log_archive')
  await page.clock.runFor(5 * MIN)
  await expect(run(page, 'audit_log_archive')).toContainText('Completed')
  await expect(run(page, 'audit_log_archive').getByRole('button', { name: 'Run again' })).toBeVisible()
  await newest(page, 'paused', 'orders_to_kafka')
  const before = await states(page).innerText()
  await page.clock.runFor(MIN)
  expect(await states(page).innerText()).toBe(before)
})

test('the planned schedule run gets its jobs', async ({ page }) => {
  await open(page, '/executions?pipeline=catalog_snapshot&state=pending')
  await openRun(page, page.getByRole('table').getByRole('row').nth(1))
  await page.clock.runFor(MIN)
  await expect(run(page, 'catalog_snapshot')).toContainText('Running')
  await run(page, 'catalog_snapshot').getByRole('tab', { name: /Jobs/ }).click()
  await expect(run(page, 'catalog_snapshot').getByRole('tabpanel', { name: /Jobs/ })).toContainText('of 210')
})

for (const [button, dialog, confirm] of [
  ['Cancel', 'Cancel this execution?', 'Cancel execution'],
  ['Force fail…', 'Force-fail this execution?', 'Mark failed'],
] as const)
  test(`${button} is refused for a run that ended while the question was open`, async ({ page }) => {
    await startOne(page)
    const panel = run(page, 'order_enrichment')
    if (button === 'Cancel') await panel.getByRole('button', { name: button, exact: true }).click()
    else {
      await panel.getByRole('button', { name: 'More' }).click()
      await page.getByRole('menuitem', { name: button }).click()
    }
    const ask = page.getByRole('dialog', { name: dialog })
    await expect(ask).toBeVisible()
    await hide(page, false)
    await page.clock.runFor(MIN)
    await ask.getByRole('button', { name: confirm }).click()
    await expect(toast(page)).toContainText('Execution is already completed')
    await expect(panel).toContainText('Completed')
  })

test('each pipeline’s jobs show what its own source gave them', async ({ page }) => {
  const sources: [state: string, pipeline: string, slice: RegExp][] = [
    ['completed', 'orders_to_kafka', /elastic · search_after \[\d+\] · size 5000/],
    ['running', 'customer_sync', /sql · id >= \d+ AND id < \d+/],
    ['failed', 'invoice_export', /s3 · invoices-raw\/2026-12-15\/part-\d{4}\.csv/],
    ['completed', 'fx_rates_ingest', /api · base=(EUR|USD|GBP|CHF|JPY|SEK)/],
    ['completed', 'contact_dedup', /push · 250 pushed records \(job \d+\)/],
    ['cancelled', 'order_enrichment', /push · 100 pushed records \(job \d+\)/],
    ['running', 'returns_backfill', /sql · id >= \d+ AND id < \d+/],
  ]
  for (const [state, pipeline, slice] of sources) {
    await newest(page, state, pipeline)
    await run(page, pipeline).getByRole('tab', { name: /Jobs/ }).click()
    await run(page, pipeline).getByRole('tabpanel', { name: /Jobs/ }).getByRole('row').nth(1).click()
    const job = page.getByRole('dialog', { name: /^Job / })
    await job.getByText('Job details').click()
    await expect(job).toContainText(slice)
    await page.keyboard.press('Escape')
    await expect(job).toBeHidden()
    await page.keyboard.press('Escape')
    await expect(run(page, pipeline)).toBeHidden()
  }
})

test('the jobs of one state are paged on their own', async ({ page }) => {
  await newest(page, 'failed', 'customer_sync')
  await states(page).getByRole('button', { name: /Failed/ }).click()
  const jobs = run(page, 'customer_sync').getByRole('tabpanel', { name: /Jobs/ })
  await expect(jobs).toContainText('1–20 of 402')
  const first = await jobs.getByRole('row').nth(1).getByRole('button').innerText()
  await jobs.getByRole('button', { name: 'Next page' }).click()
  await expect(jobs).toContainText('21–40 of 402')
  await expect(jobs.locator('tbody').getByRole('row')).toHaveCount(20)
  await expect(jobs.locator('tbody').getByRole('row').filter({ hasText: 'Failed' })).toHaveCount(20)
  await expect(jobs).not.toContainText(first)
})

test('failed jobs that are requeued run again, to the end', async ({ page }) => {
  await open(page, '/executions?state=failed')
  await pick(page, page.getByRole('combobox', { name: 'Pipeline' }), 'fx_rates_ingest')
  await openRun(page, page.getByRole('table').getByRole('row').nth(1))
  await run(page, 'fx_rates_ingest').getByRole('button', { name: 'Retry failed jobs' }).click()
  await page.getByRole('dialog', { name: 'Retry failed jobs' }).getByRole('button', { name: /Requeue/ }).click()
  await expect(toast(page)).toContainText('12 jobs requeued.')
  await page.clock.runFor(2 * MIN)
  await expect(run(page, 'fx_rates_ingest')).toContainText('Completed')
  await expect(states(page).getByRole('button', { name: /Completed/ })).toContainText('12')
})

test('the history is synced every 10 seconds', async ({ page }) => {
  await open(page, '/settings')
  await page.getByRole('group', { name: 'Data level' }).getByRole('button', { name: /history/i }).first().click()
  await open(page, '/errors')
  const synced = page.getByText(/synced \d+ s ago$/)
  await expect(synced).toBeVisible()
  await page.clock.runFor(65_000)
  await expect(synced).toHaveText(/synced ([1-9]|1[0-3]) s ago$/)
})
