// The demo's jobs and history, at each of the levels a deployment may have (Settings, "Data level").
import type { Page } from '@playwright/test'
import { expect, open, test } from '../fixtures'

const LEVELS = { live: 'Live only (Postgres)', history: 'History (ClickHouse)', telemetry: 'History + telemetry' }

const panel = (page: Page) => page.getByRole('dialog', { name: /^Job / })
const steps = (page: Page) => panel(page).getByRole('region', { name: 'Steps' })
const names = (page: Page) => steps(page).getByRole('listitem').locator('.js-row .js-name')
// By name: the panel of the tab before is still there for a moment.
const jobs = (page: Page) => page.getByRole('dialog').first().getByRole('tabpanel', { name: /^Jobs/ }).locator('tbody').getByRole('row')
const range = (page: Page, name: string) => page.getByRole('group', { name: 'Time range' }).getByRole('button', { name, exact: true })

/** The demo's runs move on every two seconds, but not in a tab that is hidden. */
test.beforeEach(({ page }) => page.addInitScript(() => Object.defineProperty(document, 'hidden', { value: true, configurable: true })))

/** Kept until the page is loaded again: from here on only the address changes. */
async function level(page: Page, name: keyof typeof LEVELS) {
  await open(page, '/settings')
  const choice = page.getByRole('group', { name: 'Data level' }).getByRole('button', { name: LEVELS[name] })
  await choice.click()
  await expect(choice).toHaveAttribute('aria-pressed', 'true')
}

/** The jobs in this state of the newest run of a pipeline. */
async function jobsOf(page: Page, pipeline: string, run: string, state: string) {
  await open(page, `/executions?state=${run}&pipeline=${pipeline}`)
  // The page before (Settings, of `level`) stays until this one is loaded, and has a table too.
  await expect(page.getByRole('heading', { name: 'Executions', level: 1 })).toBeVisible()
  await page.getByRole('table').getByRole('row').filter({ has: page.getByRole('cell') }).first().getByRole('cell').first().click()
  const drawer = page.getByRole('dialog', { name: pipeline, exact: true })
  await drawer.getByRole('tab', { name: /^Jobs/ }).click()
  await drawer.getByRole('button', { name: 'Filter by state' }).click()
  const menu = page.getByRole('dialog', { name: 'Filter by state' })
  await menu.getByRole('checkbox', { name: new RegExp(state) }).click()
  await page.keyboard.press('Escape')
  await expect(menu).toBeHidden()
  await expect(jobs(page).first()).toContainText(state)
}

/** Opens a job of the list, its details unfolded. */
async function openJob(page: Page, nth: number) {
  await jobs(page).nth(nth).getByRole('cell').nth(1).click()
  await expect(panel(page)).toBeVisible()
  await panel(page).getByRole('button', { name: /^Job details/ }).click()
  await expect(panel(page).getByText('Last update')).toBeVisible()
}
const traceId = (page: Page) => panel(page).locator('dt', { hasText: 'Trace ID' })

async function close(page: Page) {
  await page.keyboard.press('Escape')
  await expect(panel(page)).toHaveCount(0)
}

test('with telemetry a failed job is drawn from its trace, down to the send that failed', async ({ page }) => {
  await jobsOf(page, 'fx_rates_ingest', 'failed', 'Failed')
  await openJob(page, 0)
  await expect(traceId(page)).toBeVisible()
  const send = steps(page).getByRole('listitem').filter({ hasText: 'Failed here' })
  await expect(send).toContainText('Send to Kafka')
  await expect(send).toContainText('DestinationError')
  await expect(panel(page).locator('[data-slot=alert]')).toContainText('KafkaTimeoutError')
  await expect(steps(page)).toContainText('Click a step for its details')
})

test('a trace is kept of a few of the quick jobs, and the row draws the rest', async ({ page }) => {
  await jobsOf(page, 'fx_rates_ingest', 'completed', 'Completed')
  const kept: boolean[] = []
  const count = await jobs(page).count()
  for (let i = 0; i < count; i++) {
    await openJob(page, i)
    await expect(names(page).first()).toContainText('Fetch from')
    kept.push((await traceId(page).count()) > 0)
    await close(page)
  }
  expect(kept.filter((k) => !k).length).toBeGreaterThan(count / 2)
})

for (const name of ['live', 'history'] as const)
  test(`without telemetry a job is drawn from its row alone: ${LEVELS[name]}`, async ({ page }) => {
    await level(page, name)
    await jobsOf(page, 'invoice_export', 'failed', 'Failed')
    await openJob(page, 0)
    await expect(traceId(page)).toHaveCount(0)
    await expect(panel(page)).toContainText('RecordValidationError')
    await expect(names(page).first()).toContainText('Fetch from S3')
    await expect(names(page).nth(1)).toContainText('Check records')
  })

test('a job whose every record was sent before shows where they were dropped', async ({ page }) => {
  await jobsOf(page, 'contact_dedup', 'completed', 'Deduplicated')
  await jobs(page).filter({ hasText: '10s' }).first().getByRole('cell').nth(1).click()
  await expect(panel(page)).toContainText('250 already sent')
  await expect(names(page).filter({ hasText: 'Remove duplicates' })).toContainText('250 already sent')
  // It took over nine seconds: the trace of a slow job is always kept.
  await panel(page).getByRole('button', { name: /^Job details/ }).click()
  await expect(traceId(page)).toBeVisible()
})

test('a failed send to an API is traced with what it was given', async ({ page }) => {
  await jobsOf(page, 'customer_sync', 'failed', 'Failed')
  await openJob(page, 0)
  await expect(traceId(page)).toBeVisible()
  await expect(steps(page).getByRole('listitem').filter({ hasText: 'Failed here' })).toContainText('Send to API')
  await expect(names(page).filter({ hasText: 'skipped' })).toHaveCount(1)
})

test('a job that is running, or never ran, has no trace to show', async ({ page }) => {
  await jobsOf(page, 'order_enrichment', 'active', 'Running')
  await openJob(page, 0)
  await expect(traceId(page)).toHaveCount(0)
  await close(page)
  await jobsOf(page, 'order_enrichment', 'cancelled', 'Cancelled')
  await openJob(page, 0)
  await expect(steps(page)).toContainText('Cancelled before it ran.')
  await expect(traceId(page)).toHaveCount(0)
})

test('the logs of a job that has not ended open up to now', async ({ page }) => {
  await jobsOf(page, 'order_enrichment', 'active', 'Running')
  await openJob(page, 0)
  await expect(panel(page).getByRole('link', { name: 'View logs' })).toHaveAttribute('href', /^https:\/\/kibana\.prod-eu\.internal\/app\/discover#\/.*to%3Anow/)
})

test('the errors of longer ranges need a history', async ({ page }) => {
  const first = page.getByRole('region', { name: 'Error types' }).locator('tbody').getByRole('row').first()
  const failed = async () => Number((await first.getByRole('cell').nth(1).innerText()).replaceAll(',', ''))
  await level(page, 'live')
  await open(page, '/errors?range=30d')
  await expect(range(page, '30 days')).toBeDisabled()
  await expect(first).toBeVisible()
  const day = await failed()

  await level(page, 'history')
  await open(page, '/errors')
  await range(page, '7 days').click()
  await expect(page.getByRole('columnheader', { name: 'Per day' })).toBeVisible()
  await expect(first).toBeVisible()
  await expect.poll(failed).toBeGreaterThan(day)
  const week = await failed()
  await range(page, '30 days').click()
  await expect.poll(failed).toBeGreaterThan(week)
})

test('the performance of a pipeline over each range, once there is a history', async ({ page }) => {
  await level(page, 'live')
  await open(page, '/pipelines/customer_sync?tab=performance')
  await expect(page.getByText('Needs analytics (ClickHouse history) on this deployment.')).toBeVisible()

  await level(page, 'history')
  await open(page, '/pipelines/customer_sync?tab=performance')
  const steps = page.getByRole('region', { name: 'Slowest steps' }).locator('tbody').getByRole('row')
  const bars = page.getByRole('region', { name: /^Jobs ended per/ }).getByRole('img').locator('span')
  await expect(steps.filter({ hasText: 'source.fetch' })).toHaveCount(1)
  await expect(steps.filter({ hasText: 'destination.send' })).toHaveCount(1)
  await expect(bars).toHaveCount(7)
  await range(page, '30 days').click()
  await expect(bars).toHaveCount(30)
  await range(page, '24 h').click()
  await expect(bars).toHaveCount(24)
  await expect(page.getByRole('region', { name: 'Jobs ended per hour' })).toBeVisible()
})
