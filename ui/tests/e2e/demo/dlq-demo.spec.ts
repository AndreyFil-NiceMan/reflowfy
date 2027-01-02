// The DLQ of the demo: what its own stand-in for the manager does with queued runs.
import type { Page } from '@playwright/test'
import { demoAt, expect, open, test, toast } from '../fixtures'

test.use({ timezoneId: 'UTC' })

const MIN = 60_000
const list = (page: Page) => page.getByRole('tabpanel')
const rows = (page: Page) => list(page).locator('tbody').getByRole('row')
const row = (page: Page, name: string) => rows(page).filter({ hasText: name })
const tab = (page: Page, name: RegExp) => page.getByRole('tab', { name })

test.beforeEach(({ page }) => demoAt(page, '2026-12-17T12:02:30Z'))

test('the queue is soonest first with its limits, and a run comes due as the time goes by', async ({ page }) => {
  await open(page, '/dlq')
  await expect(rows(page).locator('td:nth-child(2)')).toHaveText([/^catalog_snapshot/, /^customer_sync/, /^invoice_export/, /^orders_to_kafka/])
  await expect(row(page, 'catalog_snapshot')).toContainText('Due: starts on the next poll')
  await expect(row(page, 'customer_sync').locator('td:nth-child(4)')).toHaveText('60 jobs / min1,200 records / min')
  await expect(row(page, 'orders_to_kafka').locator('td:nth-child(4)')).toHaveText('No limit on jobs30,000 records / min')
  await expect(row(page, 'customer_sync')).toContainText(/in 3[78] min/)
  await page.clock.fastForward(40 * MIN)
  await expect(row(page, 'customer_sync')).toContainText('Due: starts on the next poll')
  await expect(row(page, 'invoice_export')).not.toContainText('Due')
})

test('run now starts the run with the parameters, limits and reason it was queued with', async ({ page }) => {
  await open(page, '/dlq')
  await row(page, 'customer_sync').getByRole('button', { name: 'Run now' }).click()
  await expect(toast(page)).toContainText('Started customer_sync now.')
  await row(page, 'customer_sync').getByRole('link', { name: 'Open execution' }).click()
  const run = page.getByRole('dialog', { name: 'customer_sync', exact: true })
  await expect(run.getByRole('region', { name: 'Started with' })).toContainText('Re-run US tenant after CRM fix is deployed')
  await run.getByRole('tab', { name: 'Configuration' }).click()
  await expect(run.getByRole('tabpanel', { name: 'Configuration' })).toContainText('us-east')
  await expect(run.getByRole('tabpanel', { name: 'Configuration' })).toContainText('60 jobs / min')
  await expect(run.getByRole('tabpanel', { name: 'Configuration' })).toContainText('1,200 records / min')
  await page.goBack()
  await tab(page, /Archive/).click()
  // The archive says how the run stands, and goes on saying it.
  await expect(rows(page).first()).toContainText('customer_sync')
  await page.clock.runFor(MIN)
  await expect(rows(page).first()).toContainText('Running')
  await page.goto('/#/executions?pipeline=customer_sync')
  await expect(page.getByRole('table').getByRole('row').nth(1)).toContainText('DLQ')
})

test('cancelling every run empties the queue and fills the archive', async ({ page }) => {
  await open(page, '/dlq')
  for (const name of ['catalog_snapshot', 'customer_sync', 'invoice_export', 'orders_to_kafka']) {
    await row(page, name).getByRole('button', { name: 'Cancel…' }).click()
    await page.getByRole('dialog', { name: 'Cancel this queued run?' }).getByRole('button', { name: 'Cancel run' }).click()
    await expect(row(page, name).getByRole('status')).toHaveText('Cancelled')
  }
  await expect(tab(page, /Queued/)).toHaveText('Queued 0')
  await tab(page, /Archive/).click()
  await expect(rows(page)).toHaveCount(7)
  await expect(rows(page).first()).toContainText('orders_to_kafka')
  await expect(rows(page).first()).toContainText('Cancelled')
  await expect(rows(page).first()).toContainText('None started')
  await tab(page, /Queued/).click()
  await expect(page.getByText('Nothing queued')).toBeVisible()
})

test('the archive tells a run that was tried again from one that never started', async ({ page }) => {
  await open(page, '/dlq?tab=archive')
  await expect(rows(page)).toHaveCount(3)
  // Its first try failed, the second one started it.
  await expect(row(page, 'catalog_snapshot')).not.toContainText('Did not start')
  await expect(row(page, 'legacy_price_feed')).toContainText('no longer registered; archived after 3 attempts')
  await row(page, 'legacy_price_feed').getByRole('button', { name: /Queue again/ }).click()
  await expect(page.getByRole('dialog', { name: 'Queue again' })).toContainText('legacy_price_feed is not registered any more.')
  await page.keyboard.press('Escape')
  await row(page, 'catalog_snapshot').getByRole('link').first().click()
  await expect(page.getByRole('dialog', { name: 'catalog_snapshot', exact: true })).toContainText('Completed')
})

test('pushed records wait in the queue whole, and start one job for each hundred', async ({ page }) => {
  await open(page, '/pipelines/order_enrichment/run')
  const form = page.getByRole('dialog', { name: 'Run order_enrichment' })
  await form.getByLabel(/^records/).fill(JSON.stringify(Array.from({ length: 201 }, (_, i) => i)))
  await form.getByRole('button', { name: 'Next: when and how' }).click()
  await form.getByRole('button', { name: 'Later' }).click()
  await form.getByLabel('Start at').fill('2026-12-17T12:10')
  await form.getByRole('button', { name: 'Next: check and start' }).click()
  await form.getByRole('button', { name: 'Queue run' }).click()
  await expect(form).toBeHidden()
  await toast(page).getByRole('link', { name: 'Open DLQ' }).click()
  const mine = row(page, 'order_enrichment')
  await expect(mine).toContainText('records=201 pushed')
  await expect(mine).toContainText('Today 12:10')
  await expect(mine).toContainText('None given')
  await mine.getByRole('button', { name: 'Run now' }).click()
  await mine.getByRole('link', { name: 'Open execution' }).click()
  const run = page.getByRole('dialog', { name: 'order_enrichment', exact: true })
  await page.clock.runFor(MIN)
  await expect(run).toContainText('Completed')
  await expect(run.getByRole('list', { name: 'Jobs by state' }).getByRole('button', { name: /Completed/ })).toContainText('3')
})
