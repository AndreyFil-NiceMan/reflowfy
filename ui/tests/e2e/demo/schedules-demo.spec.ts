// The schedules of the demo, whose own clock moves them: page.clock takes the demo forward.
import type { Page } from '@playwright/test'
import { demoAt, expect, open, test, toast } from '../fixtures'

test.use({ timezoneId: 'UTC' })

const MIN = 60_000
const rows = (page: Page) => page.getByRole('region', { name: 'Schedules', exact: true }).locator('tbody').getByRole('row')
const row = (page: Page, name: string) => rows(page).filter({ hasText: name })
const runsAt = (page: Page, name: string) => row(page, name).locator('td:nth-child(3)')
const form = (page: Page) => page.getByRole('dialog', { name: /^Pause/ })

test.beforeEach(async ({ page }) => {
  // Half a minute from any minute a cron names.
  await demoAt(page, '2026-12-17T12:02:30Z')
  await open(page, '/schedules')
  await expect(rows(page)).toHaveCount(7)
})

test('the next to run is first, and the paused one last with its reason', async ({ page }) => {
  await expect(rows(page).locator('td:nth-child(3)')).toHaveText([/Today 12:05$/, /Today 12:05$/, /Today 12:15$/, /Today 12:45$/, /Tomorrow 02:20$/, /Tomorrow 03:10$/, /^Paused/])
  await expect(runsAt(page, 'orders_to_kafka')).toContainText('Tomorrow 02:20')
  await expect(row(page, 'us_hourly')).toContainText('INC-2291')
})

test('a schedule that comes due moves on to its next time, and a paused one does not', async ({ page }) => {
  await expect(runsAt(page, 'fx_rates_ingest')).toContainText('Today 12:05')
  await expect(runsAt(page, 'eu_hourly')).toContainText('Today 12:05')
  await page.clock.runFor(3 * MIN)
  await expect(runsAt(page, 'fx_rates_ingest')).toContainText('Today 12:10')
  await expect(runsAt(page, 'eu_hourly')).toContainText('Today 13:05')
  await expect(runsAt(page, 'catalog_snapshot')).toContainText('Today 12:15')
  await page.clock.fastForward(40 * MIN)
  await expect(runsAt(page, 'fx_rates_ingest')).toContainText('Today 12:50')
  await expect(row(page, 'us_hourly')).toContainText('Paused')
  // Its pipeline's page says the same.
  await open(page, '/pipelines/fx_rates_ingest')
  await expect(page.getByRole('dialog', { name: 'fx_rates_ingest' }).getByText(/Today 12:50|in \d min/).first()).toBeVisible()
})

test('a hidden tab leaves the demo as it was, and it goes on when it is seen again', async ({ page }) => {
  const hidden = (yes: boolean) =>
    page.evaluate((h) => {
      Object.defineProperty(document, 'hidden', { get: () => h, configurable: true })
    }, yes)
  await hidden(true)
  await page.clock.runFor(4 * MIN)
  await expect(runsAt(page, 'fx_rates_ingest')).toContainText('Today 12:05')
  await hidden(false)
  await page.clock.runFor(4000)
  await expect(runsAt(page, 'fx_rates_ingest')).toContainText('Today 12:10')
})

test('one is paused without a reason and resumed: it counts from then', async ({ page }) => {
  await row(page, 'fx_rates_ingest').getByRole('button', { name: 'Pause' }).click()
  await form(page).getByRole('button', { name: 'Pause' }).click()
  await expect(toast(page)).toContainText('1 schedule paused.')
  await row(page, 'fx_rates_ingest').getByRole('button', { name: 'fx_rates_ingest' }).click()
  const panel = page.getByRole('dialog', { name: 'five_minutes' })
  await expect(panel).toContainText('No reason given')
  await expect(panel).not.toContainText('Next runs')
  await page.clock.fastForward(30 * MIN)
  await panel.getByRole('button', { name: 'Resume' }).click()
  await expect(toast(page)).toContainText('fx_rates_ingest / five_minutes resumed.')
  await expect(panel.locator('dl')).toContainText('Next runs12:35, 12:40, 12:45, 12:50, 12:55')
})

test('all schedules of a pipeline are paused together: the ones that already are keep their reason', async ({ page }) => {
  // The other one of customer_sync is paused already, so this one is paused alone.
  await row(page, 'us_hourly').getByRole('button', { name: 'Resume' }).click()
  await expect(runsAt(page, 'us_hourly')).toContainText('Today 12:35')
  await row(page, 'eu_hourly').getByRole('button', { name: 'Pause' }).click()
  await form(page).getByRole('checkbox', { name: 'Also its other schedule' }).check()
  await form(page).getByLabel(/^Reason/).fill('CRM is down')
  await form(page).getByRole('button', { name: 'Pause' }).click()
  await expect(toast(page)).toContainText('2 schedules paused.')
  for (const name of ['eu_hourly', 'us_hourly']) await expect(row(page, name)).toContainText('CRM is down')
  await expect(row(page, 'fx_rates_ingest')).not.toContainText('Paused')

  // Each on its own again: only the one that was asked for.
  await row(page, 'us_hourly').getByRole('button', { name: 'Resume' }).click()
  await expect(toast(page)).toContainText('customer_sync / us_hourly resumed.')
  await expect(row(page, 'eu_hourly')).toContainText('CRM is down')
})

test('the panel lists the runs the schedule started, and opens one', async ({ page }) => {
  await row(page, 'eu_hourly').getByRole('button', { name: 'customer_sync' }).click()
  const panel = page.getByRole('dialog', { name: 'eu_hourly' })
  await expect(panel).toContainText('from all schedules of this pipeline')
  await expect(panel.getByRole('table').getByRole('row').first()).toContainText('Not finished')
  await panel.getByRole('table').getByRole('link').first().click()
  await expect(page.getByRole('dialog', { name: 'customer_sync' })).toBeVisible()
  await page.goBack()
  await expect(panel).toBeVisible()
})
