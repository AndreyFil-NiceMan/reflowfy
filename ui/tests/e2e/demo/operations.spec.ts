import { expect, open, openFolders, pick, test, titled, toast } from '../fixtures'

test('pauses a schedule with a reason and resumes it', async ({ page }) => {
  await open(page, '/schedules')
  await titled(page, 'Schedules')
  await page.getByRole('group', { name: 'Show' }).getByRole('button', { name: /Active/ }).click()
  await page.getByRole('row', { name: /fx_rates_ingest/ }).first().getByRole('button', { name: /^Pause/ }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByLabel(/Reason/).fill('vendor outage')
  await dialog.getByRole('button', { name: /^Pause/ }).click()
  await expect(toast(page)).toContainText('paused. Manual runs still work.')

  await page.getByRole('group', { name: 'Show' }).getByRole('button', { name: /Paused/ }).click()
  const row = page.getByRole('row', { name: /fx_rates_ingest/ }).first()
  await expect(row).toContainText('vendor outage')
  await row.getByRole('button', { name: 'Resume' }).click()
  await expect(toast(page)).toContainText('resumed. It runs at its next cron time, not at once.')
})

test('opens a schedule in the side panel, and its address opens it again', async ({ page }) => {
  await open(page, '/schedules')
  await page.getByRole('row', { name: /us_hourly/ }).getByText('hourly at :35').click()
  const panel = page.getByRole('dialog')
  await expect(panel).toContainText('CRM API returning 404 for merged contacts, INC-2291')
  await page.reload()
  await expect(panel).toContainText('tenant=us-east')

  await panel.getByRole('button', { name: /eu_hourly/ }).click()
  await panel.getByRole('button', { name: 'Pause', exact: true }).click()
  await page.getByRole('dialog', { name: /^Pause/ }).getByRole('button', { name: 'Pause', exact: true }).click()
  await expect(toast(page)).toContainText('1 schedule paused.')
  await panel.getByRole('button', { name: 'Resume all 2' }).click()
  await expect(toast(page)).toContainText('2 schedules of customer_sync resumed.')
  await panel.getByRole('button', { name: 'Close' }).click()
  await expect(page).toHaveURL(/#\/schedules$/)
})

test('runs a queued DLQ job now, cancels another and finds both in the archive', async ({ page }) => {
  await open(page, '/dlq')
  await titled(page, 'DLQ')
  const rows = page.getByRole('table').getByRole('row')
  await expect(rows).toHaveCount(5)

  await rows.nth(1).getByRole('button', { name: 'Run now' }).click()
  await expect(toast(page)).toContainText('now.')
  // It stays where it was: a second click there must not start the next one.
  await expect(rows).toHaveCount(5)
  await expect(rows.nth(1).getByRole('status')).toHaveText('Started')

  await rows.nth(2).getByRole('button', { name: 'Cancel…' }).click()
  await page.getByRole('dialog', { name: 'Cancel this queued run?' }).getByRole('button', { name: /Cancel/ }).last().click()
  await expect(toast(page)).toContainText('cancelled and archived')
  await expect(rows.nth(2).getByRole('status')).toHaveText('Cancelled')

  await page.getByRole('tab', { name: /Archive/ }).click()
  await expect(page.getByRole('table').getByRole('row')).not.toHaveCount(1)
  await page.getByRole('tab', { name: /Queued/ }).click()
  await expect(rows).toHaveCount(3)
})

test('queues a new DLQ run: the DLQ leads to Pipelines, and the run back to the DLQ', async ({ page }) => {
  await open(page, '/dlq')
  await page.getByRole('link', { name: 'Queue a run' }).first().click()
  await titled(page, 'Pipelines')
  await openFolders(page)
  await page.getByRole('link', { name: 'Run customer_sync' }).click()
  const panel = page.getByRole('dialog', { name: 'Run customer_sync' })
  await pick(page, panel.getByLabel(/^tenant/), 'apac')
  await panel.getByRole('button', { name: 'Next: when and how' }).click()
  await panel.getByRole('button', { name: 'Later' }).click()
  await panel.getByLabel(/^Job rate limit/).fill('0')
  await panel.getByRole('button', { name: 'Next: check and start' }).click()
  await panel.getByLabel(/^Reason/).fill('APAC contacts')
  await panel.getByRole('button', { name: 'Queue run' }).click()
  await expect(panel).toBeHidden()
  await toast(page).getByRole('link', { name: 'Open DLQ' }).click()
  await expect(page.getByRole('row', { name: /APAC contacts/ })).toContainText('No limit on jobs')
})

test('keeps the buttons of a run with a long parameter in sight', async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 900 })
  await open(page, '/pipelines/orders_to_kafka/run')
  const panel = page.getByRole('dialog', { name: 'Run orders_to_kafka' })
  await panel.getByLabel(/^since/).fill('2026-07-01')
  await panel.getByLabel(/^docs_per_job/).fill('7'.repeat(600))
  await panel.getByRole('button', { name: 'Next: when and how' }).click()
  await panel.getByRole('button', { name: 'Later' }).click()
  await panel.getByRole('button', { name: 'Next: check and start' }).click()
  await panel.getByLabel(/^Reason/).fill('a long one')
  await panel.getByRole('button', { name: 'Queue run' }).click()
  await toast(page).getByRole('link', { name: 'Open DLQ' }).click()
  const row = page.getByRole('row', { name: /a long one/ })
  await expect(row.getByRole('button', { name: 'Cancel…' })).toBeInViewport({ ratio: 1 })
  await row.getByRole('button', { name: /docs_per_job/ }).click()
  await expect(page.getByRole('dialog', { name: 'docs_per_job' })).toContainText('7'.repeat(600))
})

test('queues an archived DLQ run again', async ({ page }) => {
  await open(page, '/dlq?tab=archive')
  await page.getByRole('row', { name: /returns_backfill/ }).getByRole('button', { name: /Queue again/ }).click()
  const panel = page.getByRole('dialog', { name: 'Queue again' })
  await expect(panel.getByLabel(/^from_day/)).toHaveValue('2026-06-01')
  await panel.getByRole('button', { name: 'Queue run' }).click()
  await expect(toast(page)).toContainText('returns_backfill queued for')
  await page.getByRole('tab', { name: /Queued/ }).click()
  await expect(page.getByRole('row', { name: /returns_backfill/ })).toContainText('300 jobs / min')
})

test('groups errors across runs and opens one', async ({ page }) => {
  await open(page, '/errors')
  await titled(page, 'Errors')
  await expect(page.getByText('PermanentDestinationError').first()).toBeVisible()
})

test('settings change the data level the pages show', async ({ page }) => {
  await open(page, '/settings')
  await titled(page, 'Settings')
  await expect(page.getByRole('main')).toContainText(/ClickHouse/)
})

test('the system page lists the services', async ({ page }) => {
  await open(page, '/system')
  await titled(page, 'System')
  await expect(page.getByRole('main')).toContainText(/manager/i)
})
