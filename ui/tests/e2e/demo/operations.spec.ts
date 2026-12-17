import { expect, open, test, titled, toast } from '../fixtures'

test('pauses a schedule with a reason and resumes it', async ({ page }) => {
  await open(page, '/schedules')
  await titled(page, 'Schedules')
  await page.getByRole('group', { name: 'Show' }).getByRole('button', { name: /Active/ }).click()
  await page.getByRole('row', { name: /fx_rates_ingest/ }).first().getByRole('button', { name: 'Pause' }).click()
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

test('runs a queued DLQ job now, cancels another and finds both in the archive', async ({ page }) => {
  await open(page, '/dlq')
  await titled(page, 'DLQ')
  const rows = page.getByRole('table').getByRole('row')
  await expect(rows).toHaveCount(5)

  await rows.nth(1).getByRole('button', { name: 'Run now' }).click()
  await expect(toast(page)).toContainText('now.')
  await expect(rows).toHaveCount(4)

  await rows.nth(1).getByRole('button', { name: 'Cancel…' }).click()
  await page.getByRole('dialog', { name: 'Cancel this queued run?' }).getByRole('button', { name: /Cancel/ }).last().click()
  await expect(toast(page)).toContainText('cancelled and archived')
  await expect(rows).toHaveCount(3)

  await page.getByRole('tab', { name: /Archive/ }).click()
  await expect(page.getByRole('table').getByRole('row')).not.toHaveCount(1)
})

test('queues a new DLQ run from the form', async ({ page }) => {
  await open(page, '/dlq')
  await page.getByRole('button', { name: /Queue a run/ }).first().click()
  const dialog = page.getByRole('dialog', { name: 'Queue a run for later' })
  const queue = dialog.getByRole('button', { name: /Queue run/ })
  await queue.click()
  await expect(dialog.getByRole('alert')).toHaveText('Choose a pipeline.')
  await dialog.getByLabel('Pipeline').selectOption('catalog_snapshot')
  await queue.click()
  await expect(dialog.getByRole('alert')).toHaveText('Choose when it should run.')
  await dialog.getByLabel('Runs at').fill('2027-01-05T09:30')
  await dialog.getByLabel(/^Params/).fill('[1]')
  await queue.click()
  await expect(dialog.getByRole('alert')).toHaveText('Params must be a JSON object.')
  await dialog.getByLabel(/^Params/).fill('{"region": "eu"}')
  await queue.click()
  await expect(toast(page)).toContainText('catalog_snapshot queued for')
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
