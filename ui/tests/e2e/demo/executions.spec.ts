import { expect, open, openRun, pick, test, titled, toast } from '../fixtures'

test('filters the list and opens a run', async ({ page }) => {
  await open(page, '/executions')
  await titled(page, 'Executions')
  const rows = page.getByRole('table').getByRole('row')
  await expect(rows).toHaveCount(16) // header + 15 a page

  await page.getByRole('group', { name: 'State' }).getByRole('button', { name: /Failed/ }).click()
  await expect(page).toHaveURL(/state=failed/)
  await pick(page, page.getByRole('combobox', { name: 'Pipeline' }), 'invoice_export')
  await expect(rows).toHaveCount(2)
  // The run opens over the list, which stays as it was.
  await openRun(page, rows.nth(1))
  const panel = page.getByRole('dialog', { name: 'invoice_export' })
  await expect(panel.getByRole('region', { name: 'Errors' })).toContainText('RecordValidationError')
  await expect(panel.getByText('2 jobs failed: RecordValidationError')).toBeVisible()
  await expect(page).toHaveURL(/#\/executions\?.*run=/)
  await titled(page, 'Executions')
  await panel.getByRole('button', { name: 'Close' }).click()
  await expect(panel).toBeHidden()
  await expect(rows).toHaveCount(2)
})

test('keeps both of two filters picked before the page is drawn again', async ({ page }) => {
  await open(page, '/executions')
  await expect(page.getByRole('table').getByRole('row')).toHaveCount(16)
  await page.getByRole('combobox', { name: 'Pipeline' }).click()
  await expect(page.getByRole('option', { name: 'invoice_export' })).toBeVisible()
  await page.evaluate(() => {
    const failed = [...document.querySelectorAll<HTMLButtonElement>('[role=group][aria-label=State] button')].find((b) => /Failed/.test(b.textContent!))!
    const pipeline = [...document.querySelectorAll<HTMLElement>('[role=option]')].find((o) => o.textContent === 'invoice_export')!
    failed.click()
    pipeline.click()
  })
  await expect(page).toHaveURL(/pipeline=invoice_export/)
  await expect(page.getByRole('table').getByRole('row')).toHaveCount(2)
})

test('pauses, resumes and cancels a running run', async ({ page }) => {
  await open(page, '/executions?state=active')
  await pick(page, page.getByRole('combobox', { name: 'Pipeline' }), 'audit_log_archive')
  await openRun(page, page.getByRole('table').getByRole('row').nth(1))

  await page.getByRole('button', { name: 'Pause' }).click()
  await expect(toast(page)).toContainText('Paused.')
  // The message is over the panel, and closing it leaves the panel open.
  await toast(page).locator('[data-slot=toast-close]').click()
  await expect(toast(page)).not.toContainText('Paused.')
  await expect(page.getByText(/jobs wait as pending/)).toBeVisible()
  await page.getByRole('button', { name: 'Resume' }).click()
  await expect(toast(page)).toContainText('Resumed.')

  await page.getByRole('button', { name: 'Cancel', exact: true }).click()
  const dialog = page.getByRole('dialog', { name: 'Cancel this execution?' })
  await dialog.getByRole('button', { name: 'Cancel execution' }).click()
  await expect(toast(page)).toContainText('jobs that had not started were cancelled')
  await expect(page.getByRole('button', { name: 'Cancel', exact: true })).toBeHidden()
})

test('retries one error group from the errors tab', async ({ page }) => {
  await open(page, '/executions?state=failed')
  await pick(page, page.getByRole('combobox', { name: 'Pipeline' }), 'fx_rates_ingest')
  await openRun(page, page.getByRole('table').getByRole('row').nth(1))
  await page.getByRole('tab', { name: /Errors/ }).click()
  await page.getByRole('tabpanel').getByRole('button', { name: /Retry these/ }).first().click()
  const dialog = page.getByRole('dialog', { name: 'Retry failed jobs' })
  await dialog.getByRole('button', { name: /Requeue matching jobs/ }).click()
  await expect(toast(page)).toContainText('The execution is running again.')
})

test('opens a job and shows its steps, message and logs', async ({ page }) => {
  await open(page, '/executions?state=active')
  await pick(page, page.getByRole('combobox', { name: 'Pipeline' }), 'customer_sync')
  await openRun(page, page.getByRole('table').getByRole('row').nth(1))
  await page.getByRole('list', { name: 'Jobs by state' }).getByRole('button', { name: /Failed/ }).click()
  await page.getByRole('tabpanel').getByRole('row').nth(1).click()
  const drawer = page.getByRole('dialog', { name: /^Job / })
  await expect(drawer.getByRole('region', { name: 'Steps' })).toContainText('Failed here')
  await drawer.getByText('Job message').click()
  await expect(drawer.getByText('"schema_version": 2')).toBeVisible()
  await expect(drawer.getByRole('link', { name: 'View logs' })).toHaveAttribute('href', /execution_id.*and.*job_id/)
  // Escape closes the menu, not the panel.
  await drawer.getByRole('button', { name: 'Choose which logs' }).click()
  await expect(page.getByRole('menuitem', { name: /The whole execution/ })).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(page.getByRole('menuitem', { name: /The whole execution/ })).toBeHidden()
  await expect(drawer).toBeVisible()
  await drawer.getByRole('button', { name: 'Back to customer_sync' }).click()
  await expect(drawer).toBeHidden()
  // Closing the job leaves its run open.
  await expect(page.getByRole('dialog', { name: 'customer_sync' })).toBeVisible()
})

test('walks the tabs of a run that started children', async ({ page }) => {
  await open(page, '/executions?state=active')
  await pick(page, page.getByRole('combobox', { name: 'Pipeline' }), 'returns_backfill')
  await openRun(page, page.getByRole('table').getByRole('row').nth(1))
  for (const [name, text] of [
    ['Child runs', 'This execution · depth 0'],
    ['Configuration', 'Runtime parameters'],
    ['Timeline', 'Execution created'],
    ['Jobs', 'oldest first'],
  ]) {
    await page.getByRole('tab', { name: new RegExp(name) }).click()
    await expect(page.getByRole('tabpanel', { name: new RegExp(name) })).toContainText(text)
  }
})

test('sends a run to the DLQ with its parameters and another limit', async ({ page }) => {
  await open(page, '/executions?state=failed')
  await pick(page, page.getByRole('combobox', { name: 'Pipeline' }), 'customer_sync')
  await openRun(page, page.getByRole('table').getByRole('row').nth(1))
  await page.getByRole('button', { name: 'More' }).click()
  await page.getByRole('menuitem', { name: /Send to DLQ/ }).click()
  const panel = page.getByRole('dialog', { name: 'Send to the DLQ' })
  await expect(panel.getByRole('combobox', { name: /^tenant/ })).toContainText('us-east')
  await panel.getByLabel(/^Record rate limit/).fill('500')
  await panel.getByLabel(/^Reason/).fill('CRM merge is fixed')
  await panel.getByRole('button', { name: 'Queue run' }).click()
  await expect(toast(page)).toContainText('customer_sync queued for')
  await toast(page).getByRole('link', { name: 'Open DLQ' }).click()
  await expect(page.getByRole('row', { name: /CRM merge is fixed/ })).toContainText('500 records / min')
})

test('says clearly that a run had no jobs', async ({ page }) => {
  await open(page, '/executions?state=completed&pipeline=invoice_export')
  const row = page.getByRole('table').getByRole('row').nth(1)
  await expect(row).toContainText('No jobs')
  await openRun(page, row)
  await expect(page.getByRole('note')).toContainText('This run has no jobs.')
  await page.getByRole('button', { name: 'Change parameters and run again' }).click()
  await expect(page.getByRole('dialog', { name: 'Run invoice_export' })).toContainText('Filled in from execution')
})

test('an old link to a run opens its panel', async ({ page }) => {
  await open(page, '/executions?state=failed')
  await openRun(page, page.getByRole('table').getByRole('row').nth(1))
  const id = /run=([^&]+)/.exec(page.url())![1]
  await open(page, '/')
  await open(page, `/executions/${id}?tab=errors`)
  await expect(page).toHaveURL(new RegExp(`#/executions\\?run=${id}&view=errors$`))
  await expect(page.getByRole('dialog').getByRole('tab', { name: /Errors/ })).toHaveAttribute('aria-selected', 'true')
})
