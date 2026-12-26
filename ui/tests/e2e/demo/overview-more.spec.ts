import type { Page } from '@playwright/test'
import { expect, open, test } from '../fixtures'

const errors = (page: Page) => page.getByRole('region', { name: 'Errors', exact: true })
const rows = (page: Page) => errors(page).getByRole('row').filter({ has: page.getByRole('cell') })
const count = async (page: Page) => (await rows(page).evaluateAll((all) => all.map((r) => Number((r as HTMLTableRowElement).cells[4].innerText.replace(/\D/g, ''))))).reduce((a, b) => a + b, 0)
const quick = async (page: Page, name: string) => {
  await page.locator('.range-button').click()
  await page.getByRole('button', { name, exact: true }).click()
}

test('the errors are those of the runs in the range, most failed jobs first', async ({ page }) => {
  await open(page, '/')
  await expect(rows(page).first()).toBeVisible()
  await quick(page, 'Last 24 hours')
  await expect(errors(page)).toContainText('last 24 hours, all pipelines')
  const day = await count(page)
  const jobs = await rows(page).evaluateAll((all) => all.map((r) => Number((r as HTMLTableRowElement).cells[4].innerText.replace(/\D/g, ''))))
  expect(jobs).toEqual(jobs.toSorted((a, b) => b - a))
  // Each shows when in the range it struck.
  await expect(rows(page).first().locator('.error-when-bars i')).toHaveCount(24)
  await quick(page, 'Last 15 minutes')
  await expect(errors(page)).toContainText('last 15 minutes, all pipelines')
  await expect.poll(() => count(page)).toBeLessThan(day)

  const now = Date.now()
  await open(page, `/?from=${now + 3_600_000}&to=${now + 7_200_000}`)
  await expect(errors(page)).toContainText('No job failed in this range.')
})

test('the errors of a pipeline are told with the run they were last seen in', async ({ page }) => {
  await open(page, '/')
  const permanent = rows(page).filter({ hasText: 'PermanentDestinationError' })
  await expect(permanent).toContainText('customer_sync')
  await permanent.getByRole('link').click()
  await expect(page.getByRole('dialog')).toContainText('customer_sync')
  await expect(page.getByRole('dialog').getByRole('tab', { name: /^Errors/ })).toHaveAttribute('aria-selected', 'true')
})

test('a month of the demo is counted by its own runs, with nothing said to be attempts', async ({ page }) => {
  await open(page, '/')
  await quick(page, 'Last 30 days')
  await expect(page.getByRole('region', { name: 'Timeline' })).toContainText('35 days in view')
  await expect(page.getByRole('region', { name: 'Jobs finished' })).toContainText('last 30 days, all pipelines')
  await expect(page.getByRole('region', { name: 'Jobs finished' })).not.toContainText('attempts')
  await page.locator('.jobs-bar').last().hover()
  await expect(page.locator('.rt-tip')).toContainText("A run's jobs are spread evenly over the time it took.")
})
