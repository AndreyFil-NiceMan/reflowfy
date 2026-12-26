import type { Page } from '@playwright/test'
import { expect, open, pick, test, titled } from '../fixtures'

const section = (page: Page) => page.getByRole('region', { name: 'Error types' })
const rows = (page: Page) => section(page).getByRole('row').filter({ has: page.getByRole('cell') })
const range = (page: Page, name: string) => page.getByRole('group', { name: 'Time range' }).getByRole('button', { name })
const failed = async (page: Page) => Number((await rows(page).filter({ hasText: 'PermanentDestinationError' }).getByRole('cell').nth(1).innerText()).replace(/\D/g, ''))

test('the error types of a longer range are more, by the day, most failed jobs first', async ({ page }) => {
  await open(page, '/errors')
  await titled(page, 'Errors')
  await expect(section(page).getByRole('columnheader', { name: 'Per hour' })).toBeVisible()
  const day = await failed(page)
  let before = day
  for (const [name, address] of [['7 days', '7d'], ['30 days', '30d']]) {
    await range(page, name).click()
    await expect(page).toHaveURL(new RegExp(`range=${address}$`))
    await expect(section(page).getByRole('columnheader', { name: 'Per day' })).toBeVisible()
    await expect.poll(() => failed(page)).toBeGreaterThan(before)
    before = await failed(page)
  }
  const jobs = (await rows(page).evaluateAll((all) => all.map((r) => Number((r as HTMLTableRowElement).cells[1].innerText.replace(/\D/g, '')))))
  expect(jobs.length).toBeGreaterThan(1)
  expect(jobs).toEqual(jobs.toSorted((a, b) => b - a))
})

test('one pipeline\'s errors are its own, and a sample leads to the job that failed', async ({ page }) => {
  await open(page, '/errors')
  await expect(rows(page).first()).toBeVisible()
  const all = await rows(page).count()
  await pick(page, page.getByRole('combobox', { name: 'Pipeline', exact: true }), 'customer_sync')
  await expect.poll(() => rows(page).count()).toBeLessThan(all)
  for (const r of await rows(page).all()) await expect(r).toContainText('customer_sync')
  const permanent = rows(page).filter({ hasText: 'PermanentDestinationError' })
  await expect(permanent).toContainText('never retried')
  await permanent.getByRole('link', { name: 'Open a failing job' }).click()
  const job = page.getByRole('dialog', { name: /^Job / })
  await expect(job).toContainText('customer_sync')
  await expect(job).toContainText('PermanentDestinationError')
  await expect(page).toHaveURL(/pipeline=customer_sync&run=.*&view=errors&job=/)
})

test('a pipeline that never failed has none', async ({ page }) => {
  await open(page, '/errors?pipeline=catalog_snapshot')
  await expect(section(page)).toContainText('No errors in this range')
  await expect(section(page)).toContainText('0 types · 0 failed jobs')
})

test('a deployment without history has the errors of a day, and says what more needs', async ({ page }) => {
  await open(page, '/settings')
  await page.getByRole('group', { name: 'Data level' }).getByRole('button', { name: 'Live only' }).click()
  await page.getByRole('link', { name: 'Errors', exact: true }).click()
  await titled(page, 'Errors')
  await expect(rows(page).first()).toBeVisible()
  await expect(range(page, '7 days')).toBeDisabled()
  await expect(range(page, '24 h')).toHaveAttribute('aria-pressed', 'true')
  await expect(page.getByRole('main')).toContainText('Showing the last 24 hours, which is what Postgres still holds.')
})
