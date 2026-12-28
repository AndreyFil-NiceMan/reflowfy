import type { Page } from '@playwright/test'
import { expect, open, openRun, pick, test, toast } from '../fixtures'

const panel = (page: Page, name: string) => page.getByRole('dialog', { name, exact: true })
const rows = (page: Page) => page.getByRole('table').getByRole('row').filter({ has: page.getByRole('cell') })
/** The tab on the screen: the one it takes the place of fades out, inert. */
const tab = (page: Page) => page.locator('[role=tabpanel]:not([inert])')

/** The demo's runs move on every two seconds, but not in a tab that is hidden. */
const still = (page: Page) => page.addInitScript(() => Object.defineProperty(document, 'hidden', { value: true, configurable: true }))

/** Opens the newest run of a pipeline in this state. */
async function newest(page: Page, pipeline: string, state: string) {
  await open(page, `/executions?state=${state}&pipeline=${pipeline}`)
  await openRun(page, rows(page).first())
  return panel(page, pipeline)
}
const stateOf = (page: Page, pipeline: string, state: string) => panel(page, pipeline).locator(`[data-state=${state}]`).first()

test('a pending run can be paused, resumed and cancelled', async ({ page }) => {
  await still(page)
  const run = await newest(page, 'catalog_snapshot', 'active')
  await expect(stateOf(page, 'catalog_snapshot', 'pending')).toBeVisible()
  await run.getByRole('button', { name: 'Pause' }).click()
  await expect(stateOf(page, 'catalog_snapshot', 'paused')).toBeVisible()
  await run.getByRole('button', { name: 'Resume' }).click()
  await expect(stateOf(page, 'catalog_snapshot', 'running')).toBeVisible()
  await run.getByRole('button', { name: 'Cancel', exact: true }).click()
  await page.getByRole('button', { name: 'Cancel execution' }).click()
  await expect(stateOf(page, 'catalog_snapshot', 'cancelled')).toBeVisible()
  await expect(run).toContainText('Cancelled by operator')
  await expect(run.getByRole('button', { name: 'Run again' })).toBeVisible()
})

for (const [typed, kept] of [
  ['Broker was replaced', 'Broker was replaced'],
  ['', 'Force-failed by operator'],
]) {
  test(`a paused run is marked failed with ${typed ? 'its message' : 'a message of its own'}`, async ({ page }) => {
    const run = await newest(page, 'orders_to_kafka', 'paused')
    await run.getByRole('button', { name: 'More' }).click()
    await page.getByRole('menuitem', { name: 'Force fail…' }).click()
    const ask = page.getByRole('dialog', { name: 'Force-fail this execution?' })
    await ask.getByLabel('Error message').fill(typed)
    await ask.getByRole('button', { name: 'Mark failed' }).click()
    await expect(toast(page)).toContainText('Marked failed. Its on_execution_failed hook will run once.')
    await expect(stateOf(page, 'orders_to_kafka', 'failed')).toBeVisible()
    await expect(run).toContainText(kept)
  })
}

test('one type of error is retried first, then all the rest', async ({ page }) => {
  await still(page)
  const run = await newest(page, 'customer_sync', 'failed')
  await run.getByRole('button', { name: 'Retry failed jobs' }).click()
  const ask = page.getByRole('dialog', { name: 'Retry failed jobs' })
  await expect(ask.getByRole('combobox')).toContainText('Any error (402 jobs)')
  await pick(page, ask.getByRole('combobox'), /^TimeoutError \(56 jobs\)/)
  await ask.getByRole('button', { name: 'Requeue matching jobs' }).click()
  await expect(toast(page)).toContainText('56 jobs requeued.')
  await expect(stateOf(page, 'customer_sync', 'running')).toBeVisible()
  await expect(run.getByRole('list', { name: 'Jobs by state' }).getByRole('button', { name: /Failed/ })).toContainText('346')
  await expect(run.getByRole('region', { name: 'Retries' }).getByRole('row').nth(2)).toContainText(/^Retry 1only TimeoutError.*5600$/)
  await run.getByRole('button', { name: 'More' }).click()
  await page.getByRole('menuitem', { name: 'Retry failed jobs…' }).click()
  await ask.getByRole('button', { name: 'Requeue all failed jobs' }).click()
  await expect(toast(page)).toContainText('346 jobs requeued.')
  // The run was still at the first retry: they are one.
  await expect(run.getByRole('region', { name: 'Retries' }).getByRole('row').last()).toContainText(/^Retry 1all failed jobs.*40200$/)
  await expect(run.getByRole('tab', { name: 'Errors', exact: true })).toBeVisible()
})

test('its jobs are paged, narrowed to a state, and opened', async ({ page }) => {
  const run = await newest(page, 'customer_sync', 'failed')
  await run.getByRole('tab', { name: /^Jobs/ }).click()
  await expect(tab(page)).toContainText('1–20 of 1,180 · oldest first')
  const first = await tab(page).getByRole('row').nth(1).textContent()
  await tab(page).getByRole('button', { name: 'Next page' }).click()
  await expect(tab(page)).toContainText('21–40 of 1,180')
  await expect(tab(page).getByRole('row').nth(1)).not.toHaveText(first!)
  await tab(page).getByRole('button', { name: 'Filter by state' }).click()
  await page.getByRole('dialog', { name: 'Filter by state' }).getByRole('checkbox', { name: /Failed/ }).click()
  await page.keyboard.press('Escape')
  await expect(tab(page)).toContainText('1–20 of 402')
  await expect(tab(page).getByRole('cell', { name: 'Failed', exact: true })).toHaveCount(20)
  await tab(page).getByRole('button', { name: 'Next page' }).click()
  await expect(tab(page)).toContainText('21–40 of 402')
  await run.getByRole('tab', { name: /^Errors/ }).click()
  // The sample is not on the page of jobs that was listed.
  await tab(page).getByRole('button', { name: 'Open a sample job' }).first().click()
  await expect(page.getByRole('dialog', { name: /^Job / })).toContainText('PermanentDestinationError')
})

test('its jobs are filtered by error, ID and batch, and sorted, over all of them', async ({ page }) => {
  const run = await newest(page, 'customer_sync', 'failed')
  await run.getByRole('tab', { name: /^Jobs/ }).click()
  await expect(tab(page)).toContainText('1–20 of 1,180')
  const read = async () => (await rows(page).locator('td:nth-child(3)').allTextContents()).map((t) => Number(t.split(' ')[0].replace(/\D/g, '')))
  const byRecords = async (way: 'most' | 'fewest') => {
    await tab(page).getByRole('button', { name: `Sort by records read, ${way} records first` }).click()
    await expect(tab(page)).toContainText(`${way} records first`)
    const page1 = await read()
    expect(page1).toEqual([...page1].sort((a, b) => (way === 'most' ? b - a : a - b)))
    return page1[0]
  }
  expect(await byRecords('most')).toBeGreaterThan(await byRecords('fewest'))
  await tab(page).getByRole('button', { name: 'Sort by creation, newest first' }).click()
  await expect(tab(page)).toContainText('newest first')
  await tab(page).getByRole('button', { name: 'Sort by time taken, slowest first' }).click()
  await expect(tab(page)).toContainText('slowest first')

  await tab(page).getByRole('button', { name: 'Filter by error' }).click()
  const errors = page.getByRole('dialog', { name: 'Filter by error' })
  const type = errors.locator('label').first()
  const count = Number((await type.textContent())!.match(/[\d,]+$/)![0].replace(',', ''))
  await type.click()
  await expect(tab(page).getByRole('group', { name: 'Filters' })).toContainText(`${count} jobs`)
  await expect(rows(page).getByText('PermanentDestinationError')).toHaveCount(20)
  await errors.getByRole('button', { name: 'Clear this filter' }).click()
  await page.keyboard.press('Escape')

  await tab(page).getByRole('button', { name: 'Filter by job' }).click()
  const job = page.getByRole('dialog', { name: 'Filter by job' }).getByRole('textbox')
  await job.fill('3')
  await expect(rows(page).first()).toContainText('batch')
  await job.fill('no-such-job')
  await expect(tab(page)).toContainText('No jobs match these filters')
})

test('a job or a run that is not there is said to be missing', async ({ page }) => {
  await newest(page, 'fx_rates_ingest', 'failed')
  const address = new URL(page.url())
  await page.goto(`${address.pathname}${address.hash}&job=none`)
  await expect(page.getByRole('dialog', { name: 'Job none' })).toContainText('The job could not be read')
  await open(page, '/executions?run=00000000-none')
  await expect(page.getByRole('dialog')).toContainText('No execution 00000000')
  await expect(page.getByRole('dialog').getByRole('tablist')).toBeHidden()
})

test('leads from a run to its child and back to the parent', async ({ page }) => {
  await newest(page, 'contact_dedup', 'completed')
  await page.getByRole('tab', { name: /^Child runs/ }).click()
  await expect(tab(page)).toContainText("could not start: Pipeline 'customer_sync': parameter 'tenant' is required")
  await expect(tab(page)).toContainText('2 child runs · 1 could not start')
  await tab(page).getByRole('link', { name: 'customer_sync' }).first().click()
  await expect(panel(page, 'customer_sync')).toBeVisible()
  await open(page, '/executions?state=active&pipeline=order_enrichment')
  await openRun(page, rows(page).first())
  await page.getByRole('tab', { name: /^Child runs/ }).click()
  await tab(page).getByRole('link', { name: 'returns_backfill' }).click()
  await expect(panel(page, 'returns_backfill')).toContainText('Finance needs Q3 returns rebuilt')
})

test('a hook that failed is told with the run', async ({ page }) => {
  const run = await newest(page, 'invoice_export', 'failed')
  await run.getByRole('tab', { name: /^Timeline/ }).click()
  await expect(tab(page)).toContainText('on_execution_failed raised ConnectError')
})

test('a planned run starts, and runs until its jobs are done', async ({ page }) => {
  await page.clock.install()
  await still(page)
  await newest(page, 'catalog_snapshot', 'active')
  await expect(stateOf(page, 'catalog_snapshot', 'pending')).toBeVisible()
  await page.evaluate(() => Reflect.deleteProperty(document, 'hidden'))
  // 210 jobs, one to three of them done at each step of two seconds.
  await page.clock.runFor('10:00')
  await expect(stateOf(page, 'catalog_snapshot', 'completed')).toBeVisible()
  await expect(panel(page, 'catalog_snapshot').getByRole('tab', { name: 'Jobs 210' })).toBeVisible()
})

test('older runs are on the next page, and a range leaves out what is older', async ({ page }) => {
  await open(page, '/executions')
  await expect(rows(page)).toHaveCount(15)
  await page.getByRole('button', { name: 'Next page' }).click()
  await expect(rows(page)).toHaveCount(10)
  await expect(page.getByRole('button', { name: 'Next page' })).toBeDisabled()
  await open(page, '/executions?pipeline=orders_to_kafka&range=24h')
  await expect(rows(page)).toHaveCount(2)
  await open(page, '/executions?trigger=dlq')
  await expect(rows(page)).toHaveCount(1)
  await expect(rows(page)).toContainText('catalog_snapshot')
})
