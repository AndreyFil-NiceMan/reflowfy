import { expect, open, test, titled, toast } from '../fixtures'

test('runs a pull pipeline once its required params are set', async ({ page }) => {
  await open(page, '/pipelines/orders_to_kafka/run')
  await titled(page, /orders_to_kafka/)
  const start = page.getByRole('button', { name: 'Start orders_to_kafka' })
  await start.click()
  await expect(page.getByText(/first:/)).toContainText('since')

  await page.getByLabel(/^since/).fill('2026-12-01')
  await expect(page.getByLabel('The same request with curl')).toContainText('2026-12-01')
  await start.click()
  await expect(toast(page)).toContainText('orders_to_kafka accepted (202). Planning has started.')
  await titled(page, /^orders_to_kafka \w{8} · Reflowfy$/)
})

test('runs a push pipeline with the example records', async ({ page }) => {
  await open(page, '/pipelines/order_enrichment/run')
  await page.getByRole('button', { name: 'Insert example strings' }).click()
  await expect(page.getByText('Pushes 3 strings.')).toBeVisible()
  await page.getByRole('button', { name: 'Insert example objects' }).click()
  await page.getByRole('button', { name: 'Start order_enrichment' }).click()
  await expect(toast(page)).toContainText('accepted (202)')
  await titled(page, /^order_enrichment \w{8}/)
})

test('starts a run with a reason and both limits, and shows them on the execution', async ({ page }) => {
  await open(page, '/pipelines/orders_to_kafka/run')
  await page.getByLabel(/^since/).fill('2026-12-01')
  await page.getByLabel(/^Job rate limit/).fill('90')
  await page.getByLabel(/^Record rate limit/).fill('fast')
  await page.getByLabel(/^Reason/).fill('Replay after the mapping fix')
  const start = page.getByRole('button', { name: 'Start orders_to_kafka' })
  await start.click()
  await expect(page.getByLabel(/^Record rate limit/)).toBeFocused()
  await page.getByLabel(/^Record rate limit/).fill('45000')
  const curl = page.getByLabel('The same request with curl')
  await expect(curl).toContainText('record_rate_limit=45000')
  await expect(curl).toContainText('run_reason=Replay')
  await start.click()
  await titled(page, /^orders_to_kafka \w{8}/)
  await expect(page.locator('header.exec-head')).toContainText('Reason: Replay after the mapping fix')
  const jobs = page.getByRole('region', { name: 'Jobs', exact: true })
  await expect(jobs).toContainText('90 jobs / min')
  await expect(jobs).toContainText('45,000 records / min')
})

test('queues a run for later in the DLQ, with its limit and reason', async ({ page }) => {
  await open(page, '/pipelines/catalog_snapshot/run')
  await page.getByLabel(/later/i).first().check()
  await page.getByLabel(/^Record rate limit/).fill('700')
  await page.getByLabel(/^Reason/).fill('Price change')
  await page.getByRole('button', { name: 'Queue run' }).click()
  await expect(toast(page)).toContainText('Queued in the DLQ')
  await titled(page, 'DLQ')
  await expect(page.getByRole('row', { name: /Price change/ })).toContainText('700 records / min')
})

test('an unknown pipeline is not found', async ({ page }) => {
  await open(page, '/pipelines/no_such_pipeline/run')
  await titled(page, 'Pipeline not found')
})

test('the pipeline list leads to a pipeline and its run form', async ({ page }) => {
  await open(page, '/pipelines')
  await titled(page, 'Pipelines')
  await page.getByRole('link', { name: 'customer_sync' }).first().click()
  await titled(page, 'customer_sync')
  await page.getByRole('link', { name: 'Run customer_sync' }).click()
  await expect(page).toHaveURL(/#\/pipelines\/customer_sync\/run/)
})
