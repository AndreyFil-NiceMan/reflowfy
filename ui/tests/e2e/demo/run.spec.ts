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
  await page.getByRole('button', { name: /example/i }).click()
  await page.getByRole('button', { name: 'Start order_enrichment' }).click()
  await expect(toast(page)).toContainText('accepted (202)')
  await titled(page, /^order_enrichment \w{8}/)
})

test('queues a run for later in the DLQ', async ({ page }) => {
  await open(page, '/pipelines/catalog_snapshot/run')
  await page.getByLabel(/later/i).first().check()
  await page.getByRole('button', { name: 'Queue run' }).click()
  await expect(toast(page)).toContainText('Queued in the DLQ')
  await titled(page, 'DLQ')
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
  await page.getByRole('link', { name: /Run/ }).first().click()
  await expect(page).toHaveURL(/#\/pipelines\/customer_sync\/run/)
})
