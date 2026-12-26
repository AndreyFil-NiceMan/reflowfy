import { expect, test } from '@playwright/test'

// Most deployments serve the console over plain http on a host of their own, where browsers give
// a page no `navigator.clipboard`. localhost is exempt, so the page is served here under another
// host's name.
const HOST = 'http://console.example'

test('the job ID is copied from the side panel, also where the browser has no clipboard API', async ({ page, context, baseURL }) => {
  await context.grantPermissions(['clipboard-read', 'clipboard-write'], { origin: baseURL })
  await page.route(`${HOST}/**`, async (route) => {
    const url = route.request().url().replace(HOST, baseURL!)
    await route.fulfill({ response: await route.fetch({ url }) })
  })
  await page.goto(`${HOST}/#/executions?state=completed`)
  expect(await page.evaluate(() => 'clipboard' in navigator)).toBe(false)

  await page.locator('tbody tr').first().locator('td').first().click()
  await page.getByRole('dialog').getByRole('tab', { name: /^Jobs/ }).click()
  await page.getByRole('tabpanel').locator('tbody tr').first().click()
  // Beside the title, which shows only the start of the ID.
  const copy = page.getByRole('dialog', { name: /^Job / }).locator('button.copy').first()
  const jobId = new URLSearchParams(page.url().split('?')[1]).get('job')
  await copy.click()
  await expect(copy).toHaveAccessibleName('Copied')

  const reader = await context.newPage()
  await reader.goto('/')
  expect(await reader.evaluate(() => navigator.clipboard.readText())).toBe(jobId)
})
