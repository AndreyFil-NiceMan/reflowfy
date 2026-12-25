import { expect, test } from '@playwright/test'

test('a long traceback scrolls in its own box, and the panel stays as wide as it was', async ({ page }) => {
  await page.goto('/#/executions?state=failed')
  await page.locator('tbody tr').first().click()
  await page.getByRole('dialog').getByRole('tab', { name: /^Errors/ }).click()
  await page.getByRole('tabpanel').getByRole('button', { name: 'Open a sample job' }).first().click()
  const panel = page.getByRole('dialog', { name: /^Job / })
  const box = panel.locator('.job-error')
  await box.getByText('Traceback', { exact: true }).click()
  await expect(box.getByText(/most recent call last/)).toBeVisible()
  expect(await box.evaluate((e) => e.scrollWidth - e.clientWidth)).toBeLessThanOrEqual(0)
  expect(await panel.evaluate((e) => e.scrollWidth - e.clientWidth)).toBeLessThanOrEqual(0)
})

test('a status dot keeps its size beside plain text, as in the list of workers', async ({ page }) => {
  await page.goto('/#/system')
  // The demo has no worker processes, so a service's dot is put in a table cell.
  const size = await page.locator('.light').first().evaluate((dot) => {
    const cell = document.querySelector('td')!
    cell.append(dot.cloneNode(), ' online')
    const { width, height } = cell.querySelector('.light')!.getBoundingClientRect()
    return { width, height }
  })
  expect(size).toEqual({ width: 8, height: 8 })
})

test('a link to the data settings brings that card into view, also from Settings itself', async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 620 })
  const data = page.locator('#data').getByRole('heading', { name: 'Data' })
  await page.goto('/#/settings')
  await expect(page.locator('#data')).toBeAttached()
  await expect(data).not.toBeInViewport()
  await page.evaluate(() => (location.hash = '#/settings#data'))
  await expect(data).toBeInViewport()

  await page.goto('/#/overview')
  await expect(page.locator('#data')).toHaveCount(0)
  await page.goto('/#/settings#data')
  await expect(data).toBeInViewport()
})
