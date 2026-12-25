import { expect, open, test, titled } from '../fixtures'

test.use({ viewport: { width: 1440, height: 900 } })

test('drags and scrolls through time, and returns to where it was from a run', async ({ page }) => {
  await open(page, '/')
  await titled(page, 'Overview')
  const range = page.locator('.range-button')
  const axis = (await page.locator('.rt-axis .rt-track').boundingBox())!
  await expect(range).toHaveText('Last 6 hours')

  await page.mouse.move(axis.x + axis.width * 0.6, axis.y + 60)
  await page.mouse.down()
  await page.mouse.move(axis.x + axis.width * 0.86, axis.y + 60, { steps: 5 })
  await page.mouse.up()
  await expect(range).toContainText(' to ')
  await expect(page.getByRole('region', { name: 'Timeline' })).toContainText('1.8 hours in view')

  // Ctrl + scroll zooms the timeline, not the page.
  await page.keyboard.down('Control')
  for (let i = 0; i < 4; i++) await page.mouse.wheel(0, -50)
  await page.keyboard.up('Control')
  await expect(page.getByRole('region', { name: 'Timeline' })).not.toContainText('1.8 hours')
  expect(await page.evaluate(() => window.visualViewport!.scale)).toBe(1)
  await page.getByRole('button', { name: 'Back to the previous range' }).click()
  await expect(page.getByRole('region', { name: 'Timeline' })).toContainText('1.8 hours in view')
  await expect(page).toHaveURL(/from=\d+&to=\d+/)
  const kept = page.url()

  await page.locator('.rt-running').last().click()
  const side = page.getByRole('complementary', { name: /^Run of/ })
  await expect(side).toBeVisible()
  // The page gives way to the panel; nothing lies under it.
  const plot = (await page.locator('.rt').boundingBox())!
  expect(plot.x + plot.width).toBeLessThanOrEqual((await side.boundingBox())!.x)
  await side.getByRole('link', { name: 'Open run' }).click()
  await expect(page.getByRole('dialog').getByRole('tablist', { name: 'Execution details' })).toBeVisible()
  // The address of the range is written a moment later: the run must outlive that.
  await page.waitForTimeout(600)
  await expect(page).toHaveURL(/#\/\?from=\d+&to=\d+&run=/)
  await expect(page.getByRole('dialog').getByRole('tablist', { name: 'Execution details' })).toBeVisible()
  await page.goBack()
  await expect(page).toHaveURL(kept)
  await expect(range).toContainText(' to ')
})

test('no width a PC has makes the page scroll sideways', async ({ page }) => {
  await open(page, '/')
  for (const width of [1280, 1440, 1920]) {
    await page.setViewportSize({ width, height: 900 })
    await expect(page.locator('.rt')).toBeVisible()
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(width)
  }
})
