import { expect, test } from '@playwright/test'
import { open } from '../fixtures'

const LIGHT = 'rgb(245, 246, 248)'
const DARK = 'rgb(15, 18, 23)'

test('the console follows the device until a theme is picked, and the pick stays after a reload', async ({ page }) => {
  await page.emulateMedia({ colorScheme: 'dark' })
  await open(page, '/executions')
  const ground = page.locator('body')
  await expect(ground).toHaveCSS('background-color', DARK)
  await expect(page.locator('[data-state=running] i').first()).toHaveCSS('background-color', 'rgb(134, 166, 242)')
  await page.emulateMedia({ colorScheme: 'light' })
  await expect(ground).toHaveCSS('background-color', LIGHT)

  await page.getByRole('button', { name: 'Switch to dark mode' }).click()
  await expect(ground).toHaveCSS('background-color', DARK)
  // A picked main color is written lighter, and its button keeps it.
  await open(page, '/settings')
  await page.getByRole('button', { name: 'Purple' }).click()
  await page.reload()
  await expect(ground).toHaveCSS('background-color', DARK)
  await expect(page.getByRole('link', { name: 'Settings', exact: true })).toHaveCSS('color', 'rgb(173, 130, 206)')
  await open(page, '/dlq')
  await expect(page.getByRole('button', { name: 'Queue a run' })).toHaveCSS('background-color', 'rgb(122, 53, 176)')

  await open(page, '/settings')
  await page.getByRole('button', { name: 'Same as device' }).click()
  await expect(ground).toHaveCSS('background-color', LIGHT)
})
