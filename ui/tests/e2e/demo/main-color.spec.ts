import { expect, test } from '@playwright/test'
import { open } from '../fixtures'

const GREEN = 'rgb(26, 115, 64)'
const PURPLE = 'rgb(122, 53, 176)'

test('the main color is green, and the one picked in Settings stays after a reload', async ({ page }) => {
  await open(page, '/settings')
  const button = page.getByRole('button', { name: 'Run pipeline' })
  await expect(button).toHaveCSS('background-color', GREEN)

  await page.getByRole('group', { name: 'Main color' }).getByText('Purple').click()
  await expect(button).toHaveCSS('background-color', PURPLE)
  await page.reload()
  await expect(button).toHaveCSS('background-color', PURPLE)

  // A running run keeps its state color.
  await open(page, '/executions')
  await expect(page.locator('.badge-running').first()).toHaveCSS('color', 'rgb(36, 80, 184)')
})
