import { expect, test } from '@playwright/test'
import { open } from '../fixtures'

const GREEN = 'rgb(26, 115, 64)'
const PURPLE = 'rgb(122, 53, 176)'

test('the main color is green, and one dragged in the picker stays after a reload', async ({ page }) => {
  await open(page, '/settings')
  const button = page.getByRole('link', { name: 'Run pipeline' })
  await expect(button).toHaveCSS('background-color', GREEN)
  await page.getByRole('button', { name: 'Purple' }).click()
  await expect(button).toHaveCSS('background-color', PURPLE)

  // To the top right corner, past the edge: the hue at its most vivid.
  const area = page.getByRole('slider', { name: 'Saturation and brightness' })
  await area.scrollIntoViewIfNeeded()
  const box = (await area.boundingBox())!
  await page.mouse.move(box.x + 20, box.y + 100)
  await page.mouse.down()
  await page.mouse.move(box.x + box.width + 30, box.y - 10, { steps: 5 })
  await page.mouse.up()
  await expect(area).toHaveAttribute('aria-valuetext', 'Saturation 100%, brightness 100%')

  // A light color gets dark text on it, and a darker shade where it is text itself.
  await page.getByRole('textbox', { name: 'Color code' }).fill('#ffcc00')
  await expect(button).toHaveCSS('background-color', 'rgb(255, 204, 0)')
  await expect(button).toHaveCSS('color', 'rgb(0, 0, 0)')
  await page.reload()
  await expect(button).toHaveCSS('background-color', 'rgb(255, 204, 0)')

  // A running run keeps its state color.
  await open(page, '/executions')
  await expect(page.locator('[data-state=running] i').first()).toHaveCSS('background-color', 'rgb(36, 80, 184)')
})
