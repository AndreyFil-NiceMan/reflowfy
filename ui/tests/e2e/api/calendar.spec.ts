// The calendar of the range menu, from the keyboard.
import type { Page } from '@playwright/test'
import { expect, open, stopClocks, test } from '../fixtures'

const menu = (page: Page) => page.getByRole('dialog', { name: 'Time range' })

test('the calendar keeps the keyboard focus while the page behind it is drawn again', async ({ page, server }) => {
  await page.clock.install()
  await open(page, '/', server)
  await page.locator('.range-button').click()
  const back = menu(page).getByRole('button', { name: /Previous Month/ })
  await back.focus()
  await expect(back).toBeFocused()
  // The Overview draws itself again at least every 5 seconds.
  await page.clock.fastForward(5100)
  await expect(back).toBeFocused()
})

test('the arrow keys move through the days, and Enter picks one', async ({ page, api, server }) => {
  await stopClocks(page, api, new Date(2026, 11, 17, 12, 0).getTime())
  await open(page, '/', server)
  await page.locator('.range-button').click()
  const day = (name: RegExp) => menu(page).getByRole('button', { name })
  await day(/December 17th/).focus()
  await page.keyboard.press('ArrowLeft')
  await expect(day(/December 16th/)).toBeFocused()
  await page.keyboard.press('ArrowRight')
  await expect(day(/December 17th/)).toBeFocused()
  await page.keyboard.press('ArrowLeft')
  await page.keyboard.press('Enter')
  await expect(menu(page).getByRole('gridcell', { selected: true })).toHaveText(['16'])
})
