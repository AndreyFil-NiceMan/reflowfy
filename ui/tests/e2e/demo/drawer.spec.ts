import type { Page } from '@playwright/test'
import { expect, open, test } from '../fixtures'

async function openJob(page: Page) {
  await open(page, '/executions?state=active')
  await page.getByRole('combobox', { name: 'Pipeline' }).selectOption('customer_sync')
  await page.getByRole('table').getByRole('row').nth(1).click()
  await page.getByRole('group', { name: 'Job state' }).getByRole('button', { name: /Failed/ }).click()
  await page.getByRole('tabpanel').getByRole('row').nth(1).click()
  const drawer = page.getByRole('dialog')
  await expect(drawer).toContainText('Source slice')
  // The slide-in moves it: measured once it is still.
  await drawer.evaluate((d) => Promise.all(d.getAnimations().map((a) => a.finished)))
  return drawer
}

const widthOf = (page: Page) => page.getByRole('dialog').evaluate((d) => Math.round(d.getBoundingClientRect().width))
const handleOf = (page: Page) => page.getByRole('separator', { name: 'Resize panel' })

async function dragTo(page: Page, x: number, y = 300) {
  const left = await page.getByRole('dialog').evaluate((d) => d.getBoundingClientRect().left)
  await page.mouse.move(left, y)
  await page.mouse.down()
  await page.mouse.move(x, y + 40, { steps: 8 })
  await page.mouse.up()
}

test('the drawer is dragged wider, stays open, and keeps its width over a reload', async ({ page }) => {
  const drawer = await openJob(page)
  expect(await widthOf(page)).toBe(720)
  await drawer.evaluate((d) => {
    d.addEventListener('animationstart', () => (d.dataset.replayed = 'yes'))
  })

  await dragTo(page, 280) // 1280 wide: 1000 from the right
  await expect(drawer).toBeVisible()
  expect(await widthOf(page)).toBe(1000)
  await expect(handleOf(page)).toHaveAttribute('aria-valuenow', '1000')
  expect(await page.evaluate(() => getSelection()?.toString())).toBe('')

  // Narrower: the pointer passes over the drawer's own text, and stops at the least width.
  await dragTo(page, 1200)
  await expect(drawer).toBeVisible()
  expect(await widthOf(page)).toBe(400)
  expect(await page.evaluate(() => getSelection()?.toString())).toBe('')
  await expect(drawer).not.toHaveAttribute('data-replayed')

  await dragTo(page, 380)
  await page.reload()
  await openJob(page)
  expect(await widthOf(page)).toBe(900)

  await handleOf(page).dblclick({ position: { x: 8, y: 300 } })
  expect(await widthOf(page)).toBe(720)
})

test('the drawer resizes from the keyboard, expands and comes back', async ({ page }) => {
  const drawer = await openJob(page)
  await expect(drawer.getByRole('button', { name: 'Close' })).toBeFocused()
  await handleOf(page).focus()
  await page.keyboard.press('ArrowLeft')
  expect(await widthOf(page)).toBe(740)

  await drawer.getByRole('button', { name: 'Expand panel' }).click()
  expect(await widthOf(page)).toBe(1280 - 64)
  await drawer.getByRole('button', { name: 'Restore panel width' }).click()
  expect(await widthOf(page)).toBe(740)

  // A smaller window holds it in; the chosen width is back with the room for it.
  await page.setViewportSize({ width: 900, height: 720 })
  await handleOf(page).focus()
  await page.keyboard.press('End')
  expect(await widthOf(page)).toBe(836)
  await page.setViewportSize({ width: 870, height: 720 })
  expect(await widthOf(page)).toBe(806)
  await expect(handleOf(page)).toHaveAttribute('aria-valuenow', '806')
  await page.setViewportSize({ width: 1280, height: 720 })
  expect(await widthOf(page)).toBe(836)

  // A click beside it still closes it.
  await page.mouse.click(60, 300)
  await expect(drawer).toBeHidden()
})

test('on a phone the drawer fills the screen and has nothing to resize', async ({ page }) => {
  await openJob(page)
  await page.setViewportSize({ width: 390, height: 844 })
  expect(await widthOf(page)).toBe(390)
  await expect(handleOf(page)).toBeHidden()
  await expect(page.getByRole('button', { name: 'Expand panel' })).toBeHidden()
})
