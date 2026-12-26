import type { Page } from '@playwright/test'
import { expect, open, openRun, pick, test } from '../fixtures'

async function openPanel(page: Page) {
  await open(page, '/executions?state=active')
  await pick(page, page.getByRole('combobox', { name: 'Pipeline' }), 'customer_sync')
  await openRun(page, page.getByRole('table').getByRole('row').nth(1))
  const drawer = page.getByRole('dialog', { name: 'customer_sync' })
  await expect(drawer).toBeVisible()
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
  const drawer = await openPanel(page)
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
  await openPanel(page)
  expect(await widthOf(page)).toBe(900)

  await handleOf(page).dblclick({ position: { x: 8, y: 300 } })
  expect(await widthOf(page)).toBe(720)
})

test('the drawer resizes from the keyboard, expands and comes back', async ({ page }) => {
  const drawer = await openPanel(page)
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

test('a panel opened from another takes its place, and leads back to it', async ({ page }) => {
  const run = await openPanel(page)
  await page.getByRole('tab', { name: /^Jobs/ }).click()
  const row = page.getByRole('tabpanel').getByRole('row').nth(1)
  await row.scrollIntoViewIfNeeded()
  const scroller = run.locator('> div').last()
  const scrolled = await scroller.evaluate((d) => d.scrollTop)
  await row.click()
  const job = page.getByRole('dialog', { name: /^Job / })
  await expect(job).toBeVisible()
  // One panel on the screen, as wide as the first; the page is no darker than under one.
  const shown = () => page.locator('[data-slot=sheet-content]').evaluateAll((all) => all.filter((d) => getComputedStyle(d).visibility === 'visible').length)
  expect(await shown()).toBe(1)
  expect(await widthOf(page)).toBe(720)
  expect(await page.locator('[data-slot=sheet-overlay]').evaluateAll((all) => all.map((o) => getComputedStyle(o).backgroundColor).filter((c) => c !== 'rgba(0, 0, 0, 0)').length)).toBe(1)
  // Nothing in it is cut off at the side.
  expect(await job.evaluate((d) => d.scrollWidth - d.clientWidth)).toBe(0)

  await dragTo(page, 1280 - 820)
  expect(await widthOf(page)).toBe(820)
  expect(await shown()).toBe(1)
  await job.getByRole('button', { name: 'Back to customer_sync' }).click()
  await expect(job).toBeHidden()
  await expect(run).toBeVisible()
  expect(await widthOf(page)).toBe(820)
  expect(await scroller.evaluate((d) => d.scrollTop)).toBe(scrolled)

  // A click beside the second closes both.
  await row.click()
  await expect(job).toBeVisible()
  await page.mouse.click(60, 300)
  await expect(page.locator('[data-slot=sheet-content]')).toHaveCount(0)
})

test('a run opened over its pipeline shows all its tabs', async ({ page }) => {
  await open(page, '/pipelines/customer_sync')
  await page.getByRole('dialog').locator('tbody tr').first().getByRole('link').first().click()
  const tabs = page.getByRole('tablist', { name: 'Execution details' })
  await expect(tabs).toBeVisible()
  expect(await tabs.evaluate((t) => t.scrollWidth - t.clientWidth)).toBeLessThanOrEqual(0)
})
