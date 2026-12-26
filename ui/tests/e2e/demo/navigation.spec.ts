import { expect, open, test, titled } from '../fixtures'

const PAGES: [string, string][] = [
  ['Overview', 'Overview'],
  ['Executions', 'Executions'],
  ['Pipelines', 'Pipelines'],
  ['Errors', 'Errors'],
  ['Schedules', 'Schedules'],
  ['DLQ', 'DLQ'],
  ['System', 'System'],
  ['Settings', 'Settings'],
]

test('the console runs on demo data when no API answers', async ({ page }) => {
  await open(page, '/')
  const rail = page.getByRole('complementary', { name: 'Main' })
  await expect(rail).toContainText('Demo')
  await expect(rail).toContainText('Mock data.')
})

test('the environment box stays at the bottom left, in a short window too', async ({ page }) => {
  await page.goto('/')
  const box = page.locator('.rail-env')
  for (const height of [900, 420]) {
    await page.setViewportSize({ width: 1280, height })
    const at = (await box.boundingBox())!
    expect(at.x).toBeLessThan(40)
    expect(height - (at.y + at.height)).toBeGreaterThanOrEqual(0)
    expect(height - (at.y + at.height)).toBeLessThan(40)
  }
  const last = page.getByRole('complementary', { name: 'Main' }).getByRole('link', { name: 'Settings' })
  await last.click()
  await expect(page).toHaveURL(/\/settings/)
})

test('every page of the rail opens', async ({ page }) => {
  await open(page, '/')
  const nav = page.getByRole('complementary', { name: 'Main' }).getByRole('navigation')
  for (const [link, title] of PAGES) {
    await nav.getByRole('link', { name: new RegExp(`^${link}`) }).click()
    await titled(page, title)
    await expect(page.getByRole('main')).not.toBeEmpty()
  }
})

test('an unknown route says so and links home', async ({ page }) => {
  await open(page, '/nowhere')
  await titled(page, 'Not found')
  await page.getByRole('link', { name: 'Go to the overview' }).click()
  await titled(page, 'Overview')
})

test('the command palette finds a pipeline from the keyboard', async ({ page }) => {
  await open(page, '/')
  await titled(page, 'Overview')
  await page.keyboard.press('Control+k')
  const search = page.getByRole('combobox', { name: 'Search pipelines, executions and pages' })
  await expect(search).toBeFocused()
  await search.fill('invoice_export')
  await page.keyboard.press('Enter')
  await titled(page, 'invoice_export')
  await expect(search).toBeHidden()
  // In the first 50 ms of a panel's opening, Base UI hides from the accessibility tree what opens over it.
  await page.getByRole('dialog', { name: 'invoice_export' }).evaluate((d) => Promise.all(d.getAnimations().map((a) => a.finished)))

  await page.keyboard.press('/')
  await expect(search).toBeFocused()
  await page.keyboard.press('Escape')
  await expect(search).toBeHidden()
})

test('a page opens at its top, Back returns to where it was, and a panel moves nothing', async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 500 })
  await open(page, '/executions')
  await titled(page, 'Executions')
  const nav = page.getByRole('complementary', { name: 'Main' }).getByRole('navigation')
  const rows = page.locator('tr.run-row')
  const at = () => page.evaluate(() => Math.round(window.scrollY))
  await expect(rows).toHaveCount(15)
  await page.mouse.move(700, 300)
  await page.mouse.wheel(0, 300)
  await expect.poll(at).toBe(300)

  // A panel over the page, closed with Back too.
  await rows.nth(6).getByRole('link').click()
  await expect(page.getByRole('dialog')).toBeVisible()
  expect(await at()).toBe(300)
  await page.goBack()
  await expect(page.getByRole('dialog')).toBeHidden()
  expect(await at()).toBe(300)

  await nav.getByRole('link', { name: /^Pipelines/ }).click()
  await titled(page, 'Pipelines')
  await expect.poll(at).toBe(0)
  await page.mouse.move(700, 300)
  await page.mouse.wheel(0, 200)
  await expect.poll(at).toBe(200)

  await page.goBack()
  await titled(page, 'Executions')
  await expect.poll(at).toBe(300)
  await page.goForward()
  await titled(page, 'Pipelines')
  await expect.poll(at).toBe(200)

  // A filter leaves the page where it is.
  await page.goBack()
  await expect.poll(at).toBe(300)
  await page.mouse.move(700, 300)
  await page.mouse.wheel(0, -260)
  await expect.poll(at).toBe(40)
  await page.getByRole('group', { name: 'State' }).getByRole('button', { name: 'Completed' }).click()
  await expect(page).toHaveURL(/state=completed/)
  await expect(rows.first()).toContainText('Completed')
  expect(await at()).toBe(40)
})

test('the arrow keys keep the chosen result in sight', async ({ page }) => {
  await open(page, '/')
  await titled(page, 'Overview')
  await page.keyboard.press('Control+k')
  await page.getByRole('combobox', { name: 'Search pipelines, executions and pages' }).fill('e')
  const results = page.getByRole('listbox', { name: 'Results' })
  const inSight = () =>
    results.evaluate((list) => {
      const box = list.getBoundingClientRect()
      const chosen = list.querySelector('[aria-selected=true]')!.getBoundingClientRect()
      return chosen.top >= box.top && chosen.bottom <= box.bottom
    })
  for (let i = 0; i < 20; i++) await page.keyboard.press('ArrowDown')
  await expect(results.getByRole('option').nth(20)).toHaveAttribute('aria-selected', 'true')
  expect(await inSight()).toBe(true)
  for (let i = 0; i < 20; i++) await page.keyboard.press('ArrowUp')
  expect(await inSight()).toBe(true)
  // With the name of its group.
  expect(await results.evaluate((list) => list.scrollTop)).toBe(0)
})
