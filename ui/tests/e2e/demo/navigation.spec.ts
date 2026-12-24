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

  await page.keyboard.press('/')
  await expect(search).toBeFocused()
  await page.keyboard.press('Escape')
  await expect(search).toBeHidden()
})

test('the topbar run button leads to the pipelines, with no dialog', async ({ page }) => {
  await open(page, '/executions')
  await page.getByRole('link', { name: 'Run pipeline' }).click()
  await titled(page, 'Pipelines')
  await expect(page).toHaveURL(/#\/pipelines$/)
  await expect(page.getByRole('dialog')).toHaveCount(0)
})

test.describe('on a phone', () => {
  test.use({ viewport: { width: 390, height: 844 } })

  test('the rail opens as a drawer', async ({ page }) => {
    await open(page, '/')
    await page.getByRole('button', { name: 'Open navigation' }).click()
    await page.getByRole('complementary', { name: 'Main' }).getByRole('link', { name: /^Schedules/ }).click()
    await titled(page, 'Schedules')
  })
})
