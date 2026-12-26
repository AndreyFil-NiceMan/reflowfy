import type { Page } from '@playwright/test'
import { history, historyStatus } from '../../fake/api'
import { expect, open, test, titled, toast } from '../fixtures'

const card = (page: Page, name: string) => page.getByRole('region', { name, exact: true })
const test_ = (page: Page) => page.getByRole('button', { name: 'Test connection' })

test('an API without a token says so, and asks for none', async ({ page, server }) => {
  await open(page, '/settings', server)
  await titled(page, 'Settings')
  await expect(card(page, 'Session')).toContainText('Not needed: REFLOWFY_API_TOKEN is not set on the API.')
  await expect(page.getByLabel('Use another token')).toBeHidden()
  await expect(page.getByRole('button', { name: 'Use this token' })).toBeHidden()
  await expect(card(page, 'About this console')).toContainText('Live: every screen reads this deployment through its API')
  await expect(card(page, 'About this console')).toContainText('reflowfy-api 9.9.9 · no token set')
})

test('the connection is tested for real, and says what is wrong', async ({ page, api, server }) => {
  await open(page, '/settings', server)
  await expect(card(page, 'Session')).toContainText('Not needed')
  const release = server.hold('GET', /^\/config$/)
  await test_(page).click()
  await expect(page.getByRole('button', { name: 'Asking…' })).toBeDisabled()
  release()
  await expect(page.getByText('reflowfy-api 9.9.9 answered')).toBeVisible()

  // An answer without a reason in it, as a proxy gives one.
  const heal = api.fail('GET', /^\/config$/, 503, 'upstream')
  await test_(page).click()
  await expect(card(page, 'Session')).toContainText('HTTP 503')
  await expect(page.getByText('reflowfy-api 9.9.9 answered')).toBeHidden()
  heal()

  await server.down()
  await test_(page).click()
  await expect(card(page, 'Session')).toContainText('The API did not answer.')
  await server.up()
  await test_(page).click()
  await expect(page.getByText('reflowfy-api 9.9.9 answered')).toBeVisible()
})

test.describe('with a token', () => {
  test.use({ token: 'secret' })

  test.beforeEach(async ({ page, server }) => {
    await open(page, '/settings', server)
    await page.getByRole('textbox', { name: 'API token' }).fill('secret')
    await page.getByRole('button', { name: 'Sign in' }).click()
    await titled(page, 'Settings')
  })

  test('another token is used only once the API takes it', async ({ page, api }) => {
    const field = page.getByLabel('Use another token')
    const use = page.getByRole('button', { name: 'Use this token' })
    await expect(card(page, 'Session')).toContainText('Needed. This tab holds one the API takes.')
    await expect(card(page, 'About this console')).toContainText('reflowfy-api 9.9.9 · token required')
    await expect(use).toBeDisabled()

    await field.fill('wrong')
    await use.click()
    await expect(card(page, 'Session')).toContainText('The API refused this token.')
    expect(await page.evaluate(() => sessionStorage.getItem('reflowfy.token'))).toBe('secret')
    // The page is still read with the old one.
    await titled(page, 'Settings')

    api.token = 'next'
    await field.fill('next')
    await expect(card(page, 'Session')).not.toContainText('The API refused this token.')
    await use.click()
    await expect(toast(page)).toContainText('This tab now uses the new token.')
    await expect(field).toHaveValue('')
    expect(await page.evaluate(() => sessionStorage.getItem('reflowfy.token'))).toBe('next')
    await expect.poll(() => api.sent('GET', /^\/events$/).at(-1)?.auth).toBe('Bearer next')
  })

  test('the token typed is the one tested, else the one this tab holds', async ({ page, api }) => {
    await test_(page).click()
    await expect(card(page, 'Session')).toContainText('reflowfy-api 9.9.9 answered')
    expect(api.sent('GET', /^\/config$/).at(-1)?.auth).toBe('Bearer secret')

    const field = page.getByLabel('Use another token')
    await expect(field).toHaveAttribute('type', 'password')
    await page.getByRole('button', { name: 'Show token' }).click()
    await expect(field).toHaveAttribute('type', 'text')
    await field.fill('typo')
    await test_(page).click()
    await expect(card(page, 'Session')).toContainText('The API refused this token.')
    expect(api.sent('GET', /^\/config$/).at(-1)?.auth).toBe('Bearer typo')
    // Only a test: the tab keeps its own.
    expect(await page.evaluate(() => sessionStorage.getItem('reflowfy.token'))).toBe('secret')
    await page.getByRole('button', { name: 'Hide token' }).click()
    await expect(field).toHaveAttribute('type', 'password')
  })
})

test('it opens while the API is still being looked for', async ({ page, api, server }) => {
  const heal = api.fail('GET', /^\/config$/, 503, { detail: 'starting' })
  await open(page, '/settings', server)
  await titled(page, 'Settings')
  await expect(card(page, 'About this console')).toContainText('Connecting to the API')
  await expect(card(page, 'About this console')).toContainText('not answering yet')
  await expect(card(page, 'Session').locator('dd').nth(1)).toHaveText('—')
  heal()
  await expect(card(page, 'About this console')).toContainText('reflowfy-api 9.9.9')
})

test('what the deployment has on is said, and is no choice here', async ({ page, api, server }) => {
  api.db.config!.kibana_url = 'https://kibana.example'
  api.db.history = history({ status: historyStatus({ telemetry: true, retention_days: 14 }) })
  await open(page, '/settings', server)
  const data = card(page, 'Data')
  await expect(data).toContainText('History + telemetry')
  await expect(data).toContainText('Kibana at https://kibana.example (KIBANA_URL on the API)')
  await expect(data).toContainText('History 14 days (ANALYTICS_RETENTION_DAYS)')
  await expect(data.getByRole('group', { name: 'Data level' })).toBeHidden()
})

test('without a Kibana or a history it says what is not set', async ({ page, server }) => {
  await open(page, '/settings', server)
  const data = card(page, 'Data')
  await expect(data).toContainText('Live only (Postgres)')
  await expect(data).toContainText('KIBANA_URL is not set on the API')
  await expect(data).not.toContainText('ANALYTICS_RETENTION_DAYS')
})

test('a section is brought up by its button, and by the address', async ({ page, server }) => {
  await page.setViewportSize({ width: 1280, height: 500 })
  await open(page, '/settings', server)
  const heading = (name: string) => page.getByRole('heading', { name, exact: true })
  await expect(heading('Session')).toBeInViewport()
  await expect(heading('Data')).not.toBeInViewport()
  await page.getByRole('navigation', { name: 'Settings sections' }).getByRole('button', { name: 'Data' }).click()
  await expect(heading('Data')).toBeInViewport()
  await page.getByRole('navigation', { name: 'Settings sections' }).getByRole('button', { name: 'Session' }).click()
  await expect(heading('Session')).toBeInViewport()

  // From the line that says what a page is missing.
  await open(page, '/errors', server)
  await page.getByRole('link', { name: 'How to turn it on' }).click()
  await titled(page, 'Settings')
  await expect(heading('Data')).toBeInViewport()
  await expect(heading('Session')).not.toBeInViewport()
})

test('theme and main color are picked, kept in this browser, and dropped again', async ({ page, server }) => {
  await page.emulateMedia({ colorScheme: 'light' })
  await open(page, '/settings', server)
  const theme = page.getByRole('group', { name: 'Theme' })
  await theme.getByRole('button', { name: 'Dark' }).click()
  await expect(page.locator('html')).toHaveAttribute('data-theme', 'dark')
  await page.reload()
  await expect(theme.getByRole('button', { name: 'Dark' })).toHaveAttribute('aria-pressed', 'true')
  await theme.getByRole('button', { name: 'Light' }).click()
  await expect(page.locator('html')).toHaveAttribute('data-theme', 'light')
  await theme.getByRole('button', { name: 'Same as device' }).click()
  await expect(page.locator('html')).not.toHaveAttribute('data-theme')
  expect(await page.evaluate(() => localStorage.getItem('reflowfy.theme'))).toBeNull()
  await expect(page.getByRole('button', { name: 'Switch to dark mode' })).toBeVisible()
  await page.emulateMedia({ colorScheme: 'dark' })
  await expect(page.getByRole('button', { name: 'Switch to light mode' })).toBeVisible()
})
