// What the console fetches of itself and when: the first page's code, then the rest, and what it
// does when a file is no longer there.
import type { Page } from '@playwright/test'
import { expect, open, test } from '../fixtures'

/** The console's scripts asked for so far, without their hashes. */
function scripts(page: Page) {
  const names: string[] = []
  page.on('request', (r) => {
    const name = /\/assets\/(.+)-[\w-]{8}\.js$/.exec(new URL(r.url()).pathname)
    if (name) names.push(name[1])
  })
  return names
}
const heading = (page: Page, name: string) => page.getByRole('heading', { level: 1, name })
const rail = (page: Page, name: string) => page.getByRole('complementary', { name: 'Main' }).getByRole('link', { name })
const missing = (page: Page) => page.getByText('This part of the console could not be loaded')

/** The file of `name` is gone. The browser logs each time it is asked for, which these tests expect. */
const gone = (page: Page, name: string) => page.route(`**/assets/${name}-*.js`, (route) => route.fulfill({ status: 404 }))
const expected = (errors: string[]) => {
  expect(errors.length).toBeGreaterThan(0)
  for (const e of errors.splice(0)) expect(e).toContain('404')
}

test('the first page waits for its own code only; the rest comes after it, and the demo never', async ({ page, server }) => {
  const asked = scripts(page)
  const answer = server.hold('GET', /^\/pipelines$/)
  await open(page, '/', server)
  await expect(page.getByRole('complementary', { name: 'Main' })).toContainText('Live · this deployment')
  expect(asked).toContain('Overview')
  const others = ['Executions', 'Pipelines', 'Errors', 'Schedules', 'Dlq', 'System', 'Settings', 'SignIn', 'ExecutionPanel', 'calendar']
  expect(asked.filter((name) => others.includes(name))).toEqual([])
  answer()
  await expect(heading(page, 'Overview')).toBeVisible()
  await expect.poll(() => others.filter((name) => !asked.includes(name))).toEqual([])
  expect(asked).not.toContain('demo')
})

test('the page before stays until the next one is there', async ({ page, server }) => {
  let send = () => {}
  const wait = new Promise<void>((done) => (send = done))
  await page.route('**/assets/Settings-*.js', async (route) => {
    await wait
    await route.continue()
  })
  await open(page, '/', server)
  await expect(heading(page, 'Overview')).toBeVisible()
  // Each thing the main part of the page shows from here on.
  await page.evaluate(() => {
    const seen: string[] = []
    Object.assign(window, { seen })
    new MutationObserver(() => {
      const title = document.querySelector('main h1')?.textContent ?? 'nothing'
      if (seen.at(-1) !== title) seen.push(title)
    }).observe(document.querySelector('main')!, { childList: true, subtree: true })
  })
  const asked = page.waitForRequest('**/assets/Settings-*.js')
  await rail(page, 'Settings').click()
  await asked
  await expect(heading(page, 'Overview')).toBeVisible()
  send()
  await expect(heading(page, 'Settings')).toBeVisible()
  const seen = await page.evaluate(() => (window as unknown as { seen: string[] }).seen)
  expect(seen.filter((title) => title !== 'Overview')).toEqual(['Settings'])
})

test('after an upgrade, a page whose file is gone opens in the new version, loaded once', async ({ page, server, errors }) => {
  await gone(page, 'Settings')
  let loads = 0
  page.on('request', (r) => void (r.isNavigationRequest() && loads++))
  await open(page, '/', server)
  await expect(heading(page, 'Overview')).toBeVisible()
  // The server's index.html now names another script. What this page then loads is that version.
  await page.route(server.url, async (route) => {
    if (route.request().isNavigationRequest()) {
      await page.unroute('**/assets/Settings-*.js')
      return route.continue()
    }
    await route.fulfill({ contentType: 'text/html', body: '<script type="module" src="./assets/index-NewOne12.js"></script>' })
  })
  await rail(page, 'Settings').click()
  await expect(heading(page, 'Settings')).toBeVisible()
  expect(loads).toBe(2)
  expected(errors)
})

test('a file that stays away does not load the page again and again', async ({ page, server, errors }) => {
  await gone(page, 'Settings')
  let loads = 0
  page.on('request', (r) => void (r.isNavigationRequest() && loads++))
  await open(page, '/', server)
  await expect(heading(page, 'Overview')).toBeVisible()
  // Two versions side by side: each index.html is of the other one.
  await page.route(server.url, (route) => (route.request().isNavigationRequest() ? route.continue() : route.fulfill({ contentType: 'text/html', body: 'another' })))
  await rail(page, 'Settings').click()
  await expect(missing(page)).toBeVisible()
  expect(loads).toBe(2)
  // The rest of the console goes on.
  await rail(page, 'Schedules').click()
  await expect(heading(page, 'Schedules')).toBeVisible()
  expected(errors)
})

test('the panel of a run says that it could not be loaded, and tries again', async ({ page, server, errors }) => {
  await gone(page, 'ExecutionPanel')
  await open(page, '/executions', server)
  await page.getByRole('table').getByRole('row').nth(1).getByRole('cell').first().click()
  const panel = page.getByRole('dialog', { name: 'Execution' })
  await expect(panel).toContainText('This part of the console could not be loaded')
  await page.unroute('**/assets/ExecutionPanel-*.js')
  await panel.getByRole('button', { name: 'Try again' }).click()
  await expect(page.getByRole('dialog').getByRole('tablist', { name: 'Execution details' })).toBeVisible()
  expected(errors)
})

test('the panel that could not be loaded closes, and its page stays', async ({ page, server, errors }) => {
  await gone(page, 'ExecutionPanel')
  await open(page, '/executions', server)
  await page.getByRole('table').getByRole('row').nth(1).getByRole('cell').first().click()
  const panel = page.getByRole('dialog', { name: 'Execution' })
  await expect(panel).toContainText('This part of the console could not be loaded')
  await panel.getByRole('button', { name: 'Close' }).click()
  await expect(panel).toBeHidden()
  await expect(heading(page, 'Executions')).toBeVisible()
  expected(errors)
})
