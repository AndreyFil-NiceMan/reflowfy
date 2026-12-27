// What the console fetches of itself and when: the first page's code, then the rest, and what it
// does when a file is no longer there.
import type { Page } from '@playwright/test'
import { listedPipeline } from '../../fake/api'
import { expect, open, pick, test, toast } from '../fixtures'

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

/** The file of `name` is gone. The browser logs each time it is asked for, a moment after the page
 * knows: what comes back waits for all of these and takes them off the errors of the test. */
async function gone(page: Page, name: string) {
  let asked = 0
  await page.route(`**/assets/${name}-*.js`, async (route) => {
    await route.fulfill({ status: 404 })
    asked++
  })
  return async (errors: string[]) => {
    expect(asked).toBeGreaterThan(0)
    await expect.poll(() => errors.length).toBe(asked)
    for (const e of errors.splice(0)) expect(e).toContain('404')
  }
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

/** Hold the file of `name` until the function this gives is called; `asked`: once it was asked for. */
async function held(page: Page, name: string) {
  let send = () => {}
  const wait = new Promise<void>((done) => (send = done))
  await page.route(`**/assets/${name}-*.js`, async (route) => {
    await wait
    await route.continue()
  })
  return { send: () => send(), asked: () => page.waitForRequest(`**/assets/${name}-*.js`) }
}
const address = (page: Page) => page.evaluate(() => location.hash)

test('a range still to be written into the address does not call off the way to the next page', async ({ page, server }) => {
  const settings = await held(page, 'Settings')
  await open(page, '/', server)
  await expect(page.locator('.rt-bar').first()).toBeVisible()
  const asked = settings.asked()
  // At once after each other: the range is written 300 ms later.
  await page.getByRole('button', { name: 'Zoom in' }).click()
  await rail(page, 'Settings').click()
  await asked
  await page.waitForTimeout(500)
  expect(await address(page)).toBe('#/')
  settings.send()
  await expect(heading(page, 'Settings')).toBeVisible()
  expect(await address(page)).toBe('#/settings')
})

test('a range is written once the reader calls off the way to another page', async ({ page, server }) => {
  const settings = await held(page, 'Settings')
  await open(page, '/', server)
  await expect(page.locator('.rt-bar').first()).toBeVisible()
  const asked = settings.asked()
  await page.getByRole('button', { name: 'Zoom in' }).click()
  await rail(page, 'Settings').click()
  await asked
  await page.waitForTimeout(500)
  const overview = page.getByRole('link', { name: 'Overview', exact: true })
  await overview.click()
  await expect(page).toHaveURL(/#\/\?from=\d+&to=\d+$/)
  await expect(page.locator('.range-button')).not.toHaveText('Last 6 hours')
  // So the link has a range to leave out.
  await overview.click()
  await expect(page.locator('.range-button')).toHaveText('Last 6 hours')
  settings.send()
})

test('the tabs of a run follow each click while the page under it is still fetched', async ({ page, server }) => {
  const list = await held(page, 'Executions')
  await open(page, '/executions?run=e-done-0002', server)
  const tab = (name: RegExp) => page.getByRole('dialog').getByRole('tab', { name })
  await tab(/^Jobs/).click()
  await tab(/^Errors/).click()
  list.send()
  await expect(page.locator('main h1')).toHaveText('Executions')
  await expect(tab(/^Errors/)).toHaveAttribute('aria-selected', 'true')
})

test('the rail says where the reader is going while the code of that page is fetched', async ({ page, server }) => {
  const settings = await held(page, 'Settings')
  await open(page, '/', server)
  await expect(heading(page, 'Overview')).toBeVisible()
  await rail(page, 'Settings').click()
  await page.mouse.move(700, 5)
  const current = await page.getByRole('link', { name: 'Overview', exact: true }).evaluate((a) => getComputedStyle(a).backgroundColor)
  await expect(rail(page, 'Settings')).toHaveCSS('background-color', current)
  await expect(rail(page, 'Settings')).not.toHaveAttribute('aria-current')
  settings.send()
  await expect(rail(page, 'Settings')).toHaveAttribute('aria-current', 'page')
})

test('a filter picked on the page being left does not call it off either', async ({ page, server }) => {
  const settings = await held(page, 'Settings')
  await open(page, '/executions', server)
  await expect(page.getByRole('table').getByRole('row').nth(1)).toBeVisible()
  const asked = settings.asked()
  await rail(page, 'Settings').click()
  await asked
  await page.getByRole('button', { name: /^Sort by/ }).first().click()
  settings.send()
  await expect(heading(page, 'Settings')).toBeVisible()
})

test('a run that was started closes its form only for a reader who stays', async ({ page, api, server }) => {
  const settings = await held(page, 'Settings')
  api.db.pipelines.push(listedPipeline({ name: 'plain', parameters: [] }))
  await open(page, '/pipelines/plain/run', server)
  const answer = server.hold('POST', /\/run$/)
  await page.getByRole('button', { name: 'Start plain' }).click()
  const asked = settings.asked()
  await page.evaluate(() => (location.hash = '#/settings'))
  await asked
  answer()
  await expect(toast(page)).toContainText('plain started.')
  // Still up until the next page is there, and it takes no second press.
  await expect(page.getByRole('dialog', { name: 'Run plain' }).locator('button[type=submit]')).toBeDisabled()
  settings.send()
  await expect(heading(page, 'Settings')).toBeVisible()
})

for (const { what, path, form, press, route, says } of [
  { what: 'run', path: '/pipelines/plain/run', form: null, press: 'Start plain', route: /\/run$/, says: 'plain was not started' },
  { what: 'queueing', path: '/dlq', form: 'Queue a run', press: 'Queue run', route: /^\/dlq\/schedule$/, says: 'plain was not queued' },
])
  test(`a refused ${what} is told to a reader on the way to another page`, async ({ page, api, server }) => {
    const settings = await held(page, 'Settings')
    api.db.pipelines = [listedPipeline({ name: 'plain', parameters: [] })]
    api.fail('POST', route, 422, { detail: { error: 'not today' } })
    await open(page, path, server)
    if (form) {
      await page.getByRole('button', { name: form }).first().click()
      await pick(page, page.getByRole('dialog').getByLabel('Pipeline'), /plain$/)
    }
    const answer = server.hold('POST', route)
    await page.getByRole('button', { name: press }).click()
    const asked = settings.asked()
    await page.evaluate(() => (location.hash = '#/settings'))
    await asked
    answer()
    await expect(toast(page)).toContainText(says)
    settings.send()
    await expect(heading(page, 'Settings')).toBeVisible()
    await expect(toast(page)).toContainText(says)
  })

test('a run opened before the code of its panel is there shows a panel that is loading', async ({ page, server }) => {
  const code = await held(page, 'ExecutionPanel')
  await open(page, '/executions', server)
  const link = page.getByRole('table').getByRole('row').nth(1).getByRole('link').first()
  await link.focus()
  await page.keyboard.press('Enter')
  await expect(page.getByRole('dialog', { name: 'Execution' }).locator('[data-slot=skeleton]').first()).toBeVisible()
  code.send()
  await expect(page.getByRole('dialog').getByRole('tablist', { name: 'Execution details' })).toBeVisible()
  await expect(page.getByRole('dialog')).toHaveCount(1)
  await page.keyboard.press('Escape')
  await expect(page.getByRole('dialog')).toHaveCount(0)
  await expect(link).toBeFocused()
})

test('after an upgrade, the page is not loaded again under a reader who has gone elsewhere', async ({ page, server, errors }) => {
  const expected = await gone(page, 'Settings')
  let loads = 0
  page.on('request', (r) => void (r.isNavigationRequest() && loads++))
  await open(page, '/pipelines', server)
  await expect(heading(page, 'Pipelines')).toBeVisible()
  let answer = () => {}
  const wait = new Promise<void>((done) => (answer = done))
  await page.route(server.url, async (route) => {
    if (route.request().isNavigationRequest()) return route.continue()
    await wait
    await route.fulfill({ contentType: 'text/html', body: 'another' })
  })
  const asked = page.waitForRequest((r) => r.url() === server.url)
  const answered = page.waitForResponse((r) => r.url() === server.url)
  await rail(page, 'Settings').click()
  await asked
  await page.goBack()
  const search = page.getByRole('main').getByRole('searchbox').or(page.getByRole('main').getByRole('textbox')).first()
  await search.fill('orders')
  answer()
  await (await answered).finished()
  await page.waitForTimeout(500)
  await expect(search).toHaveValue('orders')
  expect(loads).toBe(1)
  await expected(errors)
})

test('after an upgrade, a page whose file is gone opens in the new version, loaded once', async ({ page, server, errors }) => {
  const expected = await gone(page, 'Settings')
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
  await expected(errors)
})

test('a file that stays away does not load the page again and again', async ({ page, server, errors }) => {
  const expected = await gone(page, 'Settings')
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
  await expected(errors)
})

test('the panel of a run says that it could not be loaded, and tries again', async ({ page, server, errors }) => {
  const expected = await gone(page, 'ExecutionPanel')
  await open(page, '/executions', server)
  await page.getByRole('table').getByRole('row').nth(1).getByRole('cell').first().click()
  const panel = page.getByRole('dialog', { name: 'Execution' })
  await expect(panel).toContainText('This part of the console could not be loaded')
  await page.unroute('**/assets/ExecutionPanel-*.js')
  await panel.getByRole('button', { name: 'Try again' }).click()
  await expect(page.getByRole('dialog').getByRole('tablist', { name: 'Execution details' })).toBeVisible()
  await expected(errors)
})

test('the panel that could not be loaded closes, and its page stays', async ({ page, server, errors }) => {
  const expected = await gone(page, 'ExecutionPanel')
  await open(page, '/executions', server)
  await page.getByRole('table').getByRole('row').nth(1).getByRole('cell').first().click()
  const panel = page.getByRole('dialog', { name: 'Execution' })
  await expect(panel).toContainText('This part of the console could not be loaded')
  await panel.getByRole('button', { name: 'Close' }).click()
  await expect(panel).toBeHidden()
  await expect(heading(page, 'Executions')).toBeVisible()
  await expected(errors)
})
