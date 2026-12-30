// Shared by every project: a page that fails the test on any console error or uncaught exception,
// so a crash the user would see as a blank panel is a failure here too.
import { test as base, expect, type Locator, type Page } from '@playwright/test'
import { deployment, type FakeApi } from '../fake/api'
import { added, counting, type Ran } from './counting'
import { COVERAGE, report } from './coverage'
import { serve, takenAway, type Served } from './server'

const API_ROUTE = /^\/(config|pipelines|executions|events|schedules|dlq|archive|stats)\b/

interface Fixtures {
  errors: string[]
  covered: void
  /** The token the deployment wants (`test.use({ token: 'secret' })`); null: none. */
  token: string | null
  /** Whether the deployment starts with the pipelines, runs, schedule and queued run of
   * tests/fake/api.ts; false: empty. */
  seed: boolean
  /** The deployment behind the page in the `api` project: change `api.db`, refuse a route
   * (`api.fail`), read what the console sent (`api.sent`). */
  api: FakeApi
  /** The server in front of it: `down()`, `up()`, `hold()`. */
  server: Served
}

export const test = base.extend<Fixtures, { ran: Ran }>({
  token: [null, { option: true }],
  seed: [true, { option: true }],
  api: async ({ token, seed }, provide) => {
    const api = deployment({ token, seed })
    // As a deployment of this version, which serves live updates.
    api.streams = []
    await provide(api)
  },
  server: async ({ api }, provide) => {
    const server = await serve(api)
    await provide(server)
    await server.down()
  },
  // Added up test by test: kept one by one, the coverage of the whole suite took 8 GB at the end.
  ran: [
    async ({}, provide) => {
      const ran: Ran = { entries: [] }
      await provide(ran)
      if (ran.entries.length) await report().add(ran.entries)
    },
    { scope: 'worker' },
  ],
  covered: [
    async ({ page, ran }, provide) => {
      const count = COVERAGE ? await counting(page) : null
      await provide()
      if (count) ran.entries = added(ran.entries, await count())
    },
    { auto: true },
  ],
  errors: [
    async ({ page }, use, info) => {
      const demo = info.project.name === 'demo'
      const errors: string[] = []
      page.on('pageerror', (e) => errors.push(`pageerror: ${e.message}`))
      page.on('console', (m) => {
        if (m.type() !== 'error') return
        // On the demo server the API's routes answer 404: that is how the console knows to use
        // its demo data, and the browser logs each one.
        const from = m.location().url
        const missing = m.text().startsWith('Failed to load resource')
        if (demo && missing && API_ROUTE.test(new URL(from).pathname)) return
        // A deployment without history answers 404 once, to the console's one question about it.
        if (missing && new URL(from).pathname === '/analytics/status') return
        // A test of the `api` project decides what the deployment answers, refusals included.
        if (info.project.name === 'api' && missing && !new URL(from).pathname.startsWith('/ui')) return
        // What the console still had to fetch of itself when the test took the server away.
        if (missing && takenAway.has(new URL(from).port)) return
        errors.push(`console: ${m.text()} (${from})`)
      })
      await use(errors)
      expect(errors, 'the page logged errors').toEqual([])
    },
    { auto: true },
  ],
})

export { expect }

/** Open a console route (the console uses a hash router); of `server`, in the `api` project. */
export async function open(page: Page, route: string, server?: Served) {
  await page.goto(`${server?.url ?? '/'}#${route}`)
}

/** The Pipelines page with every folder open. */
export async function openPipelines(page: Page, server?: Served) {
  await open(page, '/pipelines', server)
  await openFolders(page)
}

/** Every folder of the Pipelines page the reader is on: they start closed. */
export async function openFolders(page: Page) {
  await page.getByRole('button', { name: 'Open all folders' }).click()
  // Off the button, whose tip shows meanwhile.
  await page.mouse.move(0, 0)
}

/** The page's title as the breadcrumbs set it. */
export async function titled(page: Page, title: string | RegExp) {
  await expect(page).toHaveTitle(typeof title === 'string' ? `${title} · Reflowfy` : title)
}

export const toast = (page: Page) => page.getByRole('region', { name: 'Notifications' })

/** Choose `option` (its label, or the start of it) in a list; one with a search box is typed into. */
export async function pick(page: Page, list: Locator, option: string | RegExp) {
  await list.click()
  const popup = page.getByRole('listbox')
  await popup.getByRole('option', { name: option }).first().click()
  await expect(popup).toBeHidden()
}

/** The menu that a column's name opens. */
export async function openFilter(page: Page, column: string): Promise<Locator> {
  const name = new RegExp(`^Filter by ${column}( \\(on\\))?$`, 'i')
  await page.getByRole('button', { name }).click()
  const menu = page.getByRole('dialog', { name })
  await expect(menu).toBeVisible()
  // Playwright scrolls the page to reach a choice that still moves.
  await menu.evaluate((m) => Promise.all(m.getAnimations().map((a) => a.finished)))
  return menu
}

/** Pick `choices` in the filter of a column (of Started: one range), and close it. */
export async function filterBy(page: Page, column: string, ...choices: (string | RegExp)[]) {
  const menu = await openFilter(page, column)
  for (const name of choices) await menu.getByRole(column === 'Started' ? 'button' : 'checkbox', { name }).click()
  await page.keyboard.press('Escape')
  await expect(menu).toBeHidden()
}

/** Open a run's panel from its row. The click is on the start time: the middle of a row can be
 * its Copy ID button. */
export async function openRun(page: Page, row: Locator) {
  await row.getByRole('cell').first().click()
  await expect(page.getByRole('dialog').getByRole('tablist', { name: 'Execution details' })).toBeVisible()
}

/** Stop the page's clock and the deployment's at `now`, before opening: what is drawn then does not
 * depend on when the test runs. Timers go on. */
export async function stopClocks(page: Page, api: FakeApi, now: number) {
  Object.defineProperty(api, 'ahead', { get: () => now - Date.now(), configurable: true })
  await page.clock.setFixedTime(now)
}

/** The demo's clock at `time`, before opening: it goes on from there, and `page.clock` takes it
 * forward. The demo server's answer has a `Date`, which the console would take for the time. */
export async function demoAt(page: Page, time: string) {
  await page.route((url) => url.pathname === '/config', (route) => route.fulfill({ status: 404, headers: {}, body: '' }))
  await page.clock.install({ time: new Date(time) })
}
