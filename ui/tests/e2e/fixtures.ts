// Shared by every project: a page that fails the test on any console error or uncaught exception,
// so a crash the user would see as a blank panel is a failure here too.
import { test as base, expect, type Locator, type Page } from '@playwright/test'
import { deployment, type FakeApi } from '../fake/api'
import { COVERAGE, report } from './coverage'
import { serve, type Served } from './server'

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

export const test = base.extend<Fixtures>({
  token: [null, { option: true }],
  seed: [true, { option: true }],
  api: async ({ token, seed }, use) => {
    const api = deployment({ token, seed })
    // As a deployment of this version, which serves live updates.
    api.streams = []
    await use(api)
  },
  server: async ({ api }, use) => {
    const server = await serve(api)
    await use(server)
    await server.down()
  },
  covered: [
    async ({ page, browserName }, use) => {
      const on = COVERAGE && browserName === 'chromium'
      if (on) await page.coverage.startJSCoverage({ resetOnNavigation: false })
      await use()
      if (on) await report().add(await page.coverage.stopJSCoverage())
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

/** Open a run's panel from its row. The click is on the start time: the middle of a row can be
 * its Copy ID button. */
export async function openRun(page: Page, row: Locator) {
  await row.getByRole('cell').first().click()
  await expect(page.getByRole('dialog').getByRole('tablist', { name: 'Execution details' })).toBeVisible()
}
