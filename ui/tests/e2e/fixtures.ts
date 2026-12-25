// Shared by both projects: a page that fails the test on any console error or uncaught exception,
// so a crash the user would see as a blank panel is a failure here too.
import { test as base, expect, type Locator, type Page } from '@playwright/test'

const API_ROUTE = /^\/(config|pipelines|executions|events|schedules|dlq|archive|stats)\b/

export const test = base.extend<{ errors: string[] }>({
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
        errors.push(`console: ${m.text()} (${from})`)
      })
      await use(errors)
      expect(errors, 'the page logged errors').toEqual([])
    },
    { auto: true },
  ],
})

export { expect }

/** Open a console route (the console uses a hash router). */
export async function open(page: Page, route: string) {
  await page.goto(`/#${route}`)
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

/** Open a run's own page from its row: a click opens the run in a panel, which leads there.
 * The click is on the start time: the middle of a row can be its Copy ID button. */
export async function openRun(page: Page, row: Locator) {
  await row.getByRole('cell').first().click()
  await page.getByRole('dialog').getByRole('link', { name: 'Open full page' }).click()
  await expect(page.getByRole('dialog')).toBeHidden()
}
