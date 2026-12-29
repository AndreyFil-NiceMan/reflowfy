import type { Page } from '@playwright/test'
import { history, historyStatus } from '../../fake/api'
import { expect, open, stopClocks, test } from '../fixtures'

// Thursday noon, by the reader's own clock whatever its zone.
const NOW = new Date(2026, 11, 17, 12, 0).getTime()
const HOUR = 3_600_000

test.use({ seed: false })
test.beforeEach(({ page, api }) => stopClocks(page, api, NOW))

const button = (page: Page, name: string | RegExp) => page.getByRole('button', { name, exact: true })
const range = (page: Page) => page.locator('.range-button')
const timeline = (page: Page) => page.getByRole('region', { name: 'Timeline' })
const menu = (page: Page) => page.getByRole('dialog', { name: 'Time range' })
const field = (page: Page, name: 'From' | 'To') => menu(page).getByRole('textbox', { name, exact: true })
/** A day of the calendar, by its number in a month that is shown. */
const day = (page: Page, month: string, n: number) => menu(page).getByRole('grid', { name: month }).getByRole('button', { name: new RegExp(`\\b${n}(st|nd|rd|th)?\\b`) }).first()
const openMenu = async (page: Page) => {
  await range(page).click()
  await expect(menu(page)).toBeVisible()
}

test.describe('the buttons beside the range', () => {
  test('zoom, move, take back and return to live, each until there is no further', async ({ page, server }) => {
    await open(page, '/', server)
    await expect(range(page)).toHaveText('Last 6 hours')
    await expect(button(page, 'Live')).toHaveAttribute('aria-pressed', 'true')
    await expect(button(page, 'Back to the previous range')).toBeDisabled()
    // Live already: nothing to take back.
    await button(page, 'Live').click()
    await expect(button(page, 'Back to the previous range')).toBeDisabled()

    await button(page, 'Zoom in').click()
    // Around now, which stays where it is.
    await expect(range(page)).toHaveText('Today 09:00 to 12:30')
    await expect(button(page, 'Back to live')).toHaveAttribute('aria-pressed', 'false')
    await button(page, 'Zoom in').click()
    await expect(range(page)).toHaveText('Today 09:52 to 11:37')
    await button(page, 'Move back in time').click()
    await expect(range(page)).toHaveText('Today 09:00 to 10:45')
    await button(page, 'Move forward in time').click()
    await expect(range(page)).toHaveText('Today 09:52 to 11:37')
    await button(page, 'Zoom out').click()
    await expect(range(page)).toHaveText('Today 09:00 to 12:30')
    for (const before of ['Today 09:52 to 11:37', 'Today 09:00 to 10:45', 'Today 09:52 to 11:37', 'Today 09:00 to 12:30', 'Last 6 hours']) {
      await button(page, 'Back to the previous range').click()
      await expect(range(page)).toHaveText(before)
    }
    await expect(button(page, 'Back to the previous range')).toBeDisabled()

    await button(page, 'Zoom in').click()
    await button(page, 'Back to live').click()
    await expect(range(page)).toHaveText('Last 6 hours')
    await expect(button(page, 'Live')).toBeVisible()
  })

  test('stop at the closest zoom, and at the day that is kept', async ({ page, server }) => {
    await open(page, '/?last=900000', server)
    for (let i = 0; i < 4; i++) await button(page, 'Zoom in').click()
    await expect(timeline(page)).toContainText('2 minutes in view')
    await expect(button(page, 'Zoom in')).toBeDisabled()

    for (let i = 0; i < 10; i++) {
      if (await button(page, 'Zoom out').isDisabled()) break
      await button(page, 'Zoom out').click()
    }
    await expect(range(page)).toHaveText('Yesterday 12:00 to Today 16:00')
    for (const name of ['Zoom out', 'Move back in time', 'Move forward in time']) await expect(button(page, name)).toBeDisabled()
    await expect(button(page, 'Zoom in')).toBeEnabled()
    await button(page, 'Zoom in').click()
    await expect(button(page, 'Move back in time')).toBeEnabled()
    await expect(button(page, 'Move forward in time')).toBeEnabled()
  })

  test('take back only the steps that changed the range', async ({ page, server }) => {
    await open(page, `/?from=${NOW - 6 * HOUR}&to=${NOW}`, server)
    await page.getByRole('group', { name: /^Run timeline/ }).focus()
    // Three steps to the edge, and three against it.
    for (let i = 0; i < 6; i++) await page.keyboard.press('ArrowRight')
    await expect(range(page)).toHaveText('Today 10:00 to 16:00')
    await expect(page).toHaveURL(new RegExp(`#/\\?from=${NOW - 2 * HOUR}&to=${NOW + 4 * HOUR}$`))
    // The same quick range again is no step either.
    for (let i = 0; i < 2; i++) {
      await openMenu(page)
      await menu(page).getByRole('button', { name: 'Last hour' }).click()
    }
    await expect(page).toHaveURL(/#\/\?last=3600000$/)
    const undo = button(page, 'Back to the previous range')
    for (const before of ['Today 10:00 to 16:00', 'Today 09:00 to 15:00', 'Today 07:30 to 13:30', 'Today 06:00 to 12:00']) {
      await undo.click()
      await expect(range(page)).toHaveText(before)
    }
    await expect(undo).toBeDisabled()
  })

  test('say what they do under the pointer', async ({ page, server }) => {
    await open(page, '/', server)
    for (const name of ['Move back in time', 'Move forward in time', 'Zoom out', 'Zoom in']) {
      await button(page, name).hover()
      await expect(page.locator('[data-slot=tooltip-content]').filter({ hasText: name })).toBeVisible()
    }
  })
})

test.describe('the address', () => {
  test('holds the range over a reload, and none for the usual one', async ({ page, server }) => {
    await open(page, '/', server)
    await openMenu(page)
    await button(page, 'Last hour').click()
    await expect(page).toHaveURL(/#\/\?last=3600000$/)
    await page.reload()
    await expect(range(page)).toHaveText('Last hour')
    await expect(timeline(page)).toContainText('1.2 hours in view')

    await button(page, 'Zoom in').click()
    await expect(page).toHaveURL(new RegExp(`#/\\?from=${NOW - HOUR / 2}&to=${NOW + HOUR / 12}$`))
    await page.reload()
    await expect(range(page)).toHaveText('Today 11:30 to 12:05')
    await button(page, 'Back to live').click()
    await expect(page).toHaveURL(/#\/$/)
  })

  test('brings the range back with the Back button, and gives it up for the link in the sidebar', async ({ page, server }) => {
    await open(page, `/?from=${NOW - 3 * HOUR}&to=${NOW - 2 * HOUR}`, server)
    await expect(range(page)).toHaveText('Today 09:00 to 10:00')
    await page.getByRole('link', { name: /All errors/ }).click()
    await expect(page.getByRole('heading', { name: 'Errors', level: 1 })).toBeVisible()
    await page.goBack()
    await expect(range(page)).toHaveText('Today 09:00 to 10:00')

    await button(page, 'Zoom out').click()
    await expect(page).toHaveURL(new RegExp(`from=${NOW - 3.5 * HOUR}&to=${NOW - 1.5 * HOUR}$`))
    await page.getByRole('link', { name: 'Overview', exact: true }).first().click()
    await expect(range(page)).toHaveText('Last 6 hours')
    await expect(button(page, 'Back to the previous range')).toBeDisabled()
    await page.goBack()
    await expect(range(page)).toHaveText('Today 08:30 to 10:30')
  })

  for (const [what, search] of [
    ['no numbers', 'last=soon'],
    ['a range too short', 'last=1000'],
    ['an end before its start', `from=${NOW}&to=${NOW - HOUR}`],
    ['times no clock can show', 'from=1e20&to=2e20'],
    ['days that are not kept', `last=${7 * 24 * HOUR}`],
  ])
    test(`with ${what} shows the usual range`, async ({ page, server }) => {
      await open(page, `/?${search}`, server)
      await expect(range(page)).toHaveText('Last 6 hours')
      await expect(timeline(page)).toContainText('7 hours in view')
    })

  test('with a length no quick range has says how long it is', async ({ page, server }) => {
    await open(page, `/?last=${2.5 * HOUR}`, server)
    await expect(range(page)).toHaveText('Last 2h 30m')
  })

  test('of older hours than are kept shows the oldest that are', async ({ page, server }) => {
    await open(page, `/?from=${NOW - 72 * HOUR}&to=${NOW - 70 * HOUR}`, server)
    await expect(range(page)).toHaveText('Yesterday 12:00 to 14:00')
    await expect(button(page, 'Move back in time')).toBeDisabled()
  })
})

test.describe('the range menu', () => {
  test('offers what Postgres keeps, and says what more needs', async ({ page, server }) => {
    await open(page, '/', server)
    await openMenu(page)
    await expect(menu(page).getByRole('button', { name: 'Last 6 hours' })).toHaveAttribute('aria-pressed', 'true')
    await expect(button(page, 'Last hour')).toHaveAttribute('aria-pressed', 'false')
    for (const name of ['Last 7 days', 'Last 30 days']) {
      await expect(button(page, name)).toBeDisabled()
      await expect(button(page, name)).toHaveAttribute('title', 'Older than Postgres keeps finished runs: needs ClickHouse history')
    }
    await expect(menu(page)).toContainText('The last 24 hours can be shown. More needs ClickHouse history.')
    await button(page, 'Last 24 hours').click()
    await expect(menu(page)).toBeHidden()
    await expect(range(page)).toHaveText('Last 24 hours')
    await expect(timeline(page)).toContainText('1.2 days in view')
  })

  test('offers the days the history keeps', async ({ page, api, server }) => {
    api.db.history = history({ status: historyStatus({ retention_days: 14, max_range_days: 14 }) })
    await open(page, '/', server)
    await openMenu(page)
    await expect(button(page, 'Last 30 days')).toBeDisabled()
    await expect(button(page, 'Last 30 days')).toHaveAttribute('title', 'This deployment keeps 14 days of history')
    await expect(menu(page)).toContainText('History is kept for 14 days.')
    await button(page, 'Last 7 days').click()
    await expect(range(page)).toHaveText('Last 7 days')
    await expect(page).toHaveURL(/last=604800000$/)
  })

  test('closes with Escape and changes nothing', async ({ page, server }) => {
    await open(page, '/', server)
    await openMenu(page)
    await field(page, 'From').fill('01:00')
    await page.keyboard.press('Escape')
    await expect(menu(page)).toBeHidden()
    await expect(range(page)).toBeFocused()
    await expect(range(page)).toHaveText('Last 6 hours')
    // Opened again it is the range on the screen, not what was typed.
    await openMenu(page)
    await expect(field(page, 'From')).toHaveValue('06:00')
    await expect(field(page, 'To')).toHaveValue('13:00')
  })
})

test.describe('a range of one\'s own', () => {
  const apply = (page: Page) => button(page, 'Apply').click()

  test('takes two times of a day', async ({ page, server }) => {
    await open(page, '/', server)
    await openMenu(page)
    await field(page, 'From').fill('9:15')
    await field(page, 'To').fill('11:45')
    await field(page, 'To').press('Enter')
    await expect(menu(page)).toBeHidden()
    await expect(range(page)).toHaveText('Today 09:15 to 11:45')
    await expect(timeline(page)).toContainText('2.5 hours in view')
    await expect(page).toHaveURL(new RegExp(`from=${NOW - 2.75 * HOUR}&to=${NOW - 0.25 * HOUR}$`))
  })

  test('refuses an end before its start, a time ahead of what is planned and one long gone', async ({ page, api, server }) => {
    api.db.history = history({ status: historyStatus({ retention_days: 3, max_range_days: 3 }) })
    await open(page, '/', server)
    await openMenu(page)
    const says = menu(page).getByRole('alert')
    await expect(says).toHaveCount(0)
    await field(page, 'From').fill('11:00')
    await field(page, 'To').fill('11:00')
    await apply(page)
    await expect(says).toHaveText('“To” must be after “From”.')

    // As far ahead as a sixth of what is kept.
    await field(page, 'From').fill('23:59')
    await field(page, 'To').fill('23:59')
    await apply(page)
    await expect(says).toHaveText('That is too far ahead. Scheduled runs are shown until Today 23:58.')

    await day(page, 'December 2026', 14).click()
    // Another day picked: what was wrong is no longer said.
    await expect(says).toHaveCount(0)
    await day(page, 'December 2026', 14).click()
    await field(page, 'To').fill('03:00')
    await apply(page)
    await expect(says).toHaveText('That is too long ago. History is kept for 3 days.')
    await expect(range(page)).toHaveText('Last 6 hours')
  })

  test('does not take what is not a time', async ({ page, server }) => {
    await open(page, '/', server)
    await openMenu(page)
    for (const wrong of ['25:00', '12', 'noon', '']) {
      await field(page, 'From').fill(wrong)
      await apply(page)
      expect(await field(page, 'From').evaluate((f: HTMLInputElement) => f.validity.valid), wrong).toBe(false)
      await expect(menu(page)).toBeVisible()
    }
    await expect(range(page)).toHaveText('Last 6 hours')
  })

  test('takes days from the calendar, whole until a time is typed', async ({ page, api, server }) => {
    api.db.history = history()
    await open(page, '/', server)
    await openMenu(page)
    // Two months, the last that can be shown; Monday first.
    await expect(menu(page).getByRole('grid', { name: 'November 2026' })).toBeVisible()
    await expect(menu(page).getByRole('grid', { name: 'December 2026' })).toBeVisible()
    await expect(menu(page).locator('th').first()).toHaveText('Mo')
    await day(page, 'December 2026', 8).click()
    await expect(field(page, 'From')).toHaveValue('00:00')
    await expect(field(page, 'To')).toHaveValue('23:59')
    await expect(menu(page)).toContainText('Tue 8 Dec')
    await day(page, 'December 2026', 10).click()
    await expect(menu(page)).toContainText('Thu 10 Dec')
    await expect(day(page, 'December 2026', 8)).toHaveAttribute('data-range-start', 'true')
    await expect(day(page, 'December 2026', 9)).toHaveAttribute('data-range-middle', 'true')
    await expect(day(page, 'December 2026', 10)).toHaveAttribute('data-range-end', 'true')
    await apply(page)
    // Until the midnight that ends the last day.
    await expect(range(page)).toHaveText('8 Dec 00:00 to 11 Dec 00:00')
    await expect(timeline(page)).toContainText('3 days in view')
  })

  test('of one day picked twice is that day', async ({ page, api, server }) => {
    api.db.history = history()
    await open(page, '/', server)
    await openMenu(page)
    for (let i = 0; i < 2; i++) await day(page, 'December 2026', 8).click()
    await apply(page)
    await expect(range(page)).toHaveText('8 Dec 00:00 to 9 Dec 00:00')
  })

  test('is cut to what is kept, not moved into it', async ({ page, api, server }) => {
    api.db.history = history({ status: historyStatus({ retention_days: 7, max_range_days: 7 }) })
    await open(page, '/', server)
    await openMenu(page)
    await day(page, 'December 2026', 10).click()
    await day(page, 'December 2026', 11).click()
    await apply(page)
    await expect(range(page)).toHaveText('10 Dec 12:10 to 12 Dec 00:00')
  })

  test('has no days that cannot be shown, and goes through the months that can', async ({ page, api, server }) => {
    api.db.history = history({ status: historyStatus({ retention_days: 60, max_range_days: 60 }) })
    await open(page, '/', server)
    await openMenu(page)
    await expect(day(page, 'December 2026', 22)).toBeEnabled()
    await expect(day(page, 'December 2026', 23)).toBeDisabled()
    const [back, on] = [menu(page).getByRole('button', { name: /previous month/i }), menu(page).getByRole('button', { name: /next month/i })]
    await expect(on).toHaveAttribute('aria-disabled', 'true')
    await back.click()
    await expect(menu(page).getByRole('grid', { name: 'October 2026' })).toBeVisible()
    await expect(day(page, 'October 2026', 17)).toBeDisabled()
    await expect(day(page, 'October 2026', 18)).toBeEnabled()
    await expect(back).toHaveAttribute('aria-disabled', 'true')
    await day(page, 'October 2026', 30).click()
    await on.click()
    await expect(menu(page).getByRole('grid', { name: 'October 2026' })).toHaveCount(0)
    await day(page, 'December 2026', 1).click()
    await apply(page)
    await expect(range(page)).toHaveText('30 Oct 00:00 to 2 Dec 00:00')
  })

  test('is one month where only the last day is kept', async ({ page, server }) => {
    await open(page, '/', server)
    await openMenu(page)
    await expect(menu(page).getByRole('grid')).toHaveCount(1)
    await expect(day(page, 'December 2026', 15)).toBeDisabled()
    await expect(day(page, 'December 2026', 18)).toBeDisabled()
    await day(page, 'December 2026', 16).click()
    await day(page, 'December 2026', 16).click()
    await apply(page)
    await expect(range(page)).toHaveText('Yesterday 12:00 to Today 00:00')
  })
})
