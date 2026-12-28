// A parameter that is a day: typed, or picked in its calendar.
import type { Page } from '@playwright/test'
import type { ParameterInfo } from '../../../src/api/schema'
import { listedPipeline, type FakeApi } from '../../fake/api'
import { expect, open, stopClocks, test } from '../fixtures'

/** `backfill`, which takes a day it needs and one it does not, as the API lists them. */
function backfill(api: FakeApi, over: Partial<ParameterInfo> = {}) {
  const day = { type: 'string', format: 'date', description: '' }
  api.db.pipelines.push(
    listedPipeline({
      name: 'backfill',
      parameters: [
        { ...day, name: 'from_day', required: true, ...over },
        { ...day, name: 'to_day', required: false },
      ],
    }),
  )
}

const day = (page: Page, name = 'from_day') => page.locator(`#p-${name}`)
const calendar = (page: Page, name = 'from_day') => page.getByRole('dialog', { name: `Day of ${name}` })
const openCalendar = (page: Page, name = 'from_day') => page.getByRole('button', { name: `Pick a day: ${name}` }).click()
const next = (page: Page) => page.getByRole('button', { name: 'Next: when and how' }).click()

async function start(page: Page, api: FakeApi) {
  await next(page)
  await page.getByRole('button', { name: 'Next: check and start' }).click()
  await page.getByRole('button', { name: 'Start backfill' }).click()
  await expect.poll(() => api.sent('POST', /^\/pipelines\/.*\/run$/).length).toBe(1)
  return api.sent('POST', /^\/pipelines\/.*\/run$/)[0].query
}

test('a day is picked in the calendar, and one that was cleared is not sent', async ({ page, api, server }) => {
  await stopClocks(page, api, new Date(2026, 11, 27, 12, 0).getTime())
  backfill(api)
  await open(page, '/pipelines/backfill/run', server)
  await expect(day(page)).toHaveAttribute('placeholder', 'YYYY-MM-DD')

  await openCalendar(page)
  await calendar(page).getByRole('combobox', { name: 'Choose the Month' }).selectOption({ label: 'Feb' })
  await calendar(page).getByRole('button', { name: /February 3rd, 2026/ }).click()
  await expect(calendar(page)).toBeHidden()
  await expect(day(page)).toHaveValue('2026-02-03')

  await openCalendar(page, 'to_day')
  await expect(calendar(page, 'to_day').getByRole('button', { name: 'Clear' })).toBeDisabled()
  await calendar(page, 'to_day').getByRole('button', { name: 'Yesterday' }).click()
  await expect(day(page, 'to_day')).toHaveValue('2026-12-26')
  await openCalendar(page, 'to_day')
  await calendar(page, 'to_day').getByRole('button', { name: 'Clear' }).click()
  expect(await start(page, api)).toEqual({ from_day: '2026-02-03' })
})

test('the calendar opens on the day that was typed, and works from the keyboard', async ({ page, api, server }) => {
  backfill(api)
  await open(page, '/pipelines/backfill/run', server)
  await day(page).fill(' 1999-07-14 ')
  await page.getByRole('button', { name: 'Pick a day: from_day' }).focus()
  await page.keyboard.press('Enter')
  await expect(calendar(page).getByRole('gridcell', { selected: true })).toHaveText('14')
  await calendar(page).getByRole('button', { name: /July 14th, 1999/ }).focus()
  await page.keyboard.press('ArrowRight')
  await page.keyboard.press('Enter')
  await expect(day(page)).toHaveValue('1999-07-15')

  // Escape closes the calendar, and not the side panel under it.
  await openCalendar(page)
  await expect(calendar(page)).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(calendar(page)).toBeHidden()
  await expect(day(page)).toHaveValue('1999-07-15')
})

test('a day that does not exist is told under its field', async ({ page, api, server }) => {
  backfill(api)
  await open(page, '/pipelines/backfill/run', server)
  await day(page).fill('2026-02-30')
  await next(page)
  await expect(day(page)).toBeFocused()
  await expect(day(page)).toHaveAccessibleDescription('Enter a day that exists as YYYY-MM-DD, e.g. 2026-12-27.')
  await day(page).fill('27/12/2026')
  await expect(day(page)).toHaveAttribute('aria-invalid', 'true')
  await day(page).fill(' 2026-02-28 ')
  await expect(day(page)).toHaveAttribute('aria-invalid', 'false')
  expect(await start(page, api)).toEqual({ from_day: '2026-02-28' })
})

test('a default is in the field, and shows in it when it is cleared', async ({ page, api, server }) => {
  backfill(api, { required: false, default: '2026-01-01' })
  await open(page, '/pipelines/backfill/run', server)
  await expect(day(page)).toHaveValue('2026-01-01')
  await openCalendar(page)
  await calendar(page).getByRole('button', { name: 'Clear' }).click()
  await expect(day(page)).toHaveAttribute('placeholder', 'Default: 2026-01-01')
})

// 01:30 on the 27th in Auckland is still the 26th in London, and 22:30 in Los Angeles is the 27th there.
for (const [timezoneId, at, today] of [
  ['Pacific/Auckland', '2026-12-26T12:30:00Z', '2026-12-27'],
  ['America/Los_Angeles', '2026-12-28T06:30:00Z', '2026-12-27'],
]) {
  test.describe(timezoneId, () => {
    test.use({ timezoneId })
    test('Today is the day where the reader is', async ({ page, api, server }) => {
      await stopClocks(page, api, Date.parse(at))
      backfill(api)
      await open(page, '/pipelines/backfill/run', server)
      await openCalendar(page)
      await calendar(page).getByRole('button', { name: 'Today', exact: true }).click()
      await expect(day(page)).toHaveValue(today)
      await openCalendar(page)
      await expect(calendar(page).getByRole('gridcell', { selected: true })).toHaveText('27')
    })
  })
}
