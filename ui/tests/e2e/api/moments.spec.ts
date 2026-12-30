// A parameter that is a date and time: seen on the reader's clock, sent in UTC.
import type { Page } from '@playwright/test'
import type { ParameterInfo } from '../../../src/api/schema'
import { listedPipeline, stats, type FakeApi } from '../../fake/api'
import { expect, open, stopClocks, test } from '../fixtures'

/** `backfill`, which takes one moment, as the API lists it. */
function backfill(api: FakeApi, over: Partial<ParameterInfo> = {}) {
  api.db.pipelines.push(listedPipeline({ name: 'backfill', parameters: [{ name: 'since', type: 'string', format: 'date-time', description: 'Updated from here.', required: false, ...over }] }))
}

const field = (page: Page) => page.locator('#p-since')
const picker = (page: Page) => page.getByRole('dialog', { name: 'Date and time of since' })
const button = (page: Page) => page.getByRole('button', { name: 'Pick a date and time: since' })
const time = (page: Page) => picker(page).getByRole('textbox', { name: 'Time' })
const listed = (page: Page, name: string) => picker(page).getByRole('group', { name: 'Times' }).getByRole('button', { name, exact: true })
const next = (page: Page) => page.getByRole('button', { name: 'Next: when and how' }).click()

async function start(page: Page, api: FakeApi) {
  await next(page)
  await page.getByRole('button', { name: 'Next: check and start' }).click()
  await page.getByRole('button', { name: 'Start backfill' }).click()
  await expect.poll(() => api.sent('POST', /^\/pipelines\/.*\/run$/).length).toBe(1)
  return api.sent('POST', /^\/pipelines\/.*\/run$/)[0].query
}

test.describe('in Jerusalem', () => {
  test.use({ timezoneId: 'Asia/Jerusalem' })
  test.beforeEach(async ({ page, api }) => stopClocks(page, api, Date.parse('2026-12-27T10:20:30Z')))

  test('the day, a listed time and the exact seconds are picked, and sent in UTC', async ({ page, api, server }) => {
    backfill(api)
    await open(page, '/pipelines/backfill/run', server)
    await expect(field(page)).toHaveAttribute('placeholder', 'YYYY-MM-DD HH:MM:SS')
    await field(page).click()
    await picker(page).getByRole('button', { name: /December 15th, 2026/ }).click()
    await expect(field(page)).toHaveValue('2026-12-15 00:00:00')
    await listed(page, '17:30').click()
    await expect(listed(page, '17:30')).toHaveAttribute('aria-pressed', 'true')
    await expect(time(page)).toHaveValue('17:30:00')
    await time(page).fill('17:30:42')
    await expect(field(page)).toHaveValue('2026-12-15 17:30:42')
    await expect(listed(page, '17:30')).toHaveAttribute('aria-pressed', 'false')
    await expect(picker(page)).toContainText('UTC+2')
    await page.keyboard.press('Escape')
    await expect(picker(page)).toBeHidden()
    await expect(field(page)).toHaveAccessibleDescription('Updated from here. Sent as 2026-12-15T15:30:42Z')
    expect(await start(page, api)).toEqual({ since: '2026-12-15T15:30:42Z' })
  })

  test('Now, a time without a day, and Clear', async ({ page, api, server }) => {
    backfill(api)
    await open(page, '/pipelines/backfill/run', server)
    await field(page).click()
    await listed(page, '09:00').click()
    await expect(field(page)).toHaveValue('2026-12-27 09:00:00')
    await picker(page).getByRole('button', { name: 'Now' }).click()
    await expect(field(page)).toHaveValue('2026-12-27 12:20:30')
    await page.getByRole('button', { name: 'Clear since' }).click()
    await expect(field(page)).toHaveValue('')
    await expect(field(page)).toBeFocused()
    await expect(picker(page)).toBeHidden()
    expect(await start(page, api)).toEqual({})
  })

  test('a time goes to the day that is written, alone or with an hour the clocks skip', async ({ page, api, server }) => {
    backfill(api)
    await open(page, '/pipelines/backfill/run', server)
    await field(page).click()
    await field(page).fill('2026-12-15')
    await expect(picker(page).getByRole('gridcell', { selected: true })).toHaveText('15')
    await listed(page, '17:30').click()
    await expect(field(page)).toHaveValue('2026-12-15 17:30:00')
    // Before half a time too.
    for (const typed of ['2026-12-16 9:30', '2026-12-16 17:', '2026-12-16T17:30:00']) {
      await field(page).fill(typed)
      await listed(page, '09:30').click()
      await expect(field(page)).toHaveValue('2026-12-16 09:30:00')
    }
    // On 27 March 2026 Israel goes from 02:00 to 03:00.
    await field(page).fill('2026-03-27 02:30:00')
    await listed(page, '04:00').click()
    await expect(field(page)).toHaveValue('2026-03-27 04:00:00')
    await listed(page, '02:30').click()
    await expect(field(page)).toHaveValue('2026-03-27 03:30:00')
  })

  test('Now is this moment also in the hour the clocks repeat', async ({ page, api, server }) => {
    // 01:30 for the second time that night.
    await stopClocks(page, api, Date.parse('2026-10-24T23:30:00Z'))
    backfill(api)
    await open(page, '/pipelines/backfill/run', server)
    await field(page).click()
    await picker(page).getByRole('button', { name: 'Now' }).click()
    await expect(field(page)).toHaveValue('2026-10-24T23:30:00Z')
    await expect(time(page)).toHaveValue('01:30:00')
    await expect(picker(page)).toContainText('UTC+2')
    await page.keyboard.press('Escape')
    expect(await start(page, api)).toEqual({ since: '2026-10-24T23:30:00Z' })
  })

  test('it works from the keyboard alone', async ({ page, api, server }) => {
    backfill(api)
    await open(page, '/pipelines/backfill/run', server)
    await button(page).focus()
    await page.keyboard.press('Enter')
    await expect(picker(page).locator(':focus')).toHaveCount(1)

    // One of the times is a tab stop; the arrows go to the others.
    await listed(page, '09:00').focus()
    await page.keyboard.press('ArrowDown')
    await expect(listed(page, '09:30')).toBeFocused()
    await page.keyboard.press('ArrowUp')
    await page.keyboard.press('Home')
    await page.keyboard.press('ArrowUp')
    await expect(listed(page, '00:00')).toBeFocused()
    await page.keyboard.press('End')
    await expect(listed(page, '23:30')).toBeFocused()
    await page.keyboard.press('Enter')
    await expect(field(page)).toHaveValue('2026-12-27 23:30:00')

    // In the time, the arrows step the part the caret is in.
    await time(page).focus()
    await time(page).evaluate((el: HTMLInputElement) => el.setSelectionRange(0, 0))
    await page.keyboard.press('ArrowUp')
    await expect(time(page)).toHaveValue('00:30:00')
    await time(page).evaluate((el: HTMLInputElement) => el.setSelectionRange(6, 6))
    await page.keyboard.press('ArrowDown')
    await expect(time(page)).toHaveValue('00:30:59')
    // What is not whole yet is read when the field is left; what is no time goes back.
    await time(page).fill('1645')
    await page.keyboard.press('Tab')
    await expect(field(page)).toHaveValue('2026-12-27 16:45:00')
    await time(page).fill('1745')
    await page.keyboard.press('Enter')
    await expect(field(page)).toHaveValue('2026-12-27 17:45:00')
    await time(page).fill('25:00:00')
    await page.keyboard.press('ArrowUp')
    await page.keyboard.press('Tab')
    await expect(time(page)).toHaveValue('17:45:00')

    await page.keyboard.press('Escape')
    await expect(picker(page)).toBeHidden()
    // The side panel is still there, and asks nothing.
    await expect(field(page)).toHaveValue('2026-12-27 17:45:00')
  })

  test('typing goes on while the picker is open, which follows; Escape and the button close it', async ({ page, api, server }) => {
    backfill(api)
    await open(page, '/pipelines/backfill/run', server)
    await field(page).click()
    await field(page).pressSequentially('2025-03-09 08:15')
    await expect(field(page)).toBeFocused()
    await expect(picker(page).getByRole('gridcell', { selected: true })).toHaveText('9')
    await expect(time(page)).toHaveValue('08:15:00')
    await picker(page).getByRole('button', { name: /Next Month/ }).click()
    await picker(page).getByRole('button', { name: /April 1st, 2025/ }).click()
    await expect(field(page)).toHaveValue('2025-04-01 08:15:00')
    await field(page).press('Escape')
    await expect(picker(page)).toBeHidden()
    await expect(field(page)).toBeVisible()
    await button(page).click()
    await expect(picker(page)).toBeVisible()
    await button(page).press('Escape')
    await expect(picker(page)).toBeHidden()
    await field(page).click()
    await page.getByRole('heading', { name: 'Parameters', exact: true }).click()
    await expect(picker(page)).toBeHidden()
    // Israel is at UTC+3 in April.
    expect(await start(page, api)).toEqual({ since: '2025-04-01T05:15:00Z' })
  })

  test('what does not exist is told under the field, an hour the clocks skip too', async ({ page, api, server }) => {
    backfill(api, { required: true })
    await open(page, '/pipelines/backfill/run', server)
    for (const wrong of ['2026-12-27', '2026-02-30 10:00:00', '2026-12-27 24:00:00', '2026-12-27 9:5', 'now-1d', '2026-03-27 02:30:00']) {
      await field(page).fill(wrong)
      await next(page)
      await expect(field(page)).toHaveAccessibleDescription('Enter a date and time that exist, e.g. 2026-12-27 17:30:00.')
    }
    // As Kibana copies one: it has its zone, and goes as it is.
    await field(page).fill('2026-12-27T15:30:00.250Z')
    await expect(field(page)).toHaveAccessibleDescription(/Sent as 2026-12-27T15:30:00.250Z/)
    expect(await start(page, api)).toEqual({ since: '2026-12-27T15:30:00.250Z' })
  })

  test('an earlier run’s moment is shown on the reader’s clock, and sent again as it was', async ({ page, api, server }) => {
    backfill(api, { default: '2026-01-01T00:00:00Z' })
    api.db.executions[0].pipeline_name = 'backfill'
    api.db.stats.set('e-run-0001', stats(api.db.executions[0], { runtime_params: { since: '2026-12-01T10:00:00.123+01:00' } }))
    await open(page, '/pipelines/backfill/run?from=e-run-0001', server)
    await expect(field(page)).toHaveValue('2026-12-01 11:00:00')
    await field(page).fill('')
    await expect(field(page)).toHaveAttribute('placeholder', 'Default: 2026-01-01 02:00:00')
    await field(page).fill('2026-12-01 11:00:00')
    expect(await start(page, api)).toEqual({ since: '2026-12-01T10:00:00.123+01:00' })
  })
})

for (const [timezoneId, zone, sent] of [
  ['UTC', 'UTC', '2026-12-27T17:30:00Z'],
  ['America/St_Johns', 'UTC-3:30', '2026-12-27T21:00:00Z'],
]) {
  test.describe(timezoneId, () => {
    test.use({ timezoneId })
    test(`the zone is named, ${zone}`, async ({ page, api, server }) => {
      backfill(api)
      await open(page, '/pipelines/backfill/run', server)
      await field(page).click()
      await field(page).fill('2026-12-27 17:30:00')
      await expect(picker(page).getByText(zone, { exact: true })).toBeVisible()
      await page.keyboard.press('Escape')
      expect(await start(page, api)).toEqual({ since: sent })
    })
  })
}

test.describe('of a pipeline with its own clock', () => {
  test.use({ timezoneId: 'America/New_York' })

  const says = (text: string) => `The pipeline gets ${text} (Asia/Jerusalem)`
  // The texts are those of the framework: tests/unit/test_text_format_params.py, test_timezone_params.py.
  for (const [text_format, written] of [
    [
      '%Y-%m-%d %H:%M:%S',
      [
        ['2026-12-27T15:30:00Z', '2026-12-27 17:30:00'],
        // Israel goes to summer time, and back an hour later that night.
        ['2026-03-26T23:59:59Z', '2026-03-27 01:59:59'],
        ['2026-03-27T00:00:00Z', '2026-03-27 03:00:00'],
        ['2026-10-24T22:30:00Z', '2026-10-25 01:30:00'],
        ['2026-10-24T23:30:00Z', '2026-10-25 01:30:00'],
      ],
    ],
    ['100%% at %H:%M:%S.%f%z', [['2026-12-27T15:30:00.1Z', '100% at 17:30:00.100000+0200']]],
    [null, [['2026-10-24T22:30:00.25Z', '2026-10-25T01:30:00.25+03:00']]],
  ] as const)
    test(`the text its hooks get is under the field: ${text_format ?? 'no format'}`, async ({ page, api, server }) => {
      backfill(api, { timezone: 'Asia/Jerusalem', text_format })
      await open(page, '/pipelines/backfill/run', server)
      await expect(page.getByText('The pipeline gets')).toBeHidden()
      for (const [sent, got] of written) {
        await field(page).fill(sent)
        await expect(field(page)).toHaveAccessibleDescription(`Updated from here. Sent as ${sent} ${says(got)}`)
      }
      expect(await start(page, api)).toEqual({ since: written.at(-1)![0] })
    })

  test('it is picked on the reader’s clock, and UTC is written with a Z', async ({ page, api, server }) => {
    backfill(api, { timezone: 'UTC' })
    await open(page, '/pipelines/backfill/run', server)
    await field(page).fill('2026-12-27 10:30:00')
    await expect(field(page)).toHaveAccessibleDescription(/Sent as 2026-12-27T15:30:00Z The pipeline gets 2026-12-27T15:30:00Z \(UTC\)/)
  })

  test('a long text wraps in half of the form', async ({ page, api, server }) => {
    const zoned = (name: string): ParameterInfo => ({ name, type: 'string', format: 'date-time', required: false, timezone: 'America/Argentina/ComodRivadavia' })
    api.db.pipelines.push(listedPipeline({ name: 'backfill', parameters: [zoned('since'), zoned('until')] }))
    await open(page, '/pipelines/backfill/run', server)
    await field(page).fill('2026-12-27T15:30:00.123456789Z')
    const line = page.getByText('The pipeline gets')
    await expect(line).toHaveText('The pipeline gets 2026-12-27T12:30:00.123456789-03:00 (America/Argentina/ComodRivadavia)')
    const [text, box] = [(await line.boundingBox())!, (await page.locator('#p-until').boundingBox())!]
    expect(text.x + text.width).toBeLessThanOrEqual(box.x)
    expect(await line.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(true)
  })

  test('nothing is said of a moment the pipeline refuses, or a zone the browser does not know', async ({ page, api, server }) => {
    backfill(api, { timezone: 'Asia/Jerusalem' })
    api.db.pipelines.push(
      listedPipeline({ name: 'offsets', parameters: [{ name: 'since', type: 'string', format: 'date-time', required: false, timezone: 'Asia/Jerusalem', text_format: '%H:%M%z' }] }),
      listedPipeline({ name: 'elsewhere', parameters: [{ name: 'since', type: 'string', format: 'date-time', required: false, timezone: 'Mars/Olympus' }] }),
    )
    for (const [pipeline, sent] of [
      ['backfill', '9999-12-31T23:59:59Z'],
      ['backfill', '1900-01-01T00:00:00Z'],
      ['offsets', '1900-01-01T00:00:00Z'],
      ['elsewhere', '2026-12-27T15:30:00Z'],
    ]) {
      await open(page, `/pipelines/${pipeline}/run`, server)
      await field(page).fill(sent)
      await expect(field(page)).toHaveAccessibleDescription(new RegExp(`Sent as ${sent}$`))
    }
  })
})
