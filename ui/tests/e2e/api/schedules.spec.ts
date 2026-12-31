// Schedules on a deployment: the list, a schedule's panel, pausing and resuming, and when each cron
// fires on the Overview's timeline. The clock stands at a Thursday noon, UTC.
import type { Page } from '@playwright/test'
import type { ScheduleRow } from '../../../src/api/schema'
import { execution, history, listedPipeline, purgedRun, SCHEDULE, type FakeApi } from '../../fake/api'
import { expect, open, stopClocks, test, titled, toast } from '../fixtures'

test.use({ timezoneId: 'UTC' })

const NOON = Date.parse('2026-12-17T12:00:00Z')
const HOUR = 3_600_000
/** A time as the manager writes it, `hours` from noon. */
const at = (hours: number) => new Date(NOON + hours * HOUR).toISOString().replace('Z', '')

/** The browser and the server both at noon. */
const noon = (page: Page, api: FakeApi) => stopClocks(page, api, NOON)

const schedule = (over: Partial<ScheduleRow> = {}): ScheduleRow => ({
  ...SCHEDULE,
  next_run_at: at(14),
  last_triggered_at: null,
  upcoming_runs: [14, 38, 62].map(at),
  ...over,
})

const list = (page: Page) => page.getByRole('region', { name: 'Schedules', exact: true })
const rows = (page: Page) => list(page).locator('tbody').getByRole('row')
const row = (page: Page, name: RegExp | string) => list(page).getByRole('row', { name })
const show = (page: Page, name: RegExp) => page.getByRole('group', { name: 'Show' }).getByRole('button', { name })
const form = (page: Page) => page.getByRole('dialog', { name: /^Pause/ })
const panel = (page: Page, name: string) => page.getByRole('dialog', { name, exact: true })

test('the page waits for its lists, then says that no pipeline has a schedule', async ({ page, api, server }) => {
  api.db.schedules = []
  const release = server.hold('GET', /^\/schedules$/)
  await open(page, '/schedules', server)
  await expect.poll(() => api.sent('GET', /^\/schedules$/).length).toBeGreaterThan(0)
  await expect(page.getByLabel('Loading')).toBeVisible()
  await expect(page.getByText('No pipeline has a schedule')).toBeHidden()
  release()
  await expect(page.getByText('No pipeline has a schedule')).toBeVisible()
  await titled(page, 'Schedules')
  expect(api.sent('GET', /^\/schedules$/)[0].query).toEqual({ upcoming: '20' })
})

test('what runs next is first, then the paused ones, then those no longer in the code', async ({ page, api, server }) => {
  await noon(page, api)
  api.db.schedules = [
    schedule({ schedule_name: 'gone', enabled: false, paused: true, next_run_at: at(-90), upcoming_runs: [] }),
    schedule({ schedule_name: 'held', paused: true, paused_at: at(-2), paused_reason: 'ledger is closed', upcoming_runs: null }),
    schedule({ schedule_name: 'later' }),
    schedule({ schedule_name: 'sooner', next_run_at: at(0.5) }),
  ]
  await open(page, '/schedules', server)
  await expect(rows(page).locator('td:nth-child(3)')).toHaveText(['in 30 min Today 12:30', 'in 14 h 00 Tomorrow 02:00', 'Pausedledger is closed', 'Not in the code any more'])
  await expect(rows(page).last().getByRole('button', { name: /Pause|Resume/ })).toHaveCount(0)

  await expect(show(page, /^All/)).toHaveText('All4')
  await expect(show(page, /^Active/)).toHaveText('Active2')
  await expect(show(page, /^Paused/)).toHaveText('Paused1')
  await show(page, /^Paused/).click()
  await expect(rows(page)).toHaveCount(1)
  await expect(rows(page)).toContainText('held')
  await show(page, /^Active/).click()
  await expect(rows(page)).toHaveCount(2)
})

test('the list is narrowed by pipeline or schedule, and says when nothing matches', async ({ page, api, server }) => {
  api.db.schedules = [schedule(), schedule({ pipeline_name: 'enrich_users', schedule_name: 'weekly' })]
  await open(page, '/schedules', server)
  await expect(rows(page)).toHaveCount(2)
  const search = page.getByLabel('Filter schedules')
  await search.fill(' ENRICH_users/week ')
  await expect(rows(page)).toHaveCount(1)
  await expect(rows(page)).toContainText('weekly')
  await search.fill('nothing like it')
  await expect(page.getByText('No schedule matches')).toBeVisible()
  await search.fill('')
  await show(page, /^Paused/).click()
  await expect(page.getByText('No schedule is paused')).toBeVisible()
  await search.fill('x')
  await expect(page.getByText('No schedule matches')).toBeVisible()
})

test('a cron reads as words, and one with no words as it was written, with its zone', async ({ page, api, server }) => {
  const words: [cron: string, text: string][] = [
    ['* * * * *', 'every minute'],
    ['*/1 * * * *', 'every minute'],
    ['*/15 * * * *', 'every 15 min'],
    ['*/45 * * * *', '*/45 * * * * UTC'],
    ['5 * * * *', 'hourly at :05'],
    ['5,35 * * * *', '5,35 * * * * UTC'],
    ['5 * * * 1', '5 * * * 1 UTC'],
    ['0 2 * * *', 'daily at 02:00 UTC'],
    ['30 6 * * 1-5', 'weekdays at 06:30 UTC'],
    ['0 9 * * 0', 'Sundays at 09:00 UTC'],
    ['0 9 * * 7', 'Sundays at 09:00 UTC'],
    ['0 9 * * 3', 'Wednesdays at 09:00 UTC'],
    ['0 4 15 * *', 'monthly on day 15 at 04:00 UTC'],
    ['0 4 15 * 1', '0 4 15 * 1 UTC'],
    ['0 4 1 1 *', '0 4 1 1 * UTC'],
    ['0 */6 * * *', '0 */6 * * * UTC'],
    ['@daily', '@daily UTC'],
  ]
  api.db.schedules = words.map(([cron_expression], i) => schedule({ schedule_name: `s${String(i).padStart(2, '0')}`, cron_expression, next_run_at: at(i + 1) }))
  await open(page, '/schedules', server)
  await expect(rows(page).locator('td:nth-child(2)')).toHaveText(words.map(([, text]) => text))
})

test('the last run is shown with its state, opens over the page, and Back closes it', async ({ page, api, server }) => {
  await noon(page, api)
  api.db.executions = [execution({ execution_id: 'e-last-0001', state: 'failed', created_at: at(-3), completed_at: at(-2) })]
  api.db.schedules = [
    schedule({ schedule_name: 'a', next_run_at: at(1), last_execution_id: 'e-last-0001', last_execution_state: 'running', last_triggered_at: at(-3) }),
    // The list of runs does not reach back to it: the manager's word is left.
    schedule({ schedule_name: 'b', next_run_at: at(2), last_execution_id: 'e-gone-1', last_execution_state: 'cancelled', last_triggered_at: at(-5) }),
    // Deleted after its retention, and there is no history to open it from.
    schedule({ schedule_name: 'c', next_run_at: at(3), last_execution_id: 'e-gone-2', last_execution_state: null, last_triggered_at: at(-50) }),
    schedule({ schedule_name: 'd', next_run_at: at(4) }),
  ]
  await open(page, '/schedules', server)
  await expect(rows(page).locator('td:nth-child(4)')).toHaveText(['Failed3 h ago', 'Cancelled5 h ago', '2 d ago, no longer kept', 'Not yet'])
  await expect(rows(page).nth(1).getByRole('link')).toBeVisible()
  await expect(rows(page).nth(2).getByRole('link')).toHaveCount(0)
  await rows(page).first().getByRole('link', { name: /Failed/ }).click()
  await expect(panel(page, 'orders_sync')).toBeVisible()
  await expect(page).toHaveURL(/#\/schedules\?run=e-last-0001$/)
  await page.goBack()
  await expect(panel(page, 'orders_sync')).toBeHidden()
  await expect(page).toHaveURL(/#\/schedules$/)
})

test('the last run is linked without its state when the history may still have it', async ({ page, api, server }) => {
  api.db.history = history({ runs: { 'e-hist-1': purgedRun() } })
  api.db.schedules = [schedule({ last_execution_id: 'e-hist-1', last_execution_state: null, last_triggered_at: at(-72) })]
  await open(page, '/schedules', server)
  await rows(page).getByRole('link', { name: /ago/ }).click()
  await expect(panel(page, 'orders_sync')).toContainText('Shown from history.')
})

for (const [when, late] of [['has not been said', true], ['could not be read', false]] as const) {
  test(`the last run stays linked while it ${when} whether there is a history`, async ({ page, api, server }) => {
    api.db.history = history({ runs: { 'e-hist-1': purgedRun() } })
    api.db.schedules = [schedule({ last_execution_id: 'e-hist-1', last_execution_state: null, last_triggered_at: at(-72) })]
    if (late) server.hold('GET', /^\/analytics\/status$/)
    else api.fail('GET', /^\/analytics\/status$/, 502, {})
    const answered = late ? null : page.waitForResponse(/\/analytics\/status/)
    await open(page, '/schedules', server)
    await answered
    await expect(rows(page).getByRole('link', { name: /ago/ })).toBeVisible()
    await expect(rows(page)).not.toContainText('no longer kept')
  })
}

test('a run that a schedule starts shows at once, with the next time it will run', async ({ page, api, server }) => {
  await noon(page, api)
  api.db.schedules = [schedule()]
  await open(page, '/schedules', server)
  await expect(rows(page)).toContainText('Not yet')
  await expect.poll(() => api.streams!.length).toBeGreaterThan(0)
  const run = execution({ execution_id: 'e-tick-0001', triggered_by: 'schedule', created_at: at(0) })
  Object.assign(api.db.schedules[0], { last_execution_id: run.execution_id, last_execution_state: 'running', last_triggered_at: at(0), next_run_at: at(38) })
  api.db.executions.unshift(run)
  api.streams!.at(-1)!.send('executions', [run])
  await expect(rows(page)).toContainText('Running')
  await expect(rows(page)).toContainText('19 Dec 02:00')
  const asked = api.sent('GET', /^\/schedules$/).length
  // Its end is told by the run alone.
  api.streams!.at(-1)!.send('executions', [{ ...run, state: 'completed', completed_at: at(0) }])
  await expect(rows(page)).toContainText('Completed')
  expect(api.sent('GET', /^\/schedules$/)).toHaveLength(asked)
})

test.describe('pausing and resuming', () => {
  test('a schedule is paused with a reason from the keyboard, and resumed', async ({ page, api, server }) => {
    await open(page, '/schedules', server)
    await row(page, /nightly/).getByRole('button', { name: 'Pause' }).click()
    await expect(form(page)).toContainText('Pause orders_sync / nightly')
    // Its pipeline has no other one to pause with it.
    await expect(form(page).getByRole('checkbox')).toHaveCount(0)
    await form(page).getByLabel(/^Reason/).fill('  db maintenance ')
    await page.keyboard.press('Enter')
    await expect(toast(page)).toContainText('1 schedule paused. Manual runs still work.')
    await expect(form(page)).toBeHidden()
    expect(api.sent('POST', /^\/schedules\//).map((c) => [c.path, c.body])).toEqual([['/schedules/orders_sync/nightly/pause', { reason: 'db maintenance' }]])
    await expect(row(page, /nightly/)).toContainText('db maintenance')
    await expect(page.getByRole('complementary', { name: 'Main' }).getByLabel('1 paused')).toBeVisible()
    // Working in the form does not open the row it stands in.
    await expect(page).toHaveURL(/#\/schedules$/)

    await row(page, /nightly/).getByRole('button', { name: 'Resume' }).click()
    await expect(toast(page)).toContainText('orders_sync / nightly resumed. It runs at its next cron time, not at once.')
    expect(api.sent('POST', /\/resume$/).map((c) => [c.path, c.body])).toEqual([['/schedules/orders_sync/nightly/resume', null]])
    await expect(row(page, /nightly/).getByRole('button', { name: 'Pause' })).toBeVisible()
  })

  for (const [where, path] of [['its row', '/schedules'], ['its panel', '/schedules?schedule=orders_sync%2Fnightly'], ['the panel of its pipeline', '/pipelines/orders_sync?tab=schedules']])
    test(`from ${where}, the button keeps the focus as it turns into the other`, async ({ page, api, server }) => {
      api.db.schedules = [schedule(), schedule({ pipeline_name: 'enrich_users', schedule_name: 'weekly' })]
      await open(page, path, server)
      const at = path === '/schedules' ? row(page, /nightly/) : page.getByRole('dialog').first()
      await at.getByRole('button', { name: 'Pause', exact: true }).press('Enter')
      await form(page).getByLabel(/^Reason/).press('Enter')
      const resume = at.getByRole('button', { name: 'Resume', exact: true })
      await expect(resume).toBeFocused()
      await expect(resume).not.toHaveAttribute('aria-haspopup')
      await page.keyboard.press('Enter')
      await expect(at.getByRole('button', { name: 'Pause', exact: true })).toBeFocused()
      await expect(form(page)).toBeHidden()
    })

  test('the form goes away when someone else pauses the schedule', async ({ page, api, server }) => {
    await page.clock.install()
    await open(page, '/schedules', server)
    await row(page, /nightly/).getByRole('button', { name: 'Pause' }).click()
    await expect(form(page)).toBeVisible()
    api.db.schedules[0].paused = true
    await page.clock.runFor(16_000)
    await expect(row(page, /nightly/).getByRole('button', { name: 'Resume' })).toBeVisible()
    await expect(form(page)).toBeHidden()
  })

  test('without a reason none is sent, and one click sends one request', async ({ page, api, server }) => {
    await open(page, '/schedules', server)
    await row(page, /nightly/).getByRole('button', { name: 'Pause' }).click()
    const release = server.hold('POST', /\/pause$/)
    await form(page).getByLabel(/^Reason/).focus()
    await page.keyboard.press('Enter')
    await expect(form(page).getByRole('button', { name: 'Pausing…' })).toBeDisabled()
    await page.keyboard.press('Enter')
    release()
    await expect(toast(page)).toContainText('1 schedule paused.')
    expect(api.sent('POST', /\/pause$/).map((c) => c.body)).toEqual([{}])
    await expect(row(page, /nightly/)).toContainText('Paused')
    await row(page, /nightly/).getByRole('button', { name: /orders_sync/ }).click()
    await expect(panel(page, 'nightly')).toContainText('No reason given')
  })

  test('Cancel and Escape close the form, and it forgets what was typed', async ({ page, api, server }) => {
    await open(page, '/schedules', server)
    const pause = row(page, /nightly/).getByRole('button', { name: 'Pause' })
    await pause.click()
    await form(page).getByLabel(/^Reason/).fill('for another one')
    await form(page).getByRole('button', { name: 'Cancel' }).click()
    await expect(form(page)).toBeHidden()
    await pause.click()
    await expect(form(page).getByLabel(/^Reason/)).toHaveValue('')
    await page.keyboard.press('Escape')
    await expect(form(page)).toBeHidden()
    expect(api.sent('POST', /\/pause$/)).toHaveLength(0)
  })

  test('a reason that is too long is not sent, and a refused pause keeps the form for another try', async ({ page, api, server }) => {
    const heal = api.fail('POST', /\/pause$/, 502, { error: 'Schedules are unavailable' })
    await open(page, '/schedules', server)
    await row(page, /nightly/).getByRole('button', { name: 'Pause' }).click()
    const reason = form(page).getByLabel(/^Reason/)
    // 501 characters, each of them two in JavaScript's count.
    await reason.fill('😀'.repeat(501))
    await expect(form(page).getByText('Keep it to 500 characters; this is 501.')).toBeVisible()
    await expect(reason).toHaveAttribute('aria-invalid', 'true')
    await expect(form(page).getByRole('button', { name: 'Pause' })).toBeDisabled()
    await reason.press('Enter')
    await reason.fill('vendor outage')
    expect(api.sent('POST', /\/pause$/)).toHaveLength(0)

    await form(page).getByRole('button', { name: 'Pause' }).click()
    await expect(toast(page)).toContainText('Schedules are unavailable (502)')
    await expect(reason).toHaveValue('vendor outage')
    heal()
    await form(page).getByRole('button', { name: 'Pause' }).click()
    await expect(toast(page)).toContainText('1 schedule paused.')
    await expect(row(page, /nightly/)).toContainText('vendor outage')
  })

  test('its row offers the other action at once, also when the list is slow to come', async ({ page, server }) => {
    await open(page, '/schedules', server)
    await expect(row(page, /nightly/)).toBeVisible()
    server.hold('GET', /^\/schedules$/)
    await row(page, /nightly/).getByRole('button', { name: 'Pause' }).click()
    await page.keyboard.press('Enter')
    await expect(row(page, /nightly/)).toContainText('Paused')
    await row(page, /nightly/).getByRole('button', { name: 'Resume' }).click()
    await expect(toast(page)).toContainText('nightly resumed.')
    await expect(row(page, /nightly/).getByRole('button', { name: 'Pause' })).toBeVisible()
  })

  test('a schedule that is gone by now is refused, for pausing and for resuming', async ({ page, api, server }) => {
    api.db.schedules = [schedule(), schedule({ schedule_name: 'held', paused: true })]
    api.fail('POST', /\/pause$/, 404, { detail: "Schedule 'nightly' of 'orders_sync' not found" })
    api.fail('POST', /\/resume$/, 404, { detail: "Schedule 'held' of 'orders_sync' not found" })
    await open(page, '/schedules', server)
    await row(page, /nightly/).getByRole('button', { name: 'Pause' }).click()
    await form(page).getByRole('button', { name: 'Pause' }).click()
    await expect(toast(page)).toContainText("Schedule 'nightly' of 'orders_sync' not found (404)")
    await page.keyboard.press('Escape')
    await row(page, /held/).getByRole('button', { name: 'Resume' }).click()
    await expect(toast(page)).toContainText("Schedule 'held' of 'orders_sync' not found (404)")
    await expect(row(page, /held/).getByRole('button', { name: 'Resume' })).toBeVisible()
  })

  test('a pause that gets no answer says that it is not known whether it was done', async ({ page, server }) => {
    await open(page, '/schedules', server)
    await row(page, /nightly/).getByRole('button', { name: 'Pause' }).click()
    await server.down()
    await form(page).getByRole('button', { name: 'Pause' }).click()
    await expect(toast(page)).toContainText('it is not known whether this was done')
    await expect(form(page)).toBeVisible()
  })

  test('all schedules of a pipeline are paused from one row and resumed from the panel', async ({ page, api, server }) => {
    api.db.schedules = ['one', 'two', 'three'].map((schedule_name) => schedule({ schedule_name }))
    await open(page, '/schedules', server)
    await row(page, /two/).getByRole('button', { name: 'Pause' }).click()
    await form(page).getByRole('checkbox', { name: 'Also its 2 other schedules' }).check()
    await form(page).getByLabel(/^Reason/).fill('warehouse move')
    await form(page).getByRole('button', { name: 'Pause' }).click()
    await expect(toast(page)).toContainText('3 schedules paused.')
    expect(api.sent('POST', /\/pause$/).map((c) => [c.path, c.body])).toEqual([['/schedules/orders_sync/pause', { reason: 'warehouse move' }]])

    await row(page, /two/).getByRole('button', { name: 'orders_sync' }).click()
    await panel(page, 'two').getByRole('button', { name: 'Resume all 3' }).click()
    await expect(toast(page)).toContainText('3 schedules of orders_sync resumed.')
    expect(api.sent('POST', /\/resume$/).map((c) => c.path)).toEqual(['/schedules/orders_sync/resume'])
    await expect(panel(page, 'two').getByRole('button', { name: 'Pause', exact: true })).toBeVisible()
  })

  test('one is resumed from its panel, and the others stay paused', async ({ page, api, server }) => {
    api.db.schedules = ['one', 'two'].map((schedule_name) => schedule({ schedule_name, paused: true, paused_reason: 'both' }))
    await open(page, '/schedules?schedule=orders_sync%2Fone', server)
    await panel(page, 'one').getByRole('button', { name: 'Resume', exact: true }).click()
    await expect(toast(page)).toContainText('orders_sync / one resumed.')
    expect(api.sent('POST', /\/resume$/).map((c) => c.path)).toEqual(['/schedules/orders_sync/one/resume'])
    await expect(panel(page, 'one').getByRole('button', { name: /^two/ })).toContainText('Paused')
    // With one other schedule, and that one paused, there is nothing to pause beside it.
    await panel(page, 'one').getByRole('button', { name: 'Pause', exact: true }).click()
    await expect(form(page)).toBeVisible()
    await expect(form(page).getByRole('checkbox')).toHaveCount(0)
  })
})

test.describe('ticked schedules', () => {
  const box = (page: Page, name: string) => list(page).getByRole('checkbox', { name })
  const every = 'Select every schedule shown'
  const bar = (page: Page) => page.getByRole('group', { name: 'Ticked schedules' })
  const sent = (api: FakeApi, what: string) => api.sent('POST', new RegExp(`/${what}$`)).map((c) => c.path).sort()

  test('are paused together with one reason, and only those are resumed', async ({ page, api, server }) => {
    api.db.schedules = [
      ...['one', 'two', 'three'].map((schedule_name) => schedule({ schedule_name })),
      schedule({ pipeline_name: 'enrich_users', schedule_name: 'held', paused: true, paused_reason: 'INC-1' }),
      schedule({ schedule_name: 'gone', enabled: false }),
    ]
    await open(page, '/schedules', server)
    await expect(bar(page)).toBeHidden()
    // One that is not in the code any more can be neither paused nor resumed.
    await expect(list(page).getByRole('checkbox')).toHaveCount(5)
    await box(page, 'Select orders_sync/one').check()
    await box(page, 'Select orders_sync/two').check()
    // A tick does not open the schedule.
    await expect(page).toHaveURL(/#\/schedules$/)
    await expect(bar(page)).toContainText('2 selected')
    await expect(box(page, every)).toHaveAttribute('aria-checked', 'mixed')
    await expect(bar(page).getByRole('button', { name: /^Resume/ })).toHaveCount(0)
    await bar(page).getByRole('button', { name: 'Pause 2' }).click()
    await expect(form(page).getByRole('listitem')).toHaveText(['orders_sync / one', 'orders_sync / two'])
    await form(page).getByLabel(/^Reason/).fill('Kafka outage INC-3001')
    await page.keyboard.press('Enter')
    await expect(toast(page)).toContainText('2 schedules paused. Manual runs still work.')
    await expect(box(page, every)).toBeFocused()
    expect(sent(api, 'pause')).toEqual(['/schedules/orders_sync/one/pause', '/schedules/orders_sync/two/pause'])
    expect(api.sent('POST', /\/pause$/).map((c) => c.body)).toEqual([{ reason: 'Kafka outage INC-3001' }, { reason: 'Kafka outage INC-3001' }])
    await expect(bar(page)).toBeHidden()

    // The reason finds them again.
    await page.getByLabel('Filter schedules').fill('inc-3001')
    await expect(rows(page)).toHaveCount(2)
    await box(page, every).check()
    await bar(page).getByRole('button', { name: 'Resume 2' }).click()
    await expect(toast(page)).toContainText('2 schedules resumed.')
    await expect(bar(page)).toBeHidden()
    // None has that reason any more.
    await expect(page.getByLabel('Filter schedules')).toBeFocused()
    expect(sent(api, 'resume')).toEqual(['/schedules/orders_sync/one/resume', '/schedules/orders_sync/two/resume'])
    await page.getByLabel('Filter schedules').fill('')
    await expect(row(page, /held/)).toContainText('INC-1')
  })

  test('show the change at once, also when the list is slow to come', async ({ page, api, server }) => {
    api.db.schedules = ['one', 'two'].map((schedule_name) => schedule({ schedule_name }))
    await open(page, '/schedules', server)
    await box(page, every).check()
    server.hold('GET', /^\/schedules$/)
    await bar(page).getByRole('button', { name: 'Pause 2' }).click()
    await page.keyboard.press('Enter')
    await expect(toast(page)).toContainText('2 schedules paused.')
    await expect(row(page, /one/)).toContainText('Paused')
    await expect(row(page, /two/)).toContainText('Paused')
    await expect(bar(page)).toBeHidden()
    await expect(box(page, every)).toBeFocused()
  })

  test('that were not acted on stay ticked', async ({ page, api, server }) => {
    api.db.schedules = [schedule({ schedule_name: 'one' }), schedule({ schedule_name: 'two', paused: true })]
    await open(page, '/schedules', server)
    await box(page, every).check()
    await bar(page).getByRole('button', { name: 'Resume 1' }).click()
    await expect(toast(page)).toContainText('1 schedule resumed.')
    await expect(bar(page)).toContainText('1 selected')
    await expect(box(page, every)).toBeFocused()
    await expect(box(page, 'Select orders_sync/one')).toBeChecked()
  })

  test('stay ticked while the list is narrowed, and Clear lets them go', async ({ page, api, server }) => {
    api.db.schedules = [schedule({ schedule_name: 'one' }), schedule({ schedule_name: 'two', paused: true })]
    await open(page, '/schedules', server)
    await box(page, every).check()
    await expect(bar(page)).toContainText('2 selected')
    await page.getByLabel('Filter schedules').fill('two')
    await expect(bar(page)).toContainText('2 selected, 1 not shown')
    await expect(bar(page).getByRole('button', { name: 'Pause 1' })).toBeVisible()
    await expect(bar(page).getByRole('button', { name: 'Resume 1' })).toBeVisible()
    await box(page, every).uncheck()
    await expect(bar(page)).toContainText('1 selected, 1 not shown')
    await bar(page).getByRole('button', { name: 'Clear' }).click()
    await expect(bar(page)).toBeHidden()
  })

  test('one that is refused does not stop the others, and stays ticked', async ({ page, api, server }) => {
    api.db.schedules = ['one', 'two'].map((schedule_name) => schedule({ schedule_name }))
    api.fail('POST', /\/two\/pause$/, 503, { error: 'Schedules are unavailable' })
    api.fail('POST', /\/one\/resume$/, 503, { error: 'Schedules are unavailable' })
    await open(page, '/schedules', server)
    await box(page, every).check()
    await bar(page).getByRole('button', { name: 'Pause 2' }).click()
    await form(page).getByRole('button', { name: 'Pause' }).click()
    await expect(toast(page)).toContainText('1 schedule paused.')
    await expect(toast(page)).toContainText('1 schedule not paused: orders_sync / two (Schedules are unavailable (503))')
    await expect(bar(page)).toContainText('1 selected')
    await expect(box(page, 'Select orders_sync/two')).toBeChecked()
    // When none could be paused, the form stays with the reason that was typed.
    await bar(page).getByRole('button', { name: 'Pause 1' }).click()
    await form(page).getByLabel(/^Reason/).fill('INC-3001')
    await page.keyboard.press('Enter')
    await expect(form(page).getByRole('button', { name: 'Pause' })).toBeEnabled()
    await expect(form(page).getByLabel(/^Reason/)).toHaveValue('INC-3001')
    await page.keyboard.press('Escape')
    await box(page, 'Select orders_sync/two').uncheck()
    await box(page, 'Select orders_sync/one').check()
    await bar(page).getByRole('button', { name: 'Resume 1' }).click()
    await expect(toast(page)).toContainText('1 schedule not resumed: orders_sync / one')
  })
})

test.describe('the panel of a schedule', () => {
  test('says when it runs next, with what, and how its last runs went', async ({ page, api, server }) => {
    await noon(page, api)
    api.db.schedules = [schedule({ upcoming_runs: [2, 14, 38, 62, 86, 110].map(at), next_run_at: at(2) })]
    const run = (id: string, over: object) => execution({ execution_id: id, triggered_by: 'schedule', ...over })
    api.db.executions = [
      run('e-1', { state: 'running', created_at: at(-1), records_out: 1 }),
      run('e-2', { state: 'completed', created_at: at(-10), started_at: at(-9.5), completed_at: at(-9), records_out: 1200 }),
      // From before the counts and the start were kept.
      run('e-3', { state: 'failed', created_at: at(-34), completed_at: at(-33), records_in: null, records_out: null }),
      execution({ execution_id: 'e-by-hand', triggered_by: 'api', created_at: at(-2) }),
    ]
    await open(page, '/schedules', server)
    await rows(page).getByText('daily at 02:00 UTC').click()
    const nightly = panel(page, 'nightly')
    await expect(page).toHaveURL(/#\/schedules\?schedule=orders_sync%2Fnightly$/)
    await expect(nightly).toContainText('orders_sync · daily at 02:00 UTC')
    await expect(nightly).toContainText('Runs in 2 h 00Today 14:00')
    await expect(nightly.locator('dl')).toHaveText('Cron0 2 * * * UTCParametersregion=euNext runs14:00, Tomorrow 02:00, 19 Dec 02:00, 20 Dec 02:00, 21 Dec 02:00')
    await expect(nightly.getByRole('table').getByRole('row')).toHaveText(['Today 11:00Running1 recordNot finished', 'Today 02:30Completed1,200 records30m 00s', 'Yesterday 02:00Failed1h 00m'])
    expect(api.sent('GET', /^\/executions\/page$/).find((c) => c.query.triggered_by)!.query).toEqual({ pipeline: 'orders_sync', triggered_by: 'schedule', sort: 'created_at', order: 'desc', limit: '5' })

    // A run opens on top of the panel, and Back leaves the panel.
    await nightly.getByRole('link', { name: 'Today 02:30' }).click()
    await expect(panel(page, 'orders_sync')).toBeVisible()
    await page.goBack()
    await expect(panel(page, 'orders_sync')).toBeHidden()
    await expect(nightly).toBeVisible()

    await nightly.getByRole('link', { name: 'Open pipeline' }).click()
    await expect(page).toHaveURL(/#\/pipelines\/orders_sync/)
    await page.goBack()
    await expect(nightly).toBeVisible()
    await nightly.getByRole('button', { name: 'Close' }).click()
    await expect(nightly).toBeHidden()
    await expect(page).toHaveURL(/#\/schedules$/)
  })

  test('an older manager names only the next time, and a schedule may have no parameters', async ({ page, api, server }) => {
    await noon(page, api)
    api.db.schedules = [schedule({ upcoming_runs: undefined, runtime_params: null })]
    api.db.executions = []
    await open(page, '/schedules?schedule=orders_sync%2Fnightly', server)
    await expect(panel(page, 'nightly').locator('dl')).toHaveText('Cron0 2 * * * UTCParametersno paramsNext runsTomorrow 02:00')
    await expect(panel(page, 'nightly')).toContainText('No scheduled run is kept.')
  })

  test('leads to the other schedules of the pipeline, each as it stands', async ({ page, api, server }) => {
    await noon(page, api)
    api.db.schedules = [
      schedule(),
      schedule({ schedule_name: 'hourly', cron_expression: '5 * * * *', next_run_at: at(1.2) }),
      schedule({ schedule_name: 'weekly', cron_expression: '0 9 * * 1', paused: true, paused_at: at(-3), paused_reason: 'until January' }),
      schedule({ schedule_name: 'old_name', enabled: false, upcoming_runs: [] }),
      schedule({ pipeline_name: 'enrich_users', schedule_name: 'another_pipeline' }),
    ]
    await open(page, '/schedules?schedule=orders_sync%2Fnightly', server)
    const others = panel(page, 'nightly').getByRole('region', { name: 'Other schedules of this pipeline' }).getByRole('button')
    await expect(others).toHaveText(['hourlyhourly at :05in 1 h 12', 'weeklyMondays at 09:00 UTCPaused', 'old_namedaily at 02:00 UTCNot in the code any more'])
    await expect(panel(page, 'nightly')).toContainText('from all schedules of this pipeline')

    await others.nth(1).click()
    await expect(panel(page, 'weekly')).toContainText('Paused 3 h agountil January')
    await expect(panel(page, 'weekly')).not.toContainText('Next runs')
    await expect(page).toHaveURL(/schedule=orders_sync%2Fweekly$/)
    await panel(page, 'weekly').getByRole('button', { name: /^old_name/ }).click()
    await expect(panel(page, 'old_name')).toContainText('so it does not run. It was removed or renamed, or its file did not load.')
    await expect(panel(page, 'old_name')).not.toContainText('Next runs')
    await expect(panel(page, 'old_name').getByRole('button', { name: /^(Pause|Resume)/ })).toHaveCount(0)
  })

  test('the runs are loading, could not be read, and come once they can be', async ({ page, api, server }) => {
    await open(page, '/schedules', server)
    await expect(rows(page)).toHaveCount(1)
    const nightly = panel(page, 'nightly')
    const release = server.hold('GET', /^\/executions\/page$/)
    await row(page, /nightly/).getByRole('button', { name: 'orders_sync' }).click()
    await expect(nightly.getByLabel('Loading')).toBeVisible()
    release()
    await expect(nightly).toContainText('No scheduled run is kept.')
    await page.keyboard.press('Escape')
    await expect(nightly).toBeHidden()

    const heal = api.fail('GET', /^\/executions\/page$/, 502, {})
    await row(page, /nightly/).getByRole('button', { name: 'orders_sync' }).click()
    await expect(nightly).toContainText('The runs could not be read: ')
    heal()
    await expect(nightly).toContainText('No scheduled run is kept.')
  })

  test('the address of a schedule there is not says so', async ({ page, server }) => {
    await open(page, '/schedules?schedule=orders_sync%2Fhourly', server)
    await expect(panel(page, 'orders_sync/hourly')).toContainText('No schedule named orders_sync/hourly')
    await expect(panel(page, 'orders_sync/hourly').getByRole('link', { name: 'Open pipeline' })).toHaveCount(0)
    await page.keyboard.press('Escape')
    await expect(page).toHaveURL(/#\/schedules$/)
  })
})

test("a schedule is on its pipeline's clock: the zone in the list and the panel, the times in the reader's", async ({ page, api, server }) => {
  await noon(page, api)
  // 06:00 in Israel is 04:00 in UTC in winter.
  api.db.schedules = [schedule({ schedule_name: 'nightly', cron_expression: '0 6 * * *', timezone: 'Asia/Jerusalem', next_run_at: at(16), upcoming_runs: [at(16)] })]
  api.db.executions = []
  api.db.history = history()
  await open(page, '/schedules', server)
  await rows(page).getByText('daily at 06:00 Asia/Jerusalem').click()
  await expect(panel(page, 'nightly').locator('dl')).toContainText('Cron0 6 * * * Asia/Jerusalem')
  await expect(panel(page, 'nightly').locator('dl')).toContainText('Next runsTomorrow 04:00')
  await open(page, `/?from=${NOON}&to=${NOON + 60 * HOUR}`, server)
  const bars = page.getByRole('region', { name: 'Timeline' }).getByRole('button', { name: /: scheduled at/ })
  await expect(bars.first()).toBeVisible()
  expect((await bars.evaluateAll((all) => all.map((b) => b.getAttribute('aria-label')))).map((l) => l!.replace(/^.*?: /, '').slice(0, 27))).toEqual(['scheduled at Tomorrow 04:00', 'scheduled at 19 Dec 04:00'])
})

// The answers are croniter's, the library the manager's scheduler uses (tests/unit/cron.test.ts).
test('the timeline shows when each kind of cron fires in the days ahead', async ({ page, api, server }) => {
  await noon(page, api)
  await page.setViewportSize({ width: 1600, height: 1000 })
  const one = (times: string[]) => times.map((t) => `scheduled at ${t}`)
  const crons: Record<string, [cron: string, bars: string[]]> = {
    daily: ['0 12 * * *', one(['Tomorrow 12:00', '19 Dec 12:00', '20 Dec 12:00', '21 Dec 12:00'])],
    alias: ['@weekly', one(['20 Dec 00:00'])],
    minute_list: ['5,10 9 18 * *', ['2 scheduled runs from Tomorrow 09:05']],
    steps_from: ['50/4 13 19 dec *', ['3 scheduled runs from 19 Dec 13:50']],
    weekdays: ['0 9 * * 1-5', one(['Tomorrow 09:00', '21 Dec 09:00', '22 Dec 09:00'])],
    round_the_week: ['0 9 * * sat-mon', one(['19 Dec 09:00', '20 Dec 09:00', '21 Dec 09:00'])],
    // Past the end of the week croniter counts a step one further: Tuesday, not Monday.
    round_in_steps: ['0 9 * * fri-tue/3', one(['Tomorrow 09:00', '22 Dec 09:00'])],
    whole_field: ['0 9 * * mon-mon', one(['Tomorrow 09:00', '19 Dec 09:00', '20 Dec 09:00', '21 Dec 09:00', '22 Dec 09:00'])],
    sunday_7: ['0 9 * * 7', one(['20 Dec 09:00'])],
    day_or_weekday: ['0 0 21 * fri', one(['Tomorrow 00:00', '21 Dec 00:00'])],
    any_day_sign: ['0 0 ? * fri', one(['Tomorrow 00:00'])],
    days_in_steps: ['0 0 */6 * fri', one(['Tomorrow 00:00', '19 Dec 00:00'])],
    // Croniter's rarer signs and what it reads in no field: only the times the manager named.
    last_day: ['0 0 l * *', one(['Tomorrow 02:00', '19 Dec 02:00', '20 Dec 02:00'])],
    second_friday: ['0 0 * * 5#2', one(['Tomorrow 02:00', '19 Dec 02:00', '20 Dec 02:00'])],
    three_ends: ['1-2-3 0 * * *', one(['Tomorrow 02:00', '19 Dec 02:00', '20 Dec 02:00'])],
    out_of_field: ['0 0 32 * *', one(['Tomorrow 02:00', '19 Dec 02:00', '20 Dec 02:00'])],
    before_field: ['0 0 0 * *', one(['Tomorrow 02:00', '19 Dec 02:00', '20 Dec 02:00'])],
    not_a_step: ['0 0 1/x * *', one(['Tomorrow 02:00', '19 Dec 02:00', '20 Dec 02:00'])],
    every_day_named: ['0 0 1-31 * *', one(['Tomorrow 00:00', '19 Dec 00:00', '20 Dec 00:00', '21 Dec 00:00', '22 Dec 00:00'])],
    no_step: ['*/0 0 * * *', one(['Tomorrow 02:00', '19 Dec 02:00', '20 Dec 02:00'])],
    six_fields: ['0 0 1 * * *', one(['Tomorrow 02:00', '19 Dec 02:00', '20 Dec 02:00'])],
  }
  const names = Object.keys(crons)
  api.db.executions = []
  // With history the timeline reaches five days ahead.
  api.db.history = history()
  // Hours from now, as the manager works them out. The others have a cron only it can read.
  const next: Record<string, number> = {
    daily: 24, alias: 60, minute_list: 21 + 5 / 60, steps_from: 49 + 50 / 60, weekdays: 21, round_the_week: 45, round_in_steps: 21,
    whole_field: 21, sunday_7: 69, day_or_weekday: 12, any_day_sign: 12, days_in_steps: 12, every_day_named: 12,
  }
  api.db.pipelines = names.map((name) => listedPipeline({ name }))
  api.db.schedules = [
    ...names.map((name) => schedule({ pipeline_name: name, schedule_name: 's', cron_expression: crons[name][0], next_run_at: at(next[name] ?? 0.1), upcoming_runs: [14, 38, 62, 200].map(at) })),
    schedule({ pipeline_name: 'only_next', cron_expression: '0 0 l * *', next_run_at: at(30), upcoming_runs: [] }),
    schedule({ pipeline_name: 'never_in_view', cron_expression: '0 9 * jan *', next_run_at: at(500) }),
    schedule({ pipeline_name: 'is_paused', paused: true }),
    schedule({ pipeline_name: 'is_gone', enabled: false }),
    schedule({ pipeline_name: 'has_no_time', next_run_at: null }),
  ]
  await open(page, `/?from=${NOON}&to=${NOON + 120 * HOUR}`, server)
  const bars = (name: string) => page.getByRole('region', { name: 'Timeline' }).getByRole('button', { name: new RegExp(`^${name}: `) })
  await expect(bars('daily').first()).toBeVisible()
  await expect(page.getByRole('region', { name: 'Timeline' })).toContainText('5 days in view')
  for (const name of names) {
    await expect.soft(bars(name), crons[name][0]).toHaveCount(crons[name][1].length)
    expect.soft(await bars(name).evaluateAll((all) => all.map((b) => b.getAttribute('aria-label')!.replace(/^\w+: /, ''))), crons[name][0]).toEqual(crons[name][1])
  }
  await expect(bars('only_next')).toHaveCount(1)
  for (const name of ['never_in_view', 'is_paused', 'is_gone', 'has_no_time']) await expect(bars(name)).toHaveCount(0)
})
