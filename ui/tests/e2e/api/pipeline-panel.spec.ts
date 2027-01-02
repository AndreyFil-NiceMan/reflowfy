import type { Page } from '@playwright/test'
import { ago, errorHistory, execution, history, historyJob, listedPipeline, pipelineHistory, purgedRun, type FakeApi } from '../../fake/api'
import { expect, open, test, titled, toast } from '../fixtures'

const section = (page: Page, name: string) => page.getByRole('region', { name, exact: true })
const tab = (page: Page, name: RegExp) => page.getByRole('tablist', { name: 'Pipeline details' }).getByRole('tab', { name })
/** A figure of the overview: its value and the note under it. */
const fact = (page: Page, name: string | RegExp) => page.locator('.pipeline-facts > div').filter({ has: page.getByRole('term').filter({ hasText: name }) }).getByRole('definition')
const setting = (page: Page, name: string) => section(page, 'Settings').locator('dt', { hasText: new RegExp(`^${name}$`) }).locator('xpath=following-sibling::dd[1]')
const header = (page: Page) => page.getByRole('dialog').first().locator('[data-slot=sheet-description]')
const pauseForm = (page: Page) => page.getByRole('dialog', { name: /^Pause / })
const busy = (n: number) => Array.from({ length: n }, (_, i) => execution({ execution_id: `e-busy-${i}`, state: 'completed', created_at: ago(i / 10), completed_at: ago(i / 10) }))

test.describe('The overview', () => {
  test('says what a job does, from the source over each step to the destination', async ({ page, api, server }) => {
    api.db.pipelines[0].steps = [
      { name: 'add_tax', mode: 'sync' },
      { name: 'stamp', mode: 'per_record' },
      { name: 'look_up', mode: 'async' },
    ]
    await open(page, '/pipelines/orders_sync', server)
    await titled(page, 'orders_sync')
    const flow = section(page, 'What a job does').getByRole('listitem')
    await expect(flow).toHaveCount(5)
    await expect(flow.first()).toContainText('SqlSource')
    await expect(flow.first()).toContainText('query=SELECT * FROM orders')
    await expect(flow.nth(1)).toHaveText('add_taxbatch')
    await expect(flow.nth(2)).toHaveText('stampper record')
    await expect(flow.nth(3)).toHaveText('look_upasync batch')
    await expect(flow.last()).toContainText('KafkaDestination')
    await expect(header(page)).toHaveText('Runningsales·Pulls from its source')
    await expect(page.getByText('Orders from the shop database to Kafka').last()).toBeVisible()
  })

  test('says what is only known when a run plans', async ({ page, api, server }) => {
    api.db.pipelines[1].description = null
    // An API from before `steps` names the transformations alone; one newer than this console may name a mode it does not know.
    api.db.pipelines.push(listedPipeline({ name: 'older', source: { type: '', config: {} }, transformations: ['clean'] }))
    api.db.pipelines.push(listedPipeline({ name: 'newer', source: { type: 'S3Source' } as never, steps: [{ name: 'vectorise', mode: 'gpu' as never }] }))
    await open(page, '/pipelines/enrich_users', server)
    const flow = section(page, 'What a job does').getByRole('listitem')
    await expect(flow).toHaveText(['Sourceset when the run plans', 'Destinationchosen per job'])
    await expect(header(page)).toContainText('pipelines·Records are pushed to it')
    await open(page, '/pipelines/older', server)
    await expect(flow.nth(1)).toHaveText('cleanbatch')
    await open(page, '/pipelines/newer', server)
    await expect(flow.first()).toHaveText('S3Source')
    await expect(flow.nth(1)).toHaveText('vectorisebatch')
  })

  test('sums up its runs: the last, how long one takes, and the next', async ({ page, api, server }) => {
    api.db.schedules[0].next_run_at = ago(-3 * 60 - 0.5)
    api.db.executions = [
      execution({ execution_id: 'e-3', state: 'completed', created_at: ago(5), completed_at: ago(4), triggered_by: 'schedule' }),
      execution({ execution_id: 'e-2', state: 'completed', created_at: ago(20), completed_at: ago(17) }),
      execution({ execution_id: 'e-1', state: 'completed', created_at: ago(60), completed_at: ago(30) }),
    ]
    await open(page, '/pipelines/orders_sync', server)
    await expect(fact(page, 'Last run')).toHaveText(['5 min ago', /schedule/i])
    await expect(fact(page, 'A run takes')).toHaveText([/^3m? ?/, 'typical of the last 3'])
    await expect(fact(page, 'Next run')).toHaveText([/^in 3 h/, 'daily at 02:00 UTC'])
    // Without history nothing is known of how many succeeded.
    await expect(fact(page, /succeeded/i)).toHaveCount(0)

    api.db.executions = api.db.executions.slice(0, 1)
    api.db.schedules[0].paused = true
    await page.reload()
    await expect(fact(page, 'A run takes')).toHaveText([/1/, 'the last run'])
    await expect(fact(page, 'Next run')).toHaveText(['Paused', 'Resume it in Schedules'])
  })

  test('says that one never ran, and that it has no schedule', async ({ page, api, server }) => {
    api.db.executions = []
    await open(page, '/pipelines/enrich_users', server)
    await expect(section(page, 'Recent runs')).toContainText('Never run. Use Run to start one.')
    await expect(fact(page, 'Last run')).toHaveText(['Never run', 'Use Run to start it'])
    await expect(fact(page, 'A run takes')).toHaveText(['—', 'No finished run'])
    await expect(fact(page, 'Next run')).toHaveText(['On demand', 'No schedule'])
  })

  test('says what failed in the last run, and leads to its errors', async ({ page, api, server }) => {
    api.db.executions = api.db.executions.filter((e) => e.execution_id === 'e-done-0002')
    await open(page, '/pipelines/orders_sync', server)
    const alert = page.locator('[data-slot=alert]')
    await expect(alert).toContainText('2 jobs failed in the last run, most with DestinationError')
    await alert.getByRole('link', { name: 'See the errors' }).click()
    await expect(page).toHaveURL(/run=e-done-0002/)
    await expect(page.getByRole('dialog').getByRole('tablist', { name: 'Execution details' }).getByRole('tab', { name: /^Errors/ })).toHaveAttribute('aria-selected', 'true')
  })

  test('says so of a run whose errors have no type yet', async ({ page, api, server }) => {
    api.db.executions = [execution({ execution_id: 'e-one', jobs_failed: 1 })]
    await open(page, '/pipelines/orders_sync', server)
    await expect(page.locator('[data-slot=alert]')).toContainText(/1 job failed in the last run\s*See the errors/)
  })

  test('names the errors of a last run that only the history holds, and none it cannot know', async ({ page, api, server }) => {
    const last = execution({ execution_id: 'e-hist-1', state: 'failed', total_jobs: 4, jobs_completed: 1, jobs_failed: 3, created_at: ago(30), completed_at: ago(29), error_message: '3 of 4 jobs failed; see /executions/e-hist-1/errors' })
    const failed = ['TimeoutError', 'KeyError', 'KeyError'].map((error_type, i) => historyJob({ job_id: `j-${i}`, outcome: 'failed', error_type, error_message: `${error_type}: message ${i}` }))
    api.db.executions = []
    api.db.purged = [last]
    api.db.history = history({ runs: { 'e-hist-1': { ...purgedRun(), jobs: failed } } })
    await open(page, '/pipelines/orders_sync', server)
    const alert = page.locator('[data-slot=alert]')
    await expect(alert).toContainText(/3 jobs failed in the last run, most with KeyError\s*message 1\s*See the errors/)

    // The history lost one of the three.
    failed.pop()
    await page.reload()
    await expect(alert).toContainText(/3 jobs failed in the last run\s*See the errors/)
    await expect.poll(() => api.sent('GET', /^\/analytics\/executions\/e-hist-1\/jobs$/).length).toBeGreaterThan(1)
    await expect(alert).toContainText(/3 jobs failed in the last run\s*See the errors/)
  })
})

test('does not take an old failed run for the last one, once Postgres has purged that', async ({ page, api, server }) => {
  // Without history: only the schedule still knows of the run that went well after it.
  api.db.executions = [execution({ execution_id: 'e-old', state: 'failed', jobs_failed: 1, created_at: ago(60 * 24 * 5), completed_at: ago(60 * 24 * 5 - 1) })]
  Object.assign(api.db.schedules[0], { last_execution_id: 'sched-gone', last_triggered_at: ago(60 * 25) })
  await open(page, '/pipelines/orders_sync', server)
  await expect(section(page, 'Recent runs')).toContainText('Failed')
  await expect(fact(page, 'Last run')).toHaveText(['1 d ago', 'No longer kept'])
  await expect(fact(page, 'A run takes')).toHaveText(['1m 00s', 'the last run kept'])
  await expect(page.locator('[data-slot=alert]')).toHaveCount(0)
})

test('takes a run that only the history still lists for the last one, by when it ended', async ({ page, api, server }) => {
  const day = 60 * 24
  api.db.executions = []
  // The newest one was over before the long one that began earlier: the history names the last to end.
  api.db.purged = [
    execution({ execution_id: 'e-new', state: 'failed', jobs_failed: 2, triggered_by: 'schedule', created_at: ago(10 * day), completed_at: ago(10 * day - 3) }),
    execution({ execution_id: 'e-long', state: 'completed', created_at: ago(10 * day + 60), completed_at: ago(10 * day - 60) }),
  ]
  const known = (of: (typeof api.db.purged)[number]) => history({ pipelines: [pipelineHistory('orders_sync', { last_run_at: of.completed_at, last_state: of.state })] })
  for (const last of api.db.purged) {
    api.db.history = known(last)
    await open(page, '/pipelines/orders_sync', server)
    await page.reload()
    await expect(fact(page, 'Last run')).toHaveText(['10 d ago', /schedule/i])
    await expect(page.locator('[data-slot=alert]')).toContainText('2 jobs failed in the last run')
  }
  // Alone, it is also the one that says how long a run takes.
  api.db.purged = api.db.purged.slice(0, 1)
  api.db.history = known(api.db.purged[0])
  await page.reload()
  await expect(fact(page, 'A run takes')).toHaveText(['3m 00s', 'the last run'])
})

test('an address with a tab there is not opens the overview', async ({ page, server }) => {
  await open(page, '/pipelines/orders_sync?tab=nope', server)
  await expect(tab(page, /^Overview/)).toHaveAttribute('aria-selected', 'true')
  await expect(section(page, 'What a job does')).toBeVisible()
})

test('a long name stays clear of the buttons, in the panel and in the form that runs it', async ({ page, api, server }) => {
  const name = 'warehouse_orders_eu_west_to_salesforce_accounts_nightly_full_refresh_v2_production'
  api.db.pipelines = [listedPipeline({ name })]
  await open(page, `/pipelines/${name}`, server)
  const panel = page.getByRole('dialog')
  const run = panel.getByRole('link', { name: 'Run', exact: true })
  // Measured at one moment: the panel slides in.
  const titleOverRun = await panel.getByRole('heading', { name }).evaluate((title, button) => {
    const words = document.createRange()
    words.selectNodeContents(title)
    return words.getBoundingClientRect().right - button!.getBoundingClientRect().left
  }, await run.elementHandle())
  expect(titleOverRun).toBeLessThanOrEqual(0)
  await run.click()
  const overPanel = await page.getByRole('button', { name: `Start ${name}` }).evaluate((start) => start.getBoundingClientRect().right - start.closest('[role=dialog]')!.getBoundingClientRect().right)
  expect(overPanel).toBeLessThanOrEqual(0)
})

test.describe('Its runs', () => {
  test('are its own, however many newer ones other pipelines have', async ({ page, api, server }) => {
    api.db.executions = [...busy(230), execution({ execution_id: 'e-daily', pipeline_name: 'enrich_users', state: 'failed', created_at: ago(600), completed_at: ago(598) })]
    await open(page, '/pipelines/enrich_users', server)
    await expect(section(page, 'Recent runs').getByRole('row')).toHaveCount(2)
    await expect(section(page, 'Recent runs')).toContainText('Failed')
    await expect(header(page)).toContainText('Failed')
  })

  test('are five in the overview and the newest 50 on their tab', async ({ page, api, server }) => {
    api.db.executions = busy(60)
    await open(page, '/pipelines/orders_sync', server)
    await expect(section(page, 'Recent runs').getByRole('row')).toHaveCount(6)
    await expect(fact(page, 'A run takes').last()).toHaveText('typical of the last 50')
    await page.getByRole('button', { name: 'More runs' }).click()
    await expect(page).toHaveURL(/tab=runs/)
    await expect(section(page, 'Runs')).toContainText('Newest 50')
    await expect(section(page, 'Runs').getByRole('row')).toHaveCount(51)
    await section(page, 'Runs').getByRole('link', { name: 'Open in Executions' }).click()
    await expect(page).toHaveURL(/#\/executions\?pipeline=orders_sync$/)
    await page.goBack()
    await expect(section(page, 'Runs')).toBeVisible()
  })

  test('say how long each took and which schedule started it', async ({ page, api, server }) => {
    api.db.executions = [
      execution({ execution_id: 'sched-nightly-0a1b2c3d', triggered_by: 'schedule', state: 'completed', created_at: ago(20), started_at: ago(20), completed_at: ago(5) }),
      execution({ execution_id: 'e-goes', state: 'running', created_at: ago(30), started_at: ago(30), completed_at: null }),
      execution({ execution_id: 'e-waits', state: 'pending', created_at: ago(40), started_at: null, completed_at: null }),
    ]
    await open(page, '/pipelines/orders_sync?tab=runs', server)
    const rows = section(page, 'Runs').getByRole('row')
    await expect(rows.nth(0)).toContainText('Took')
    await expect(rows.nth(1)).toContainText('Schedule · nightly')
    await expect(rows.nth(1).getByRole('cell').nth(3)).toHaveText('15m 00s')
    await expect(rows.nth(2).getByRole('cell').nth(3)).toHaveText(/^30m \d\dsso far$/)
    await expect(rows.nth(3).getByRole('cell').nth(3)).toHaveText('—')

    await open(page, '/executions?run=sched-nightly-0a1b2c3d', server)
    await expect(page.getByRole('dialog', { name: 'orders_sync' })).toContainText('Schedule · nightly')
    await expect(page.getByRole('row', { name: /0a1b2c3d/, includeHidden: true })).toContainText('Schedulenightly')
  })

  test('open over the panel, and close back to it', async ({ page, server }) => {
    await open(page, '/pipelines/orders_sync?tab=runs', server)
    const rows = section(page, 'Runs').getByRole('row')
    await expect(section(page, 'Runs').getByText('2', { exact: true }).first()).toBeVisible()
    // The row, away from its link.
    await rows.nth(1).getByRole('cell').last().click()
    await expect(page).toHaveURL(/tab=runs.*run=e-run-0001/)
    const run = page.getByRole('dialog').filter({ has: page.getByRole('tablist', { name: 'Execution details' }) }).last()
    await expect(run).toBeVisible()
    await page.goBack()
    await expect(page.getByRole('tablist', { name: 'Execution details' })).toHaveCount(0)
    await expect(section(page, 'Runs')).toBeVisible()
    // And its link, by keyboard.
    await rows.nth(2).getByRole('link').press('Enter')
    await expect(page).toHaveURL(/run=e-done-0002/)
    await expect(page.getByRole('tablist', { name: 'Execution details' })).toBeVisible()
  })

  test('of before the record counts have none', async ({ page, server }) => {
    await open(page, '/pipelines/enrich_users?tab=runs', server)
    await expect(section(page, 'Runs').getByRole('row').nth(1).getByRole('cell').nth(2)).toHaveText('—')
  })

  test('say while they are read, and when they cannot be', async ({ page, server }) => {
    // Only the panel's own read: the store's list of runs is answered.
    let answer = () => {}
    const held = new Promise<void>((r) => (answer = r))
    await page.route(/\/executions\/page\?.*pipeline=/, async (route) => {
      await held
      await route.fulfill({ status: 502, contentType: 'application/json', body: '{"detail":"The manager is unavailable"}' })
    })
    await open(page, '/pipelines/orders_sync', server)
    await expect(fact(page, 'Last run')).toHaveText(['5 min ago', /^Manual/])
    await expect(fact(page, 'A run takes').first()).toHaveText('—')
    await expect(section(page, 'Recent runs').getByRole('table')).toHaveCount(0)
    answer()
    await expect(section(page, 'Recent runs').getByRole('alert')).toHaveText('The runs could not be read: The manager is unavailable')
    await expect(page.getByRole('dialog', { name: 'orders_sync' })).not.toContainText('Never run')
  })

  test('the last one is the one the list and the header name, also while the panel cannot read its own', async ({ page, api, server }) => {
    await page.clock.install()
    api.db.executions = [execution({ execution_id: 'e-bad', state: 'failed', jobs_failed: 1, created_at: ago(56), completed_at: ago(55) })]
    await open(page, '/pipelines/orders_sync', server)
    await expect(page.locator('[data-slot=alert]')).toContainText('1 job failed in the last run')
    await expect(section(page, 'Recent runs').getByRole('row')).toHaveCount(2)
    await page.route(/\/executions\/page\?.*pipeline=/, (route) => route.fulfill({ status: 503, contentType: 'application/json', body: '{"detail":"The manager is unavailable"}' }))
    api.db.executions.unshift(execution({ execution_id: 'e-good', state: 'completed', created_at: ago(2), completed_at: ago(1) }))
    await page.clock.runFor(31_000)
    await expect(header(page)).toContainText('Completed')
    await expect(fact(page, 'Last run').first()).toHaveText(/^[23] min ago$/)
    await expect(page.locator('[data-slot=alert]')).toHaveCount(0)
  })

  test('of one that never ran are not said to be none before the answer, nor when it fails', async ({ page, api, server }) => {
    api.db.executions = []
    let answer = () => {}
    const held = new Promise<void>((r) => (answer = r))
    await page.route(/\/executions\/page\?.*pipeline=/, async (route) => {
      await held
      await route.fulfill({ status: 502, contentType: 'application/json', body: '{"detail":"The manager is unavailable"}' })
    })
    await open(page, '/pipelines/enrich_users', server)
    await expect(fact(page, 'Last run')).toHaveText(['—', 'Reading'])
    answer()
    await expect(fact(page, 'Last run')).toHaveText(['—', 'Could not be read'])
  })

  test('that are purged leave the time of the last, which its schedule keeps', async ({ page, api, server }) => {
    api.db.executions = []
    api.db.schedules[0].last_execution_id = 'sched-gone'
    api.db.schedules[0].last_triggered_at = ago(60 * 22)
    await open(page, '/pipelines/orders_sync', server)
    await expect(section(page, 'Recent runs')).toContainText('No run is kept any more: the last was 22 h ago.')
    await expect(fact(page, 'Last run')).toHaveText(['22 h ago', 'No longer kept'])
  })
})

test.describe('Its tabs', () => {
  test('are in the address, and Back goes through them', async ({ page, server }) => {
    await open(page, '/pipelines/orders_sync', server)
    await tab(page, /^Schedules/).click()
    await expect(page).toHaveURL(/orders_sync\?tab=schedules$/)
    await page.reload()
    await expect(tab(page, /^Schedules/)).toHaveAttribute('aria-selected', 'true')
    await expect(section(page, 'Schedules')).toContainText('nightly')
    await tab(page, /^Schedules/).press('ArrowRight')
    await page.keyboard.press('Enter')
    await expect(section(page, 'Settings')).toBeVisible()
    await tab(page, /^Overview/).click()
    await expect(page).toHaveURL(/orders_sync$/)
  })
})

test.describe('A pipeline that is not there', () => {
  test('is said not to be registered', async ({ page, server }) => {
    await open(page, '/pipelines/nope', server)
    const panel = page.getByRole('dialog', { name: 'nope' })
    await expect(panel).toContainText('No pipeline named nope')
    await expect(panel).toContainText('No file of the project registers it.')
    await expect(panel.getByRole('link', { name: /^Run/ })).toHaveCount(0)
    await panel.getByRole('button', { name: 'Close' }).click()
    await expect(page).toHaveURL(/#\/pipelines$/)
  })

  test('may be in a file that did not load', async ({ page, api, server }) => {
    api.db.problems = ['pipelines/nope.py: SyntaxError: invalid syntax']
    await open(page, '/pipelines/nope', server)
    const panel = page.getByRole('dialog', { name: 'nope' })
    await expect(panel).toContainText('It may be in one of the files that did not load.')
    await expect(panel.getByRole('alert')).toContainText('pipelines/nope.py: SyntaxError: invalid syntax')
  })
})

test.describe('Its schedules', () => {
  const second = (api: FakeApi, over = {}) => ({ ...api.db.schedules[0], schedule_name: 'hourly', cron_expression: '0 * * * *', ...over })

  test('are paused with a reason, and resumed', async ({ page, api, server }) => {
    await open(page, '/pipelines/orders_sync?tab=schedules', server)
    const card = section(page, 'Schedules')
    await expect(card).toContainText('nightly')
    await expect(card).toContainText('0 2 * * *')
    await expect(card).toContainText(/next .*, in/)
    await card.getByRole('button', { name: 'Pause' }).click()
    await expect(pauseForm(page)).toHaveAccessibleName('Pause orders_sync / nightly')
    await expect(pauseForm(page).getByRole('checkbox')).toHaveCount(0)
    await pauseForm(page).getByRole('button', { name: 'Cancel' }).click()
    await expect(pauseForm(page)).toBeHidden()
    expect(api.sent('POST', /\/pause$/)).toHaveLength(0)

    await card.getByRole('button', { name: 'Pause' }).click()
    await pauseForm(page).getByLabel(/Reason/).fill('maintenance')
    await pauseForm(page).getByRole('button', { name: 'Pause' }).click()
    await expect(toast(page)).toContainText('1 schedule paused. Manual runs still work.')
    expect(api.sent('POST', /\/schedules\/orders_sync\/nightly\/pause$/).map((c) => c.body)).toEqual([{ reason: 'maintenance' }])
    await expect(card).toContainText('maintenance · ')
    await expect(tab(page, /^Schedules/).getByLabel('1 paused')).toBeVisible()

    const undo = api.fail('POST', /\/resume$/, 404, { detail: 'No such schedule' })
    await card.getByRole('button', { name: 'Resume' }).click()
    await expect(toast(page)).toContainText('No such schedule')
    undo()
    await card.getByRole('button', { name: 'Resume' }).click()
    await expect(toast(page)).toContainText('orders_sync / nightly resumed. It runs at its next cron time, not at once.')
    await expect(card.getByRole('button', { name: 'Pause' })).toBeVisible()
  })

  test('can be paused together', async ({ page, api, server }) => {
    api.db.schedules.push(second(api))
    await open(page, '/pipelines/orders_sync?tab=schedules', server)
    const card = section(page, 'Schedules')
    await expect(tab(page, /^Schedules/)).toContainText('2')
    await card.getByRole('listitem').filter({ hasText: 'hourly' }).getByRole('button', { name: 'Pause' }).click()
    await pauseForm(page).getByRole('checkbox', { name: 'Also its other schedule' }).click()
    await pauseForm(page).getByRole('button', { name: 'Pause' }).click()
    await expect(toast(page)).toContainText('2 schedules paused.')
    await expect(card.getByText('No reason given')).toHaveCount(2)
    expect(api.sent('POST', /\/schedules\/orders_sync\/pause$/)).toHaveLength(1)
  })

  test('take a reason of 500 characters at most, and say how many others there are', async ({ page, api, server }) => {
    api.db.schedules.push(second(api), second(api, { schedule_name: 'weekly' }))
    const answer = server.hold('POST', /\/pause$/)
    await open(page, '/pipelines/orders_sync?tab=schedules', server)
    await section(page, 'Schedules').getByRole('button', { name: 'Pause' }).first().click()
    await expect(pauseForm(page).getByRole('checkbox', { name: 'Also its 2 other schedules' })).not.toBeChecked()
    const reason = pauseForm(page).getByLabel(/Reason/)
    await reason.fill('x'.repeat(501))
    await expect(pauseForm(page)).toContainText('Keep it to 500 characters; this is 501.')
    await expect(pauseForm(page).getByRole('button', { name: 'Pause' })).toBeDisabled()
    await reason.press('Enter')
    await reason.fill('x'.repeat(500))
    await reason.press('Enter')
    await expect(pauseForm(page).getByRole('button', { name: 'Pausing…' })).toBeDisabled()
    answer()
    await expect(toast(page)).toContainText('1 schedule paused.')
    expect(api.sent('POST', /\/pause$/)).toHaveLength(1)
  })

  test('stay as they are when the API refuses', async ({ page, api, server }) => {
    api.fail('POST', /\/pause$/, 502, { detail: 'The manager is unavailable' })
    await open(page, '/pipelines/orders_sync?tab=schedules', server)
    await section(page, 'Schedules').getByRole('button', { name: 'Pause' }).click()
    await pauseForm(page).getByLabel(/Reason/).fill('maintenance')
    await pauseForm(page).getByRole('button', { name: 'Pause' }).click()
    await expect(toast(page)).toContainText('The manager is unavailable')
    await expect(pauseForm(page).getByLabel(/Reason/)).toHaveValue('maintenance')
  })

  test('show their last run, and leave out one the code no longer declares', async ({ page, api, server }) => {
    api.db.schedules = [
      second(api, { schedule_name: 'old_name', enabled: false }),
      { ...api.db.schedules[0], last_execution_id: 'e-done-0002', last_execution_state: 'failed' },
      // Its run is gone from Postgres, and with it how it ended.
      second(api, { last_execution_id: 'e-gone', last_execution_state: null }),
    ]
    await open(page, '/pipelines/orders_sync?tab=schedules', server)
    const items = section(page, 'Schedules').getByRole('listitem')
    await expect(items).toHaveCount(2)
    await expect(section(page, 'Schedules')).not.toContainText('old_name')
    await expect(items.filter({ hasText: 'hourly' }).getByRole('link')).toHaveCount(0)
    await items.filter({ hasText: 'nightly' }).getByRole('link', { name: /Failed/ }).click()
    await expect(page).toHaveURL(/tab=schedules.*run=e-done-0002/)
  })

  test('are none for one that runs on demand', async ({ page, server }) => {
    await open(page, '/pipelines/enrich_users?tab=schedules', server)
    await expect(section(page, 'Schedules')).toContainText('Runs only on demand. Declare a schedule')
  })
})

test.describe('Its configuration', () => {
  test('lists its parameters and settings', async ({ page, context, api, server }) => {
    await context.grantPermissions(['clipboard-read', 'clipboard-write'])
    api.db.pipelines[0].parameters.push(
      { name: 'window', type: 'object', required: false, default: { days: 7 } },
      { name: 'dry', type: 'boolean', required: false, default: false, description: 'Send nothing' },
    )
    api.db.pipelines[0].record_rate_limit = 6000
    await open(page, '/pipelines/orders_sync?tab=configuration', server)
    const cells = (name: string) => section(page, 'Parameters').getByRole('row').filter({ has: page.getByRole('cell', { name: new RegExp(`^${name}\\b`) }) }).getByRole('cell')
    await expect(section(page, 'Parameters')).toContainText('6 declared')
    await expect(cells('region')).toHaveText(['region required', 'eu | us', '—', 'Region code'])
    await expect(cells('limit')).toHaveText([/^limit/, 'int', '100', 'Rows per job'])
    await expect(cells('window')).toHaveText([/^window/, 'dict', '{"days":7}', ''])
    await expect(cells('dry')).toHaveText([/^dry/, 'bool', 'false', 'Send nothing'])

    await expect(setting(page, 'Job rate limit')).toHaveText('120 jobs / min')
    await expect(setting(page, 'Record rate limit')).toHaveText('6,000 records / min')
    await expect(setting(page, 'Kind')).toHaveText('Pulls from its source')
    await expect(setting(page, 'Content dedup')).toHaveText('On, by order_id')
    await expect(setting(page, 'job_retry')).toHaveText('2 retries, 30s × 2 up to 600s')
    await expect(setting(page, 'End hook')).toHaveText('on_execution_complete, on_execution_failed')
    await expect(setting(page, 'Run path')).toContainText('/pipelines/sales/orders_sync/run')
    await setting(page, 'Try it locally').getByRole('button').click()
    expect(await page.evaluate(() => navigator.clipboard.readText())).toBe('reflowfy test orders_sync')
  })

  test('of a push pipeline names the records it takes', async ({ page, server }) => {
    await open(page, '/pipelines/enrich_users?tab=configuration', server)
    await expect(section(page, 'Parameters')).toContainText('plus records, the pushed list')
    await expect(section(page, 'Parameters').getByRole('row')).toHaveCount(3)
    await expect(section(page, 'Parameters')).toContainText('The pushed records, split into jobs of 50.')
    await expect(setting(page, 'Kind')).toHaveText('PushPipeline, 50 records per job')
    await expect(setting(page, 'Content dedup')).toHaveText('Off (duplicates allowed)')
    await expect(setting(page, 'job_retry')).toHaveText('Off: failed jobs stay failed')
    await expect(setting(page, 'End hook')).toHaveText('None')
    await expect(setting(page, 'Job rate limit')).toHaveText('None')
  })

  test('says what the code decides for each run, and why one has no run path', async ({ page, api, server }) => {
    api.db.pipelines.push(listedPipeline({ name: 'computed', computes_rate_limit: true, computes_record_rate_limit: true, enable_duplicate_records: false, run_path: null }))
    await open(page, '/pipelines/computed?tab=configuration', server)
    await expect(section(page, 'Parameters')).toContainText('This pipeline takes no parameters.')
    await expect(setting(page, 'Job rate limit')).toHaveText('Decided for each run (define_rate_limit)')
    await expect(setting(page, 'Record rate limit')).toHaveText('Decided for each run (define_record_rate_limit)')
    await expect(setting(page, 'Content dedup')).toHaveText('On, by record content')
    await expect(setting(page, 'Run path')).toContainText('The API cannot run computed')
    await expect(page.getByRole('dialog', { name: 'computed' }).getByRole('link', { name: /^Run/ })).toHaveCount(0)
  })
})

test('Run opens the form over the panel, and closing it returns to the tab it was on', async ({ page, server }) => {
  await open(page, '/pipelines/orders_sync?tab=configuration', server)
  await page.getByRole('dialog', { name: 'orders_sync' }).getByRole('link', { name: /^Run/ }).click()
  await expect(page.getByRole('dialog', { name: 'Run orders_sync' })).toBeVisible()
  await page.getByRole('dialog', { name: 'Run orders_sync' }).getByRole('button', { name: 'Close' }).click()
  await expect(page).toHaveURL(/orders_sync\?tab=configuration$/)
  await expect(section(page, 'Settings')).toBeVisible()
})

test.describe('Its performance', () => {
  const day = Math.floor(Date.now() / 86_400_000) * 86_400_000
  const hour = Math.floor(Date.now() / 3_600_000) * 3_600_000
  const at = (ms: number) => new Date(ms).toISOString()
  const range = (page: Page, name: string) => page.getByRole('group', { name: 'Time range' }).getByRole('button', { name })

  test('needs the history', async ({ page, server }) => {
    await open(page, '/pipelines/orders_sync?tab=performance', server)
    await expect(section(page, 'History')).toContainText('Needs analytics (ClickHouse history) on this deployment.')
    await section(page, 'History').getByRole('link', { name: 'How to turn it on' }).click()
    await expect(page).toHaveURL(/#\/settings#data$/)
  })

  test('shows its slowest steps, its jobs over time and its top errors', async ({ page, api, server }) => {
    api.db.history = history({ points: { jobs: [{ at: at(day), value: 40 }, { at: at(day - 2 * 86_400_000), value: 10 }], failures: [{ at: at(day), value: 4 }] } })
    await open(page, '/pipelines/orders_sync?tab=performance', server)
    await expect(section(page, 'Slowest steps').getByRole('row')).toHaveText([/^Step/, 'stampper record · 12 attempts900 ms40 ms1s4', 'add_taxbatch · 12 attempts12 ms3 ms20 ms—'])
    const trend = section(page, 'Jobs ended per day')
    await expect(trend).toContainText('50 jobs · 4 failed')
    await expect(trend.getByTitle(/: 40 jobs, 4 failed$/)).toHaveCount(1)
    await expect(section(page, 'Top errors').getByRole('listitem')).toHaveText(['DestinationError4 jobsDestinationError: HTTP 503 Service Unavailable'])
    expect(api.sent('GET', /\/timeseries$/).at(-1)!.query).toMatchObject({ interval: '1d' })

    api.db.history.points = { jobs: [{ at: at(hour), value: 3 }] }
    await range(page, '24 h').click()
    await expect(section(page, 'Jobs ended per hour')).toContainText('3 jobs · 0 failed')
    expect(api.sent('GET', /\/timeseries$/).at(-1)!.query).toMatchObject({ interval: '1h' })
    await range(page, '30 days').click()
    await expect(section(page, 'Jobs ended per day')).toBeVisible()
    await section(page, 'Top errors').getByRole('link', { name: 'All errors' }).click()
    await expect(page).toHaveURL(/#\/errors\?pipeline=orders_sync&range=30d$/)
  })

  test('shows at most four errors, and says when there is nothing to show', async ({ page, api, server }) => {
    // The route puts first what was retried most; the error that failed most jobs must not be cut off.
    const retried = ['A', 'B', 'C', 'D'].map((t) => errorHistory({ error_type: `${t}Error`, failures: 11, failed_jobs: 1 }))
    api.db.history = history({ errors: { orders_sync: [...retried, errorHistory({ error_type: 'KeyError', failures: 9, failed_jobs: 9 })] } })
    await open(page, '/pipelines/orders_sync?tab=performance', server)
    await expect(section(page, 'Top errors').getByRole('listitem')).toHaveCount(4)
    await expect(section(page, 'Top errors').getByRole('listitem').first()).toContainText('KeyError9 jobs')
    await expect(section(page, 'Top errors')).toContainText('1 more type, 1 job')
    // That count is not on the Errors page, which lists types whose jobs all went well later too.
    await expect(section(page, 'Top errors').getByRole('link')).toHaveText(['All errors'])
    await open(page, '/pipelines/enrich_users?tab=performance', server)
    await expect(section(page, 'Slowest steps')).toContainText('No job ran a step in this range.')
    await expect(section(page, 'Jobs ended per day')).toContainText('0 jobs · 0 failed')
    await expect(section(page, 'Top errors')).toContainText('No failed job in this range.')
  })

  test('is read again while it is open, and keeps what it has when that fails', async ({ page, api, server }) => {
    await page.clock.install()
    const failed = (n: number) => {
      api.db.history = history({ points: { jobs: [{ at: at(day), value: 300 }], failures: [{ at: at(day), value: n }] }, errors: { orders_sync: [errorHistory({ failures: n, failed_jobs: n })] } })
    }
    failed(212)
    await open(page, '/pipelines/orders_sync?tab=performance', server)
    await expect(section(page, 'Jobs ended per day')).toContainText('300 jobs · 212 failed')
    await expect(section(page, 'Top errors').getByRole('listitem')).toContainText('212 jobs')
    failed(252)
    await page.clock.runFor(61_000)
    await expect(section(page, 'Jobs ended per day')).toContainText('300 jobs · 252 failed')
    await expect(section(page, 'Top errors').getByRole('listitem')).toContainText('252 jobs')
    // A day is read as often as the lists are.
    await range(page, '24 h').click()
    await expect(section(page, 'Jobs ended per hour')).toBeVisible()
    failed(260)
    await page.clock.runFor(16_000)
    await expect(section(page, 'Top errors').getByRole('listitem')).toContainText('260 jobs')

    api.fail('GET', /\/steps$/, 503, { detail: 'ClickHouse did not answer' })
    await page.clock.runFor(16_000)
    await expect(page.getByRole('dialog').getByRole('alert')).toHaveText('The history could not be read again: ClickHouse did not answer')
    await expect(section(page, 'Top errors').getByRole('listitem')).toContainText('260 jobs')
  })

  test('says when the history does not answer', async ({ page, api, server }) => {
    api.db.history = history()
    api.fail('GET', /\/steps$/, 503, { detail: 'ClickHouse did not answer' })
    const answer = server.hold('GET', /\/steps$/)
    await open(page, '/pipelines/orders_sync?tab=performance', server)
    await expect(section(page, 'History').locator('[data-slot=skeleton], .skeleton').first()).toBeVisible()
    answer()
    await expect(section(page, 'History')).toContainText('The history could not be read')
    await expect(section(page, 'History')).toContainText('ClickHouse did not answer')
  })

  test('reads a day where the deployment keeps no more', async ({ page, api, server }) => {
    api.db.history = history()
    api.db.history.status.max_range_days = 1
    await open(page, '/pipelines/orders_sync?tab=performance', server)
    await expect(section(page, 'Jobs ended per hour')).toBeVisible()
    await expect(range(page, '7 days')).toBeDisabled()
    await expect(range(page, '7 days')).toHaveAttribute('title', 'This deployment keeps 1 day of history')
    await tab(page, /^Overview/).click()
    await expect(fact(page, 'Runs succeeded, 24 h')).toHaveText(['66.6%', '3 runs'])
  })

  test('has no success rate in the overview when that cannot be read', async ({ page, api, server }) => {
    api.db.history = history()
    api.fail('GET', /^\/analytics\/pipelines$/, 503, { detail: 'ClickHouse did not answer' })
    const answer = server.hold('GET', /^\/analytics\/pipelines$/)
    await open(page, '/pipelines/orders_sync', server)
    await expect(fact(page, 'Runs succeeded, 7 days')).toHaveText(['—', 'Reading'])
    answer()
    await expect(fact(page, 'Runs succeeded, 7 days')).toHaveText(['—', 'Could not be read'])
  })

  test('has none either while no run of it finished', async ({ page, api, server }) => {
    api.db.history = history({ pipelines: [pipelineHistory('orders_sync', { runs: 0, runs_by_state: {}, success_rate: null })] })
    await open(page, '/pipelines/orders_sync', server)
    await expect(fact(page, 'Runs succeeded, 7 days')).toHaveText(['—', '0 runs'])
    // One the history has never heard of.
    await open(page, '/pipelines/enrich_users', server)
    await expect(fact(page, 'Runs succeeded, 7 days')).toHaveText(['—', 'No finished run'])
  })
})
