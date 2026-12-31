// The form that queues a run for later: from nothing and from an execution. The clocks stand at a
// Thursday noon, UTC.
import type { Page } from '@playwright/test'
import { execution, listedPipeline, stats } from '../../fake/api'
import { expect, open, openPipelines, pick, stopClocks, test, titled, toast } from '../fixtures'

test.use({ timezoneId: 'UTC' })

const NOON = Date.parse('2026-12-17T12:00:00Z')
const at = (minutes: number) => new Date(NOON + minutes * 60_000).toISOString().replace('Z', '')
const HOUR_ON = '2026-12-17T13:00'

test.beforeEach(async ({ page, api }) => {
  await stopClocks(page, api, NOON)
  api.db.dlq = []
  api.db.executions = [execution({ state: 'completed', created_at: at(-60), completed_at: at(-50), updated_at: at(-50) })]
})

const form = (page: Page) => page.getByRole('dialog', { name: 'Queue a run for later' })
const field = (page: Page, name: string | RegExp) => page.getByRole('dialog').getByLabel(name)
const submit = (page: Page) => page.getByRole('dialog').getByRole('button', { name: 'Queue run' })
const problem = (page: Page) => page.getByRole('dialog').getByRole('alert').last()

async function openForm(page: Page) {
  await page.getByRole('button', { name: 'Queue a run' }).first().click()
  await expect(form(page)).toBeVisible()
}

test('a run is queued with its parameters, limits, time and reason, and leads to the DLQ', async ({ page, api, server }) => {
  await open(page, '/dlq', server)
  await openForm(page)
  await pick(page, field(page, 'Pipeline'), /\/orders_sync$/)
  await expect(field(page, /Job rate limit/)).toHaveAttribute('placeholder', 'Pipeline default: 120')
  await expect(field(page, 'Start at')).toHaveValue(HOUR_ON)
  await pick(page, field(page, /^region/), 'eu')
  await field(page, /^tags/).fill('a, "7", 7')
  await field(page, /^filters/).fill('{"id": 9007199254740993}')
  await field(page, 'Start at').fill('2026-12-18T14:30')
  await field(page, /Job rate limit/).fill('0')
  await field(page, /Record rate limit/).fill('900.5')
  await field(page, /^Reason/).fill('  after the fix ')
  await field(page, /Record rate limit/).press('Enter')
  await expect(toast(page)).toContainText('orders_sync queued for 18/12/2026, 14:30:00.')
  await expect(form(page)).toBeHidden()
  const [call] = api.sent('POST', /^\/dlq\/schedule$/)
  expect(call.body).toMatchObject({ pipeline_name: 'orders_sync', delay_minutes: 26 * 60 + 30, rate_limit: 0, record_rate_limit: 900.5, reason: 'after the fix' })
  expect(call.text).toContain('"filters":{"id":9007199254740993}')
  await expect(page.getByRole('tab', { name: /Queued/ })).toHaveText('Queued 1')

  await page.getByRole('link', { name: 'Schedules' }).first().click()
  await titled(page, 'Schedules')
  await toast(page).getByRole('link', { name: 'Open DLQ' }).click()
  await titled(page, 'DLQ')
})

test('what is left empty is not sent: the pipeline’s own limits and defaults hold', async ({ page, api, server }) => {
  await open(page, '/dlq', server)
  await openForm(page)
  await pick(page, field(page, 'Pipeline'), /enrich_users$/)
  await field(page, /^records/).fill('[1, 2]')
  await submit(page).click()
  await expect(toast(page)).toContainText('enrich_users queued for')
  expect(api.sent('POST', /^\/dlq\/schedule$/).map((c) => c.body)).toEqual([{ pipeline_name: 'enrich_users', job_payload: { records: [1, 2], ratio: 0.5 }, delay_minutes: 60 }])
})

test.describe('in another time zone', () => {
  test.use({ timezoneId: 'America/New_York' })
  test('the time is the reader’s own, and the wait counts from the server’s clock', async ({ page, api, server }) => {
    // The deployment is 10 minutes ahead of this computer.
    Object.defineProperty(api, 'ahead', { get: () => NOON + 600_000 - Date.now(), configurable: true })
    await open(page, '/dlq', server)
    await openForm(page)
    await expect(field(page, 'Start at')).toHaveValue('2026-12-17T08:00')
    await pick(page, field(page, 'Pipeline'), /enrich_users$/)
    await field(page, /^records/).fill('["a"]')
    await submit(page).click()
    await expect(toast(page)).toContainText('enrich_users queued for 17/12/2026, 08:00:00.')
    expect(api.sent('POST', /^\/dlq\/schedule$/)[0].body).toMatchObject({ delay_minutes: 50 })
  })
})

test('each thing that is wrong is said where it is, and nothing is sent', async ({ page, api, server }) => {
  await open(page, '/dlq', server)
  await openForm(page)
  await submit(page).click()
  await expect(problem(page)).toHaveText('Choose a pipeline.')
  await expect(field(page, 'Pipeline')).toBeFocused()
  await expect(field(page, 'Pipeline')).toHaveAttribute('aria-invalid', 'true')

  await pick(page, field(page, 'Pipeline'), /\/orders_sync$/)
  await expect(page.getByRole('dialog').getByRole('alert')).toHaveCount(0)
  await submit(page).click()
  await expect(problem(page)).toHaveText('Fix first: region.')
  await expect(field(page, /^region/)).toBeFocused()

  await pick(page, field(page, /^region/), 'eu')
  await field(page, /^limit/).fill('many')
  await field(page, 'Start at').fill('2026-12-17T12:00')
  await field(page, /Job rate limit/).fill('-1')
  await field(page, /Record rate limit/).fill('0x10')
  await field(page, /^Reason/).fill('x'.repeat(501))
  await submit(page).click()
  await expect(problem(page)).toHaveText('Fix first: limit, start time, job rate limit, record rate limit, reason.')
  await expect(form(page)).toContainText('This time has passed. Choose a later one.')
  await expect(form(page)).toContainText('Enter a number of jobs per minute, 0 for no limit, or leave it empty.')
  await expect(form(page)).toContainText('Keep it to 500 characters; this is 501.')
  await field(page, 'Start at').fill('')
  await expect(form(page)).toContainText('Choose when it should run.')
  expect(api.sent('POST', /./)).toHaveLength(0)
})

test('what the manager warned of is told with the run', async ({ page, api, server }) => {
  api.db.pipelines[0].parameters = []
  api.db.warnings = ["parameters ignored, not declared by orders_sync: 'colour' (did you mean 'color'?)"]
  await open(page, '/dlq', server)
  await openForm(page)
  await pick(page, field(page, 'Pipeline'), /\/orders_sync$/)
  await expect(form(page)).toContainText('orders_sync declares no parameters, so nothing checks these.')
  await field(page, /^Parameters/).fill('[1]')
  await submit(page).click()
  await expect(form(page)).toContainText('Enter a JSON object')
  await field(page, /^Parameters/).fill('{"colour": 9007199254740993}')
  await submit(page).click()
  await expect(toast(page)).toContainText("did you mean 'color'")
  expect(api.sent('POST', /^\/dlq\/schedule$/)[0].text).toContain('"job_payload":{"colour":9007199254740993}')
})

test('refused, the form stays as it was and can be sent again', async ({ page, api, server }) => {
  const heal = api.fail('POST', /^\/dlq\/schedule$/, 404, { detail: "Pipeline 'orders_sync' not found" })
  await open(page, '/dlq', server)
  await openForm(page)
  await pick(page, field(page, 'Pipeline'), /\/orders_sync$/)
  await pick(page, field(page, /^region/), 'eu')
  const release = server.hold('POST', /^\/dlq\/schedule$/)
  await submit(page).click()
  await expect(page.getByRole('dialog').getByRole('button', { name: 'Sending…' })).toBeDisabled()
  release()
  await expect(problem(page)).toHaveText("Pipeline 'orders_sync' not found (404)")
  heal()
  await submit(page).click()
  await expect(toast(page)).toContainText('orders_sync queued for')
  expect(api.sent('POST', /^\/dlq\/schedule$/).map((c) => (c.body as { job_payload: unknown }).job_payload)).toEqual(Array(2).fill({ region: 'eu', limit: 100 }))
})

test.describe('closed while it is being sent', () => {
  for (const refused of [true, false])
    test(refused ? 'a refusal is told all the same, and the form that is open by then stays' : 'a run that was queued does not close the form that is open by then', async ({ page, api, server }) => {
      if (refused) api.fail('POST', /^\/dlq\/schedule$/, 404, { detail: 'not today' })
      await open(page, '/dlq', server)
      await openForm(page)
      await pick(page, field(page, 'Pipeline'), /\/orders_sync$/)
      await pick(page, field(page, /^region/), 'eu')
      const release = server.hold('POST', /^\/dlq\/schedule$/)
      await submit(page).click()
      await form(page).getByRole('button', { name: 'Close' }).click()
      await expect(form(page)).toBeHidden()
      await openForm(page)
      release()
      await expect(toast(page)).toContainText(refused ? 'orders_sync was not queued: not today (404)' : 'orders_sync queued for')
      await expect(form(page)).toBeVisible()
      await expect(form(page).getByRole('alert')).toHaveCount(0)
    })
})

test('leaving asks before what was typed is lost', async ({ page, server }) => {
  await open(page, '/dlq', server)
  await openForm(page)
  await form(page).getByRole('button', { name: 'Cancel' }).click()
  await expect(form(page)).toBeHidden()

  await openForm(page)
  await field(page, /^Reason/).fill('later')
  await page.keyboard.press('Escape')
  const discard = page.getByRole('dialog', { name: 'Discard what you typed?' })
  await expect(discard).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(discard).toBeHidden()
  await expect(field(page, /^Reason/)).toHaveValue('later')
  await form(page).getByRole('button', { name: 'Cancel' }).click()
  await discard.getByRole('button', { name: 'Discard' }).click()
  await expect(form(page)).toBeHidden()
  await openForm(page)
  await expect(field(page, /^Reason/)).toHaveValue('')
})

test.describe('copied from an execution', () => {
  test('its parameters come later and wipe nothing that was typed, and its credentials do not come', async ({ page, api, server }) => {
    const old = execution({ execution_id: 'e-copy-0009', state: 'completed', rate_limit: 45, record_rate_limit: null, reason: 'that one', created_at: at(-200), completed_at: at(-190) })
    api.db.executions.push(old)
    api.db.pipelines[0].record_rate_limit = 500
    api.db.stats.set(old.execution_id, stats(old, { runtime_params: { region: '***', limit: 7, tags: ['postgres://u:***@db/x'], filters: { vip: true } } }))
    await open(page, '/dlq', server)
    await openForm(page)
    const release = server.hold('GET', /e-copy-0009\/stats$/)
    // No pipeline is chosen yet: every run is offered, with its pipeline.
    await pick(page, field(page, /^Copy from an execution/), 'orders_sync · e-copy-0 · Today 08:40 · completed')
    await expect(field(page, 'Pipeline')).toContainText('sales/orders_sync')
    await expect(form(page).getByRole('status')).toHaveText('Reading that run’s parameters…')
    await expect(submit(page)).toBeDisabled()
    await expect(field(page, /Job rate limit/)).toHaveValue('45')
    // It went without a record limit, which its pipeline has by now: empty would bring that one in.
    await expect(field(page, /Record rate limit/)).toHaveValue('0')
    await field(page, /^limit/).fill('42')
    // Enter in a field does not send a form that is still being filled in.
    await field(page, /^limit/).press('Enter')
    release()
    await expect(field(page, /^filters/)).toHaveValue('{"vip":true}')
    await expect(field(page, /^limit/)).toHaveValue('42')
    await expect(form(page).getByText('It holds a credential, which is masked here')).toHaveCount(2)
    // Its reason was for that run.
    await expect(field(page, /^Reason/)).toHaveValue('')
    await pick(page, field(page, /^region/), 'us')
    await submit(page).click()
    await expect(toast(page)).toContainText('orders_sync queued for')
    const sent = api.sent('POST', /^\/dlq\/schedule$/)
    expect(sent).toHaveLength(1)
    expect(sent[0].body).toEqual({ pipeline_name: 'orders_sync', job_payload: { region: 'us', limit: 42, filters: { vip: true } }, delay_minutes: 60, rate_limit: 45, record_rate_limit: 0 })
  })

  test('another pipeline starts over, and offers its own runs only', async ({ page, api, server }) => {
    const push = execution({ execution_id: 'e-push-0003', pipeline_name: 'enrich_users', state: 'completed', created_at: at(-90), completed_at: at(-80), rate_limit: 5 })
    api.db.executions.push(push, execution({ execution_id: 'e-gone-0004', pipeline_name: 'not_registered', state: 'completed', created_at: at(-99) }))
    api.db.stats.set(push.execution_id, stats(push, { runtime_params: { records: { count: 6400 }, ratio: 1 } }))
    await open(page, '/dlq', server)
    await openForm(page)
    await field(page, /^Copy from an execution/).click()
    await expect(page.getByRole('option')).toHaveText(['Start from the defaults', /^orders_sync · e-run-00/, /^enrich_users · e-push-0/])
    await expect(page.getByRole('combobox', { name: /^Search/ })).toBeFocused()
    await page.keyboard.press('Escape')
    await pick(page, field(page, 'Pipeline'), /enrich_users$/)
    await field(page, /^Reason/).fill('same again')
    await pick(page, field(page, /^Copy from an execution/), 'e-push-0 · Today 10:30 · completed')
    await expect(form(page)).toContainText('That run pushed 6,400 records. Only their number is kept, so paste the records again.')
    await expect(field(page, /^records/)).toHaveValue('')
    await expect(field(page, /^ratio/)).toHaveValue('1')

    await pick(page, field(page, /^Copy from an execution/), 'Start from the defaults')
    await expect(field(page, /^ratio/)).toHaveValue('0.5')
    await expect(field(page, /Job rate limit/)).toHaveValue('')
    await expect(field(page, /^Reason/)).toHaveValue('same again')
    await pick(page, field(page, 'Pipeline'), /\/orders_sync$/)
    await expect(field(page, /^region/)).toContainText('Choose…')
  })

  test('a run that was purged meanwhile leaves the form to be filled in by hand', async ({ page, api, server }) => {
    await open(page, '/dlq', server)
    await openForm(page)
    api.fail('GET', /e-run-0001\/stats$/, 404, { detail: 'Execution not found' })
    await pick(page, field(page, /^Copy from an execution/), /e-run-00/)
    await pick(page, field(page, /^region/), 'us')
    await expect(submit(page)).toBeEnabled()
    await submit(page).click()
    await expect(toast(page)).toContainText('orders_sync queued for')
  })
})

test('a run is sent to the DLQ from its own panel, filled in from it', async ({ page, api, server }) => {
  api.db.pipelines[0].computes_record_rate_limit = true
  const run = api.db.executions[0]
  api.db.stats.set(run.execution_id, stats(run, { runtime_params: { region: 'us', limit: 3 } }))
  await open(page, '/executions/e-run-0001', server)
  await page.getByRole('button', { name: /More/ }).click()
  await page.getByRole('menuitem', { name: /Send to DLQ/ }).click()
  const panel = page.getByRole('dialog', { name: 'Send to the DLQ' })
  await expect(panel).toContainText('orders_sync · filled in from execution e-run-00')
  await expect(panel.getByLabel('Pipeline')).toHaveCount(0)
  await expect(panel.getByLabel(/^limit/)).toHaveValue('3')
  // Both limits are the pipeline's to give, and that run went without either.
  await expect(panel.getByLabel(/Job rate limit/)).toHaveValue('0')
  await expect(panel.getByLabel(/Record rate limit/)).toHaveAttribute('placeholder', 'The pipeline decides')
  await expect(panel.getByLabel(/Record rate limit/)).toHaveValue('0')
  await panel.getByRole('button', { name: 'Queue run' }).click()
  await expect(panel).toBeHidden()
  expect(api.sent('POST', /^\/dlq\/schedule$/).map((c) => c.body)).toEqual([
    { pipeline_name: 'orders_sync', job_payload: { region: 'us', limit: 3 }, delay_minutes: 60, rate_limit: 0, record_rate_limit: 0 },
  ])
})

test('a pipeline whose parameters clash with the run route has no Create run button, but can be queued', async ({ page, api, server }) => {
  api.db.pipelines = [listedPipeline({ name: 'clashing', run_path: null }), listedPipeline({ name: 'plain', run_path: '/pipelines/plain/run' })]
  await openPipelines(page, server)
  await expect(page.getByRole('link', { name: 'Create run of plain' })).toBeVisible()
  await expect(page.getByRole('link', { name: 'Create run of clashing' })).toHaveCount(0)
  const none = page.getByText('No run route')
  await expect(none).toHaveCount(1)
  await expect(none).toHaveAttribute('title', /clashing/)
  await open(page, '/dlq', server)
  await openForm(page)
  await field(page, 'Pipeline').click()
  await expect(page.getByRole('option', { name: /clashing$/ })).toBeVisible()
})
