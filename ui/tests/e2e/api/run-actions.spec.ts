import type { Page } from '@playwright/test'
import { errorGroup, execution, failedRecord, jobRow, listedPipeline, stats, type FakeApi } from '../../fake/api'
import { expect, open, pick, test, toast } from '../fixtures'

type Run = ReturnType<typeof execution>

const RUN = 'e-run-0001'
const FAILED = 'e-done-0002'
const DONE = 'e-old-0003'
const UNKNOWN = 'The API did not answer, so it is not known whether this was done. Look before you try again.'
const BEHIND = 'Not requeued: the history does not have all of these failures yet'
const RETRY = /^\/executions\/[^/]+\/retry-failed$/
/** The manager's words when ClickHouse lacks failures that a retry would overwrite. */
const LAGS = { detail: "2 failed job(s) of execution 'e-done-0002' are not in the analytics history yet. Try again in a moment, or retry anyway with force=true: their failures are then left out of the history." }

const panel = (page: Page, name = 'orders_sync') => page.getByRole('dialog', { name, exact: true })
const button = (page: Page, name: string) => panel(page).getByRole('button', { name, exact: true })
const state = (page: Page, name: string) => panel(page).locator(`[data-state=${name}]`).first()
const dialog = (page: Page, name: string) => page.getByRole('dialog', { name })
const retryBox = (page: Page) => dialog(page, 'Retry failed jobs')

function run(api: FakeApi, over: Partial<Run>, at = 0) {
  const e = api.db.executions[at]
  Object.assign(e, over)
  api.db.stats.delete(e.execution_id)
  return e
}

async function more(page: Page, item: string, name?: string) {
  await panel(page, name).getByRole('button', { name: 'More' }).click()
  await page.getByRole('menuitem', { name: item }).click()
}
const menu = async (page: Page) => {
  await panel(page).getByRole('button', { name: 'More' }).click()
  await expect(page.getByRole('menu')).toBeVisible()
  const items = await page.getByRole('menuitem').allTextContents()
  await page.keyboard.press('Escape')
  await expect(page.getByRole('menu')).toBeHidden()
  return items
}

test.describe('from the keyboard, in the panel of a run opened from its row', () => {
  const fromRow = (page: Page, id: string) => page.getByRole('main').getByRole('table').locator(`a[href*="run=${id}"]`).first().press('Enter')
  /** The panel has the focus, and Tab goes on in it. */
  async function stays(page: Page) {
    await expect(panel(page)).toBeFocused()
    await page.keyboard.press('Tab')
    await expect(panel(page).locator(':focus')).toBeVisible()
  }
  async function cancel(page: Page) {
    await button(page, 'Cancel').press('Enter')
    await dialog(page, 'Cancel this execution?').getByRole('button', { name: 'Cancel execution' }).press('Enter')
    await expect(state(page, 'cancelled')).toBeVisible()
    await expect(dialog(page, 'Cancel this execution?')).toHaveCount(0)
  }

  test('Cancel keeps the focus in the panel', async ({ page, server }) => {
    await open(page, '/executions', server)
    await fromRow(page, RUN)
    await cancel(page)
    await stays(page)
  })

  test('Cancel in a panel over another keeps it in the one on top', async ({ page, server }) => {
    await open(page, '/pipelines/orders_sync?tab=runs', server)
    await dialog(page, 'orders_sync').locator(`a[href*="run=${RUN}"]`).first().press('Enter')
    const top = page.locator('[data-slot=sheet-content]').last()
    await expect(page.locator('[data-slot=sheet-content]')).toHaveCount(2)
    await top.getByRole('button', { name: 'Cancel', exact: true }).press('Enter')
    await dialog(page, 'Cancel this execution?').getByRole('button', { name: 'Cancel execution' }).press('Enter')
    await expect(dialog(page, 'Cancel this execution?')).toHaveCount(0)
    await expect(top).toBeFocused()
  })

  test('a retry keeps it there', async ({ page, server }) => {
    await open(page, '/executions', server)
    await fromRow(page, FAILED)
    await button(page, 'Retry failed jobs').press('Enter')
    await retryBox(page).getByRole('button', { name: 'Requeue all failed jobs' }).press('Enter')
    await expect(state(page, 'running')).toBeVisible()
    await expect(retryBox(page)).toHaveCount(0)
    await stays(page)
  })

  test('Pause and Resume keep it there', async ({ page, server }) => {
    await open(page, '/executions', server)
    await fromRow(page, RUN)
    await button(page, 'Pause').press('Enter')
    await expect(button(page, 'Resume')).toBeEnabled()
    await stays(page)
    await button(page, 'Resume').press('Enter')
    await expect(button(page, 'Pause')).toBeEnabled()
    await stays(page)
  })

  test('an answer that comes while the menu is open leaves the focus in the menu', async ({ page, server }) => {
    const release = server.hold('POST', /\/pause$/)
    await open(page, '/executions', server)
    await fromRow(page, RUN)
    await button(page, 'Pause').press('Enter')
    await panel(page).getByRole('button', { name: 'More' }).press('Enter')
    await expect(page.getByRole('menu').locator(':focus')).toBeVisible()
    release()
    await expect(button(page, 'Resume')).toBeEnabled()
    await page.evaluate(() => new Promise(requestAnimationFrame))
    await expect(page.getByRole('menu').locator(':focus')).toBeVisible()
  })
})

test.describe('pause and resume', () => {
  test('a running run pauses, and goes on again', async ({ page, api, server }) => {
    await open(page, `/executions?run=${RUN}`, server)
    await button(page, 'Pause').click()
    await expect(toast(page)).toContainText('Paused. Jobs already in flight will finish; nothing new is sent.')
    await expect(state(page, 'paused')).toHaveText('Paused')
    await expect(button(page, 'Pause')).toBeHidden()
    await button(page, 'Resume').click()
    await expect(toast(page)).toContainText('Resumed. A new dispatch loop picked the execution up.')
    await expect(state(page, 'running')).toHaveText('Running')
    expect(api.sent('POST', /^\/executions\//).map((c) => c.path)).toEqual([`/executions/${RUN}/pause`, `/executions/${RUN}/resume`])
  })

  test('one action of a run is under way at a time, and a double click is one', async ({ page, api, server }) => {
    const release = server.hold('POST', /\/pause$/)
    await open(page, `/executions?run=${RUN}`, server)
    await button(page, 'Pause').dblclick()
    await expect(button(page, 'Pause')).toBeDisabled()
    await expect(button(page, 'Cancel')).toBeDisabled()
    release()
    await expect(state(page, 'paused')).toBeVisible()
    await expect(button(page, 'Cancel')).toBeEnabled()
    expect(api.sent('POST', /\/(pause|resume)$/)).toHaveLength(1)
  })

  test('the message does not wait for the list, but the buttons do: they are those of the state it was in', async ({ page, api, server }) => {
    await open(page, `/executions?run=${RUN}`, server)
    await expect(button(page, 'Pause')).toBeEnabled()
    const release = server.hold('GET', /^\/executions(\/[^/]+\/stats)?$/)
    await button(page, 'Pause').click()
    await expect(toast(page)).toContainText('Paused.')
    await expect(button(page, 'Pause')).toBeDisabled()
    release()
    await expect(button(page, 'Resume')).toBeEnabled()
    expect(api.sent('POST', /\/pause$/)).toHaveLength(1)
  })

  test('the second click of a double click does not hit the button that took its place', async ({ page, api, server }) => {
    await open(page, `/executions?run=${RUN}`, server)
    await button(page, 'Pause').click()
    await expect(button(page, 'Resume')).toBeVisible()
    await button(page, 'Resume').dispatchEvent('click', { detail: 2 })
    await expect(state(page, 'paused')).toBeVisible()
    await button(page, 'Resume').click()
    await expect(state(page, 'running')).toBeVisible()
    expect(api.sent('POST', /\/resume$/)).toHaveLength(1)
  })

  for (const [name, status, body, said] of [
    ['409', 409, { detail: `Execution '${RUN}' is not running` }, `Execution '${RUN}' is not running (409)`],
    ['422', 422, { detail: [{ loc: ['path', 'execution_id'], msg: 'String should match pattern', type: 'string_pattern_mismatch' }] }, 'String should match pattern'],
    ['502', 502, { error: 'The manager is unavailable' }, 'The manager is unavailable (502)'],
  ] as const) {
    test(`a pause refused with ${name} says why, and the run stays as it was`, async ({ page, api, server }) => {
      api.fail('POST', /\/pause$/, status, body)
      await open(page, `/executions?run=${RUN}`, server)
      await button(page, 'Pause').click()
      await expect(toast(page)).toContainText(said)
      await expect(state(page, 'running')).toBeVisible()
      await expect(button(page, 'Pause')).toBeEnabled()
    })
  }

  test('a resume that is refused says why', async ({ page, api, server }) => {
    run(api, { state: 'paused' })
    api.fail('POST', /\/resume$/, 409, { detail: `Execution '${RUN}' is not paused` })
    await open(page, `/executions?run=${RUN}`, server)
    await button(page, 'Resume').click()
    await expect(toast(page)).toContainText(`Execution '${RUN}' is not paused (409)`)
  })

  test('without an answer nobody knows whether it was done', async ({ page, server }) => {
    await open(page, `/executions?run=${RUN}`, server)
    await expect(button(page, 'Pause')).toBeVisible()
    // A font still on its way would be an error of the page.
    await page.evaluate(() => document.fonts.ready.then(() => undefined))
    await server.down()
    await button(page, 'Pause').click()
    await expect(toast(page)).toContainText(UNKNOWN)
  })
})

test.describe('cancel', () => {
  test('asks first, saying what it stops, and can be left', async ({ page, api, server }) => {
    await open(page, `/executions?run=${RUN}`, server)
    await button(page, 'Cancel').click()
    const ask = dialog(page, 'Cancel this execution?')
    await expect(ask).toContainText('Jobs no worker has started (4) are marked cancelled')
    await expect(ask).toContainText('Jobs already running (2) cannot be interrupted')
    await expect(ask).toContainText('cannot be resumed, and its cancelled jobs will not run. Jobs that failed can still be retried.')
    await expect(ask).not.toContainText('cannot be undone')
    await ask.getByRole('button', { name: 'Keep running' }).click()
    await expect(ask).toBeHidden()
    await button(page, 'Cancel').click()
    await page.keyboard.press('Escape')
    await expect(ask).toBeHidden()
    await expect(panel(page)).toBeVisible()
    expect(api.sent('POST', /./)).toEqual([])
  })

  test('counts nothing it has not read', async ({ page, api, server }) => {
    api.fail('GET', /\/stats$/, 502)
    await open(page, `/executions?run=${RUN}`, server)
    await button(page, 'Cancel').click()
    await expect(dialog(page, 'Cancel this execution?')).toContainText('Jobs no worker has started are marked cancelled')
    await expect(dialog(page, 'Cancel this execution?')).toContainText('Jobs already running cannot be interrupted')
  })

  test('done, says how many jobs it stopped, and offers nothing for an open run', async ({ page, api, server }) => {
    await open(page, `/executions?run=${RUN}`, server)
    await button(page, 'Cancel').click()
    await dialog(page, 'Cancel this execution?').getByRole('button', { name: 'Cancel execution' }).click()
    await expect(toast(page)).toContainText('Cancelled. 3 jobs that had not started were cancelled.')
    await expect(state(page, 'cancelled')).toBeVisible()
    await expect(button(page, 'Cancel')).toBeHidden()
    await expect(button(page, 'Run again')).toBeVisible()
    expect(api.sent('POST', /\/cancel$/)).toHaveLength(1)
    expect(await menu(page)).toEqual(['Send to DLQ…'])
  })

  for (const [answer, said] of [
    [1, 'Cancelled. 1 job that had not started was cancelled.'],
    [undefined, 'Cancelled. 0 jobs that had not started were cancelled.'],
  ] as const) {
    test(`reads an answer of ${answer ?? 'no'} cancelled jobs`, async ({ page, api, server }) => {
      api.fail('POST', /\/cancel$/, 200, { message: 'Execution cancelled', execution: api.db.executions[0], cancelled_jobs: answer })
      await open(page, `/executions?run=${RUN}`, server)
      await button(page, 'Cancel').click()
      await dialog(page, 'Cancel this execution?').getByRole('button', { name: 'Cancel execution' }).click()
      await expect(toast(page)).toContainText(said)
    })
  }

  test('of a run that ended meanwhile is refused', async ({ page, api, server }) => {
    api.fail('POST', /\/cancel$/, 409, { detail: `Execution '${RUN}' has already finished` })
    await open(page, `/executions?run=${RUN}`, server)
    await button(page, 'Cancel').click()
    await dialog(page, 'Cancel this execution?').getByRole('button', { name: 'Cancel execution' }).click()
    await expect(toast(page)).toContainText(`Execution '${RUN}' has already finished (409)`)
    await expect(dialog(page, 'Cancel this execution?')).toBeHidden()
  })

  test('a question that was left with the run is not asked again', async ({ page, server }) => {
    await open(page, '/executions', server)
    await page.getByRole('table').getByRole('row').nth(1).getByRole('cell').first().click()
    await button(page, 'Cancel').click()
    await expect(dialog(page, 'Cancel this execution?')).toBeVisible()
    await page.goBack()
    await expect(panel(page)).toBeHidden()
    await page.goForward()
    await expect(panel(page)).toBeVisible()
    await expect(dialog(page, 'Cancel this execution?')).toBeHidden()
  })
})

test.describe('force fail', () => {
  const ask = (page: Page) => dialog(page, 'Force-fail this execution?')

  test('ends a stuck run with the message, and says that its hook runs', async ({ page, api, server }) => {
    await open(page, `/executions?run=${RUN}`, server)
    await more(page, 'Force fail…')
    await ask(page).getByLabel('Error message').fill('Stuck after the Kafka outage')
    await ask(page).getByRole('button', { name: 'Mark failed' }).click()
    await expect(toast(page)).toContainText('Marked failed. Its on_execution_failed hook will run once.')
    await expect(state(page, 'failed')).toBeVisible()
    await expect(panel(page)).toContainText('Stuck after the Kafka outage')
    expect(api.sent('PATCH', /./).map((c) => [c.path, c.body])).toEqual([[`/executions/${RUN}/state`, { state: 'failed', error_message: 'Stuck after the Kafka outage' }]])
  })

  test('needs no message, and names no hook that there is not', async ({ page, api, server }) => {
    api.db.pipelines[0].end_hooks = []
    run(api, { state: 'paused' })
    await open(page, `/executions?run=${RUN}`, server)
    await more(page, 'Force fail…')
    await ask(page).getByRole('button', { name: 'Back' }).click()
    await expect(ask(page)).toBeHidden()
    expect(api.sent('PATCH', /./)).toEqual([])
    await more(page, 'Force fail…')
    await ask(page).getByRole('button', { name: 'Mark failed' }).click()
    await expect(toast(page).getByText('Marked failed.', { exact: true })).toBeVisible()
    expect(api.sent('PATCH', /./)[0].body).toEqual({ state: 'failed', error_message: null })
  })

  test('of a run that ended meanwhile is refused', async ({ page, api, server }) => {
    api.fail('PATCH', /\/state$/, 409, { detail: `Execution '${RUN}' is already completed` })
    await open(page, `/executions?run=${RUN}`, server)
    await more(page, 'Force fail…')
    await ask(page).getByRole('button', { name: 'Mark failed' }).click()
    await expect(toast(page)).toContainText(`Execution '${RUN}' is already completed (409)`)
    await expect(state(page, 'running')).toBeVisible()
  })
})

test.describe('failed records', () => {
  const setAside = (api: FakeApi, over: Partial<Run> = {}) => {
    api.db.failedRecords[DONE] = [failedRecord(41), failedRecord(7, { record_key: null, error_type: 'KeyError', error_message: "no price" }), failedRecord(3)]
    return run(api, { state: 'completed', jobs_failed: 0, records_failed: 3, pipeline_name: 'orders_sync', ...over }, 2)
  }
  const records = (page: Page) => panel(page).getByRole('region', { name: 'Failed records' })

  test('are named, and only they run again', async ({ page, api, server }) => {
    setAside(api)
    api.db.retriedAtOnce = 2
    await open(page, '/executions', server)
    await expect(page.getByRole('row').filter({ hasText: '3 records failed' })).toContainText('Completed')
    await open(page, `/executions?run=${DONE}`, server)
    await expect(panel(page).getByText('3 records failed.')).toBeVisible()
    await panel(page).getByRole('button', { name: 'See them' }).click()
    await expect(records(page)).toContainText('3 waiting to run again')
    await expect(records(page).getByRole('row').nth(1)).toContainText(/order_id 41in look_upTimeoutErrortimed out after 10s.*waiting/)
    await expect(records(page).getByRole('row').nth(2)).toContainText(/Record 8in look_upKeyErrorno price/)
    await expect(panel(page).getByText('No failed jobs')).toBeHidden()

    await button(page, 'Retry failed records').click()
    await expect(toast(page)).toContainText('Running 2 records again. 1 more wait: retry again for those.')
    await expect(state(page, 'running')).toBeVisible()
    await expect(records(page)).toContainText('1 waiting to run again')
    await expect(records(page)).toContainText('runs it again')
    await more(page, 'Retry failed records')
    await expect(toast(page)).toContainText('Running 1 record again.')
    await expect(records(page)).toContainText('none waiting to run again')
    expect(api.sent('POST', /retry-failed-records$/)).toHaveLength(2)
  })

  test('are not said to have run when their job failed, waits or was cancelled', async ({ page, api, server }) => {
    setAside(api, { records_failed: 0 })
    const states = ['completed', 'deduplicated', 'failed', 'cancelled', 'dispatched']
    api.db.failedRecords[DONE] = states.map((retry_state, i) => failedRecord(i, { retry_job_id: `j-${i}`, retry_state }))
    await open(page, `/executions?run=${DONE}&view=errors`, server)
    const said = ['ran it again', 'ran it again', 'failed again', 'cancelled', 'runs it again']
    for (const [i, words] of said.entries()) await expect(records(page).getByRole('row').nth(i + 1)).toContainText(words)
  })

  test('of a paused run wait until it goes on', async ({ page, api, server }) => {
    setAside(api, { state: 'paused' })
    await open(page, `/executions?run=${DONE}`, server)
    await expect(panel(page).getByText('Once the run is resumed, “Retry failed records” runs only these again.')).toBeVisible()
    await expect(button(page, 'Retry failed records')).toBeHidden()
  })

  test('of a run with failed jobs too are retried from its menu', async ({ page, api, server }) => {
    setAside(api, { state: 'failed', jobs_failed: 1, records_failed: 1 })
    await open(page, `/executions?run=${DONE}`, server)
    await expect(button(page, 'Retry failed jobs')).toBeVisible()
    await expect(panel(page).getByText('1 record failed.')).toBeVisible()
    await panel(page).getByRole('button', { name: 'See it' }).click()
    await expect(records(page)).toBeVisible()
    expect(await menu(page)).toEqual(['Retry failed records', 'Run again…', 'Send to DLQ…'])
  })

  test('that someone else retried first are said to be gone', async ({ page, api, server }) => {
    setAside(api)
    await open(page, `/executions?run=${DONE}&view=errors`, server)
    for (const r of api.db.failedRecords[DONE]) r.retry_job_id = 'j-other'
    await button(page, 'Retry failed records').click()
    await expect(toast(page)).toContainText('No failed records are waiting')
  })

  test('that could not be read say so, and the job says how many it set aside', async ({ page, api, server }) => {
    setAside(api)
    api.db.jobs.set(DONE, [jobRow({ job_id: 'j-kept', execution_id: DONE, stats: { records_input: 10, records_output: 7, records_failed: 3 } })])
    api.fail('GET', /failed-records$/, 502, {})
    await open(page, `/executions?run=${DONE}&view=errors`, server)
    await expect(records(page)).toContainText('The failed records could not be read')
    await panel(page).getByRole('tab', { name: /^Jobs/ }).click()
    await expect(panel(page).getByRole('cell', { name: '3 records failed' })).toBeVisible()
    await panel(page).getByRole('button', { name: 'j-kept' }).click()
    await expect(page.getByText('10 fetched · 3 failed and set aside · 7 sent')).toBeVisible()
  })

  /** The manager tells of the open run, changed so. */
  const push = async (api: FakeApi, over: Partial<Run>) => {
    const following = () => api.streams!.find((s) => s.open && s.execution === DONE)
    await expect.poll(() => following() !== undefined).toBe(true)
    following()!.send('execution', stats(run(api, over, 2)))
  }
  const LIST = /\/failed-records$/

  test('stay on the screen while a longer list is read, and are read again after a refusal', async ({ page, api, server }) => {
    await page.clock.install()
    setAside(api, { state: 'running' })
    await open(page, `/executions?run=${DONE}&view=errors`, server)
    await expect(records(page).getByRole('row')).toHaveCount(4)
    api.db.failedRecords[DONE].push(failedRecord(50))
    const heal = api.fail('GET', LIST, 502, {})
    const asked = api.sent('GET', LIST).length
    await push(api, { records_failed: 4 })
    await expect(records(page)).toContainText('4 waiting to run again')
    await expect.poll(() => api.sent('GET', LIST).length).toBeGreaterThan(asked)
    await expect(records(page).getByRole('alert')).toHaveText('The list below is an earlier one. It could not be read again: The manager is unavailable')
    await expect(records(page).getByRole('row')).toHaveCount(4)
    heal()
    await page.clock.runFor(5_000)
    await expect(records(page).getByRole('row')).toHaveCount(5)
    await expect(records(page).getByRole('alert')).toBeHidden()
  })

  test('stay listed when all of them run again, until each is said to have run', async ({ page, api, server }) => {
    setAside(api)
    await open(page, `/executions?run=${DONE}&view=errors`, server)
    await expect(records(page).getByRole('row')).toHaveCount(4)
    const answer = server.hold('GET', LIST)
    await button(page, 'Retry failed records').click()
    await expect(records(page)).toContainText('none waiting to run again')
    await expect(records(page).getByRole('row')).toHaveCount(4)
    await expect(panel(page).getByText('No failed jobs')).toBeHidden()
    answer()
    await expect(records(page).getByText('runs it again')).toHaveCount(3)
    await expect(panel(page).getByText('No failed jobs')).toBeHidden()

    // The run goes on: only the count of its jobs changes.
    for (const r of api.db.failedRecords[DONE]) r.retry_state = 'completed'
    await push(api, { jobs_completed: api.db.executions[2].jobs_completed + 1 })
    await expect(records(page).getByText('ran it again')).toHaveCount(3)
  })

  test('that failed again are read once more when a failed job is run again, not whenever one ends', async ({ page, api, server }) => {
    setAside(api, { state: 'running', jobs_failed: 1, records_failed: 0 })
    api.db.failedRecords[DONE] = [failedRecord(1, { retry_job_id: 'j-again', retry_state: 'failed' })]
    await open(page, `/executions?run=${DONE}&view=errors`, server)
    await expect(records(page)).toContainText('failed again')
    const asked = api.sent('GET', LIST).length
    const done = api.db.executions[2].jobs_completed
    await push(api, { jobs_completed: done + 1, total_jobs: 1234 })
    await expect(panel(page).getByRole('tab', { name: 'Jobs 1,234' })).toBeVisible()
    expect(api.sent('GET', LIST)).toHaveLength(asked)
    api.db.failedRecords[DONE][0].retry_state = 'pending'
    await push(api, { jobs_failed: 0 })
    await expect(records(page)).toContainText('runs it again')
  })

  test('are looked for before a run is said to have no failed jobs', async ({ page, api, server }) => {
    setAside(api, { records_failed: 0 })
    api.db.failedRecords[DONE] = []
    const answer = server.hold('GET', LIST)
    await open(page, `/executions?run=${DONE}&view=errors`, server)
    await expect(panel(page).getByRole('tabpanel').getByLabel('Loading')).toBeVisible()
    await expect(panel(page).getByText('No failed jobs')).toBeHidden()
    answer()
    await expect(panel(page).getByText('No failed jobs')).toBeVisible()
    await expect(records(page)).toBeHidden()
  })

  test('list the first 200 of many, and open the job of one', async ({ page, api, server }) => {
    setAside(api, { records_failed: 250 })
    api.db.failedRecords[DONE] = Array.from({ length: 250 }, (_, i) => failedRecord(i))
    await open(page, `/executions?run=${DONE}&view=errors`, server)
    await expect(records(page)).toContainText('The first 200, those still waiting first')
    await records(page).getByRole('button').first().click()
    await expect(page).toHaveURL(/job=j-0001-aaaa/)
  })
})

test.describe('retry', () => {
  test('requeues every failed job, and the run is open again', async ({ page, api, server }) => {
    await open(page, `/executions?run=${FAILED}`, server)
    await button(page, 'Retry failed jobs').click()
    await expect(retryBox(page)).toContainText('unless content dedup drops them (it is on for this pipeline)')
    await expect(retryBox(page)).toContainText(`Sent as POST /executions/${FAILED}/retry-failed`)
    await retryBox(page).getByRole('button', { name: 'Back' }).click()
    await expect(retryBox(page)).toBeHidden()
    expect(api.sent('POST', RETRY)).toEqual([])
    await button(page, 'Retry failed jobs').click()
    await retryBox(page).getByRole('button', { name: 'Requeue all failed jobs' }).click()
    await expect(toast(page)).toContainText('2 jobs requeued. The execution is running again.')
    await expect(retryBox(page)).toBeHidden()
    await expect(state(page, 'running')).toBeVisible()
    expect(api.sent('POST', RETRY).map((c) => c.query)).toEqual([{}])
  })

  test('requeues one type of error, also the jobs stored without one', async ({ page, api, server }) => {
    api.db.pipelines[0].enable_duplicate_records = true
    run(api, { jobs_failed: 3, jobs_completed: 1 }, 1)
    api.db.errors.set(FAILED, [errorGroup({ count: 1, error_type: 'KeyError' }), errorGroup({ count: 2, error_type: null })])
    await open(page, `/executions?run=${FAILED}`, server)
    await expect(panel(page).getByRole('region', { name: 'Errors' })).toContainText('KeyError')
    await button(page, 'Retry failed jobs').click()
    await expect(retryBox(page)).toContainText('sends those records again.')
    const which = retryBox(page).getByRole('combobox', { name: 'Which jobs' })
    await expect(which).toContainText('Any error (3 jobs)')
    await which.click()
    await expect(page.getByRole('option')).toHaveText(['Any error (3 jobs)', 'KeyError (1 job)', 'Stored without an error type (2 jobs)'])
    await page.getByRole('option', { name: /^KeyError/ }).click()
    await expect(retryBox(page)).toContainText('/retry-failed?error_type=KeyError')
    await expect(retryBox(page).getByRole('button', { name: 'Requeue matching jobs' })).toBeVisible()
    await pick(page, which, /^Any error/)
    await expect(retryBox(page).getByRole('button', { name: 'Requeue all failed jobs' })).toBeVisible()
    await pick(page, which, /^Stored without/)
    await retryBox(page).getByRole('button', { name: 'Requeue matching jobs' }).click()
    await expect(toast(page)).toContainText('requeued')
    expect(api.sent('POST', RETRY).map((c) => c.query)).toEqual([{ error_type: '' }])
  })

  test('from a group of the Errors tab asks about that group', async ({ page, api, server }) => {
    api.db.errors.set(FAILED, [errorGroup({ count: 1, error_type: 'KeyError' })])
    run(api, { jobs_failed: 1, jobs_completed: 3 }, 1)
    await open(page, `/executions?run=${FAILED}&view=errors`, server)
    await panel(page).getByRole('button', { name: 'Retry these 1' }).click()
    await expect(retryBox(page).getByRole('combobox', { name: 'Which jobs' })).toContainText('KeyError (1 job)')
    await retryBox(page).getByRole('button', { name: 'Requeue matching jobs' }).click()
    await expect(toast(page)).toContainText('1 job requeued.')
    expect(api.sent('POST', RETRY)[0].query).toEqual({ error_type: 'KeyError' })
  })

  test('of an open run is in its menu', async ({ page, api, server }) => {
    run(api, { jobs_failed: 1 })
    await open(page, `/executions?run=${RUN}`, server)
    expect(await menu(page)).toEqual(['Retry failed jobs…', 'Send to DLQ…', 'Force fail…'])
    await more(page, 'Retry failed jobs…')
    await retryBox(page).getByRole('button', { name: 'Requeue all failed jobs' }).click()
    await expect(toast(page)).toContainText('1 job requeued.')
  })

  test('is not offered for a paused run', async ({ page, api, server }) => {
    run(api, { state: 'paused', jobs_failed: 1 })
    await open(page, `/executions?run=${RUN}`, server)
    await expect(button(page, 'Resume')).toBeVisible()
    expect(await menu(page)).toEqual(['Send to DLQ…', 'Force fail…'])
  })

  test('that finds nothing says so, and one that is refused why', async ({ page, api, server }) => {
    const mend = api.fail('POST', RETRY, 200, { execution_id: FAILED, requeued: 0 })
    await open(page, `/executions?run=${FAILED}`, server)
    await button(page, 'Retry failed jobs').click()
    await retryBox(page).getByRole('button', { name: 'Requeue all failed jobs' }).click()
    await expect(toast(page)).toContainText('No failed jobs match')
    await expect(retryBox(page)).toBeHidden()
    mend()
    api.fail('POST', RETRY, 409, { detail: `Execution '${FAILED}' is paused; resume it first` })
    await button(page, 'Retry failed jobs').click()
    await retryBox(page).getByRole('button', { name: 'Requeue all failed jobs' }).click()
    await expect(toast(page)).toContainText('is paused; resume it first (409)')
    await expect(retryBox(page)).toBeHidden()
  })

  test('refused while the history lags can be tried again, or go on without it', async ({ page, api, server }) => {
    const mend = api.fail('POST', RETRY, 409, LAGS)
    await open(page, `/executions?run=${FAILED}`, server)
    await button(page, 'Retry failed jobs').click()
    await retryBox(page).getByRole('button', { name: 'Requeue all failed jobs' }).click()
    await expect(retryBox(page)).toContainText(BEHIND)
    await expect(toast(page)).not.toContainText('requeued')
    await retryBox(page).getByRole('button', { name: 'Try again' }).click()
    await expect.poll(() => api.sent('POST', RETRY).length).toBe(2)
    await expect(retryBox(page)).toContainText(BEHIND)
    mend()
    await retryBox(page).getByRole('button', { name: 'Requeue without history' }).click()
    await expect(toast(page)).toContainText('2 jobs requeued.')
    expect(api.sent('POST', RETRY).map((c) => c.query)).toEqual([{}, {}, { force: 'true' }])
  })

  test('another choice of jobs is a new question to the history', async ({ page, api, server }) => {
    api.fail('POST', RETRY, 409, LAGS)
    await open(page, `/executions?run=${FAILED}`, server)
    await expect(panel(page).getByRole('region', { name: 'Errors' })).toContainText('DestinationError')
    await button(page, 'Retry failed jobs').click()
    await retryBox(page).getByRole('button', { name: 'Requeue all failed jobs' }).click()
    await expect(retryBox(page)).toContainText(BEHIND)
    await pick(page, retryBox(page).getByRole('combobox', { name: 'Which jobs' }), /^DestinationError/)
    await expect(retryBox(page)).not.toContainText(BEHIND)
    await expect(retryBox(page).getByRole('button', { name: 'Requeue without history' })).toBeHidden()
  })

  test('says it is under way, and an answer for a closed question is told as a message', async ({ page, api, server }) => {
    api.fail('POST', RETRY, 409, LAGS)
    const release = server.hold('POST', RETRY)
    await open(page, `/executions?run=${FAILED}`, server)
    await button(page, 'Retry failed jobs').click()
    await retryBox(page).getByRole('button', { name: 'Requeue all failed jobs' }).click()
    await expect(retryBox(page).getByRole('button', { name: 'Requeuing…' })).toBeDisabled()
    await retryBox(page).getByRole('button', { name: 'Back' }).click()
    await more(page, 'Send to DLQ…')
    release()
    await expect(toast(page)).toContainText(`${BEHIND}. Retry them again in a moment.`)
    await expect(dialog(page, 'Send to the DLQ')).toBeVisible()
    await expect(retryBox(page)).toBeHidden()
  })

  test('done after its question was closed leaves the one that is open by then', async ({ page, server }) => {
    const release = server.hold('POST', RETRY)
    await open(page, `/executions?run=${FAILED}`, server)
    await button(page, 'Retry failed jobs').click()
    await retryBox(page).getByRole('button', { name: 'Requeue all failed jobs' }).click()
    await retryBox(page).getByRole('button', { name: 'Back' }).click()
    await more(page, 'Send to DLQ…')
    release()
    await expect(toast(page)).toContainText('2 jobs requeued.')
    await expect(dialog(page, 'Send to the DLQ')).toBeVisible()
  })

  test('refused after the panel was left, is told all the same', async ({ page, api, server }) => {
    api.fail('POST', RETRY, 502, { error: 'The manager is unavailable' })
    const release = server.hold('POST', RETRY)
    await open(page, `/executions?run=${FAILED}`, server)
    await button(page, 'Retry failed jobs').click()
    await retryBox(page).getByRole('button', { name: 'Requeue all failed jobs' }).click()
    await retryBox(page).getByRole('button', { name: 'Back' }).click()
    await button(page, 'Close').click()
    await expect(panel(page)).toBeHidden()
    release()
    await expect(toast(page)).toContainText('The manager is unavailable (502)')
  })
})

test.describe('run again', () => {
  const form = (page: Page, name = 'orders_sync') => dialog(page, `Run ${name}`)

  test('starts a run with the parameters of this one, limits and reason left out', async ({ page, api, server }) => {
    const e = run(api, { state: 'completed', jobs_failed: 0, jobs_completed: 4, rate_limit: 7, reason: 'Backfill' }, 1)
    api.db.stats.set(FAILED, stats(e, { runtime_params: { region: 'us', limit: 5 } }))
    await open(page, `/executions?run=${FAILED}`, server)
    await button(page, 'Run again').click()
    await expect(form(page)).toContainText('Filled in from execution e-done-0.')
    await expect(form(page).getByRole('combobox', { name: /^region/ })).toContainText('us')
    await form(page).getByRole('button', { name: 'Next: when and how' }).click()
    await expect(form(page)).toContainText('region=us · limit=5')
    await form(page).getByRole('button', { name: 'Next: check and start' }).click()
    await form(page).getByRole('button', { name: 'Start orders_sync' }).click()
    await expect(toast(page)).toContainText('orders_sync started.')
    await expect(form(page)).toBeHidden()
    const [sent] = api.sent('POST', /\/run$/)
    expect({ ...sent.query, ...(sent.body as object) }).toEqual({ region: 'us', limit: '5' })
    await toast(page).getByRole('link', { name: 'Open the run' }).click()
    await expect(page).toHaveURL(/run=e-new-0003$/)
    await expect(panel(page)).toContainText('Pending')
  })

  test('of a run with failures is in the menu, behind the retry', async ({ page, server }) => {
    await open(page, `/executions?run=${FAILED}`, server)
    expect(await menu(page)).toEqual(['Run again…', 'Send to DLQ…'])
    await more(page, 'Run again…')
    await form(page).getByRole('button', { name: 'Close' }).click()
    await expect(form(page)).toBeHidden()
    await expect(panel(page)).toBeVisible()
  })

  test('is not offered for a pipeline that is not registered any more', async ({ page, api, server }) => {
    api.db.pipelines = [listedPipeline({ name: 'other' })]
    await open(page, `/executions?run=${FAILED}`, server)
    await expect(button(page, 'Retry failed jobs')).toBeVisible()
    expect(await menu(page)).toEqual(['Send to DLQ…'])
    await button(page, 'Retry failed jobs').click()
    // Whether dedup is on is not known, so nothing is said of it.
    await expect(retryBox(page)).toContainText('sends those records again.')
    await open(page, `/executions?run=${DONE}`, server)
    await expect(panel(page, 'enrich_users').getByRole('button', { name: 'More' })).toBeVisible()
    await expect(panel(page, 'enrich_users').getByRole('button', { name: 'Run again' })).toBeHidden()
  })
})

test.describe('logs in Kibana', () => {
  for (const [id, over] of [
    [RUN, /to:now\)/],
    [FAILED, /to:'\d{4}-\d\d-\d\dT[\d:.]+Z'\)/],
  ] as const) {
    test(`open for the time of the run ${id}`, async ({ page, context, api, server }) => {
      api.db.config!.kibana_url = 'https://kibana.test/s/ops/'
      await context.route('https://kibana.test/**', (r) => r.fulfill({ contentType: 'text/html', body: '<title>Discover</title>' }))
      await open(page, `/executions?run=${id}`, server)
      const popup = context.waitForEvent('page')
      await more(page, 'View logs in Kibana')
      const logs = await popup
      await logs.waitForURL(/kibana/)
      const url = decodeURIComponent(logs.url())
      expect(url).toContain('https://kibana.test/s/ops/app/discover#/')
      expect(url).toContain(id)
      expect(url).toMatch(over)
      expect(await logs.evaluate(() => window.opener)).toBeNull()
    })
  }
})
